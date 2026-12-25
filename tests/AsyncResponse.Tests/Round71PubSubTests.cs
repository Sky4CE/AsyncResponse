using AsyncResponse.Testing;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.Redis;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;

namespace AsyncResponse.Tests;

/// <summary>
/// Google Pub/Sub through the real client library, built by the transport itself, over a scripted service that keeps Pub/Sub's
/// rules by a virtual clock: what becomes of a job while the service or a dependency is away, in which order responses are
/// handled, and what an operator hears of a subscriber that takes nothing more.
/// </summary>
public sealed class Round71PubSubTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);

    private readonly VirtualTimeProvider _clock = new();
    private readonly DateTimeOffset _began;
    private readonly List<string> _waitedInVainFor = [];
    private readonly CollectingLogger _logger = new();

    public Round71PubSubTests() => _began = _clock.GetUtcNow();

    // ---------------------------------------------------------------- while the service is away

    [Theory]
    [InlineData(3, StatusCode.Unavailable)]
    [InlineData(20, StatusCode.Unavailable)]
    [InlineData(3, StatusCode.DeadlineExceeded)] // a try that got no answer in its time
    public async Task AFinishedJob_IsAcknowledged_InSpiteOfAnOutage(int outageSeconds, StatusCode refusal)
    {
        var service = new PubSubLike(_clock) { AcknowledgeOutage = TimeSpan.FromSeconds(outageSeconds), Refusal = refusal };
        service.Send("job");
        var runs = 0;
        using var subscriber = Worker(service, _ =>
        {
            Interlocked.Increment(ref runs);
            return Task.CompletedTask;
        });

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => Volatile.Read(ref runs) > 0, "the job does not begin"); // the clock would go on without it
        await PassTimeAsync(service, () => service.IsAcknowledged("job"), "the job is never acknowledged");
        await StopAsync(subscriber);
        Assert.Equal(1, runs);
    }

    [Theory]
    [InlineData(3, StatusCode.Unavailable)]
    [InlineData(10, StatusCode.Unavailable)]
    [InlineData(3, StatusCode.DeadlineExceeded)]
    public async Task ARunningJob_KeepsItsMessage_InSpiteOfAnOutage(int outageSeconds, StatusCode refusal)
    {
        // The deadline is extended every 45 seconds, for 60. So 15 are left when an extension is refused.
        var service = new PubSubLike(_clock) { ExtensionOutage = TimeSpan.FromSeconds(outageSeconds), Refusal = refusal };
        service.Send("job");
        var (runs, now, most) = (0, 0, 0);
        using var subscriber = Worker(service, async _ =>
        {
            Interlocked.Increment(ref runs);
            most = Math.Max(most, Interlocked.Increment(ref now));
            await Task.Delay(TimeSpan.FromSeconds(100), _clock);
            Interlocked.Decrement(ref now);
        });

        await subscriber.StartAsync(CancellationToken.None);
        await PassTimeAsync(service, () => service.IsAcknowledged("job"), "the job is never acknowledged");

        // Before the stop, which would wait for a second copy.
        Assert.True(runs == 1, $"the job has been started {runs} times, and {most} of them ran at once. Waited in vain for: {string.Join("; ", _waitedInVainFor)}");
        await StopAsync(subscriber);
    }

    [Fact]
    public async Task ACallThatGetsNoAnswer_IsGivenUpInTimeForAnotherOne()
    {
        // The client library gives a call one limit for all its tries together, so a try that hangs is the only one.
        var service = new PubSubLike(_clock);
        service.Send("job");

        // The first extension comes along with the delivery, and is left out when the job has ended by then.
        using var subscriber = Worker(service, _ => UntilAsync(() => !service.ExtensionLimits.IsEmpty, "the deadline is not extended"));

        await subscriber.StartAsync(CancellationToken.None);
        await PassTimeAsync(service, () => service.IsAcknowledged("job"), "the job is never acknowledged");
        await StopAsync(subscriber);

        Assert.All(service.AcknowledgeLimits, limit => Assert.InRange(limit, Second, TimeSpan.FromSeconds(10)));
        Assert.All(service.ExtensionLimits, limit => Assert.InRange(limit, Second, TimeSpan.FromSeconds(5)));
        Assert.NotEmpty(service.AcknowledgeLimits);
        Assert.NotEmpty(service.ExtensionLimits);
    }

    [Theory]
    [InlineData(20, StatusCode.Unavailable, 1)]
    [InlineData(1, StatusCode.Unavailable, 0)] // a blip is no news
    [InlineData(1, StatusCode.PermissionDenied, 1)] // and this is none that passes
    public async Task AcknowledgementsThatDoNotGetThrough_AreWarnedAboutOnce(int outageSeconds, StatusCode refusal, int expected)
    {
        var service = new PubSubLike(_clock) { AcknowledgeOutage = TimeSpan.FromSeconds(outageSeconds), Refusal = refusal };
        service.Send("job");
        var begun = NewSignal();
        using var subscriber = Worker(service, _ =>
        {
            begun.TrySetResult();
            return Task.CompletedTask;
        });

        await subscriber.StartAsync(CancellationToken.None);
        await begun.Task.WaitAsync(HangGuard); // the clock would go on without it
        await PassTimeAsync(service, () => service.IsAcknowledged("job"), "the job is never acknowledged");
        await StopAsync(subscriber);

        var warnings = _logger.Entries.Where(entry => entry.Message.Contains("does not take the acknowledgements", StringComparison.Ordinal)).ToArray();
        Assert.Equal(expected, warnings.Length);
        Assert.All(warnings, warning =>
        {
            Assert.Contains("projects/project-a/subscriptions/workers", warning.Message, StringComparison.Ordinal);
            Assert.Equal(refusal, Assert.IsType<RpcException>(warning.Exception).StatusCode);
        });
    }

    [Theory]
    [InlineData(5, false)]
    [InlineData(0, true)] // what the delay is there for
    public async Task AJobWhoseDependencyIsAwayForThreeSeconds_KeepsItsAttempts(int redeliveryDelaySeconds, bool dies)
    {
        // As the documentation sets a subscription up: five deliveries, and no word about a pause between them.
        var service = new PubSubLike(_clock) { MaxDeliveries = 5 };
        service.Send("job");
        var began = _clock.GetUtcNow();
        var attempts = 0;
        using var subscriber = Worker(
            service,
            _ =>
            {
                Interlocked.Increment(ref attempts);
                return _clock.GetUtcNow() < began + TimeSpan.FromSeconds(3) ? Task.FromException(new IOException("the dependency is away")) : Task.CompletedTask;
            },
            configure: options => options.RedeliveryDelay = TimeSpan.FromSeconds(redeliveryDelaySeconds));

        // The clock stands still until the failed message waits, or has used up its deliveries.
        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(
            () => service.IsDead("job") || _clock.NextTimerDueAt == began + TimeSpan.FromSeconds(5),
            "the failed message neither waits nor comes again");
        Assert.Equal((dies, dies ? 5 : 1), (service.IsDead("job"), attempts));
        if (!dies)
        {
            await PassTimeAsync(service, () => service.IsAcknowledged("job"), "the job does not come again");
            Assert.Equal(2, attempts);
        }

        await StopAsync(subscriber);
    }

    // ---------------------------------------------------------------- the pause after a failure

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AFailedMessage_GoesBackAfterTheRedeliveryDelay(bool worker)
    {
        Assert.Equal(TimeSpan.FromSeconds(5), new GooglePubSubSubscriberOptions().RedeliveryDelay);
        await using var dispatcher = Dispatcher(() => Task.FromException(new InvalidOperationException("handler failed")), worker: worker);
        var reply = dispatcher.HandleAsync(Message("job"), CancellationToken.None);

        Assert.False(reply.IsCompleted, "handed back at once, it is delivered again at once");
        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromSeconds(5), "the message is not handed back");
        Assert.Equal(SubscriberClient.Reply.Nack, await reply.WaitAsync(HangGuard));
    }

    [Fact]
    public async Task WithoutARedeliveryDelay_AFailedMessageGoesBackAtOnce()
    {
        await using var dispatcher = Dispatcher(
            () => Task.FromException(new InvalidOperationException("handler failed")),
            options => options.RedeliveryDelay = TimeSpan.Zero);
        Assert.Equal(SubscriberClient.Reply.Nack, await dispatcher.HandleAsync(Message("job"), CancellationToken.None).WaitAsync(HangGuard));
    }

    [Fact]
    public async Task AStop_DoesNotWaitForAFailedMessage_AndHandsItBackOnce()
    {
        await using var dispatcher = Dispatcher(() => Task.FromException(new InvalidOperationException("handler failed")));
        var reply = dispatcher.HandleAsync(Message("job"), CancellationToken.None);
        await UntilAsync(() => _clock.NextTimerDueAt is not null, "the failed message does not wait");

        await dispatcher.DrainInFlightAsync(TimeSpan.FromSeconds(10), _clock).WaitAsync(HangGuard);
        Assert.False(reply.IsCompleted, "handed back before the client stops, the message comes straight back");
        dispatcher.ReleaseHeldDeliveries();
        Assert.Equal(SubscriberClient.Reply.Nack, await reply.WaitAsync(HangGuard));
    }

    [Theory]
    [InlineData(-1, false)]
    [InlineData(0, true)]
    [InlineData(59, true)]
    [InlineData(60, false)] // as long as the client keeps a message at all here
    public void ARedeliveryDelayOutOfRange_FailsStartup(int seconds, bool accepted)
    {
        var options = new GooglePubSubSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(seconds), MaxTotalAckExtension = TimeSpan.FromMinutes(1) };
        void Validate() => GooglePubSubMessageDispatcher.ValidateOptions(new GooglePubSubAsyncResponseOptions(), options, GooglePubSubSubscriberRole.Worker);

        if (accepted)
            Validate();
        else
            Assert.Contains("WorkerSubscriber.RedeliveryDelay", Assert.Throws<InvalidOperationException>(Validate).Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- the order of responses

    [Theory]
    [InlineData("attribute", null)]
    [InlineData("attribute in another case", null)]
    [InlineData("body", null)]
    [InlineData("attribute", "tenant")] // an ordering key that the subscription does not go by
    public async Task ResponsesToOneWait_KeepTheirOrder_AndHoldUpNobodyElse(string idIn, string? orderingKey)
    {
        const int others = 20;
        var service = new PubSubLike(_clock);
        SendResponse("a-1", "wait-a");
        SendResponse("a-2", "wait-a");
        for (var i = 0; i < others; i++)
            SendResponse($"b-{i}", $"wait-b{i}");
        SendResponse("a-3", "wait-a");
        var steps = new ConcurrentQueue<string>();
        var ids = new ConcurrentDictionary<string, string?>();
        var busy = NewSignal();
        using var subscriber = Responses(service, async (body, id) =>
        {
            var name = body[(body.IndexOf('#') + 1)..].TrimEnd('"', '}');
            ids[name] = id;
            steps.Enqueue($"{name} starts");
            if (name == "a-1")
                await busy.Task;
            steps.Enqueue($"{name} ends");
        });

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => steps.Count(step => step[0] == 'b' && step.EndsWith("ends", StringComparison.Ordinal)) == others, () => $"one busy waiter holds up the others: {string.Join(", ", steps)}");
        Assert.DoesNotContain("a-2 starts", steps);
        busy.SetResult();
        await UntilAsync(() => steps.Contains("a-3 ends"), () => $"the other responses to the same wait are not handled: {string.Join(", ", steps)}");
        await StopAsync(subscriber);

        Assert.Equal(["a-1 starts", "a-1 ends", "a-2 starts", "a-2 ends", "a-3 starts", "a-3 ends"], steps.Where(step => step[0] == 'a'));
        Assert.All(ids, pair => Assert.Equal(pair.Key[0] == 'a' ? "wait-a" : $"wait-{pair.Key.Replace("-", "", StringComparison.Ordinal)}", pair.Value));

        void SendResponse(string name, string id)
            => service.Send(
                name,
                idIn == "body" ? $$"""{"CorrelationId":"{{id}}","Name":"#{{name}}"}""" : $"#{name}",
                idIn switch { "attribute" => ("correlationId", id), "body" => null, _ => ("CORRELATIONID", id) },
                orderingKey);
    }

    [Fact]
    public async Task AResponseThatWaitsForAnEarlierOne_KeepsItsMessage()
    {
        // The first one takes longer than Pub/Sub holds a message without an extension.
        var service = new PubSubLike(_clock);
        service.Send("first", "first", ("correlationId", "wait"));
        service.Send("second", "second", ("correlationId", "wait"));
        var handled = new ConcurrentQueue<string>();
        using var subscriber = Responses(service, async (body, _) =>
        {
            handled.Enqueue(body);
            if (body == "first")
                await Task.Delay(TimeSpan.FromSeconds(100), _clock);
        });

        await subscriber.StartAsync(CancellationToken.None);

        // The second one waits only so long for an earlier one that never begins.
        await UntilAsync(() => !handled.IsEmpty, "the first response is not handled");
        await PassTimeAsync(service, () => service.IsAcknowledged("second"), "the second response is never acknowledged");
        await StopAsync(subscriber);
        Assert.Equal(["first", "second"], handled);
    }

    [Fact]
    public async Task AResponseThatTheClientHasDropped_HoldsUpTheNextOneOnlyForAMoment()
    {
        // With exactly-once delivery the client library drops a message whose receipt Pub/Sub refuses. It tells nobody, and
        // the message comes again when its deadline is over.
        var service = new PubSubLike(_clock) { RefusesReceiptOf = "first" };
        service.Send("first", "first", ("correlationId", "wait"));
        var handled = new ConcurrentQueue<string>();
        using var subscriber = Responses(service, (body, _) =>
        {
            handled.Enqueue(body);
            return Task.CompletedTask;
        });

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => service.HasRefusedAReceipt, "nobody confirms the receipt");
        service.Send("second", "second", ("correlationId", "wait"));
        var limit = _clock.GetUtcNow() + TimeSpan.FromSeconds(10);
        await UntilAsync(() => _clock.TimersDueAt(limit) == 1, "the second response does not wait for the first, or it does for ever");
        _clock.AdvanceTo(limit);
        await UntilAsync(() => service.IsAcknowledged("second"), "a response that was dropped holds up the next one");
        await PassTimeAsync(service, () => service.IsAcknowledged("first"), "the message that was dropped does not come again");
        await StopAsync(subscriber);
        Assert.Equal(["second", "first"], handled);
    }

    [Theory]
    [InlineData(false)] // the subscriber stops
    [InlineData(true)]  // its client has ended, and is replaced
    public async Task AResponseThatWaitsForAnEarlierOne_GoesBack_WhenNothingMoreMayStart(bool clientEnds)
    {
        var (first, second) = (Response("first", "wait"), Response("second", "wait"));
        var order = Order();
        order.Arrange(Pull(first, second));
        var started = new ConcurrentQueue<string>();
        var end = NewSignal();
        using var client = new CancellationTokenSource();
        await using var dispatcher = Dispatcher(
            message =>
            {
                started.Enqueue(message.MessageId);
                return end.Task;
            },
            worker: false,
            order: order);
        var running = dispatcher.HandleAsync(first, client.Token);
        var waiting = dispatcher.HandleAsync(second, client.Token);
        await UntilAsync(() => !started.IsEmpty, "the first response is not handled");

        // The first one goes on for longer than anybody waits for it.
        var drain = Task.CompletedTask;
        if (clientEnds)
        {
            client.Cancel();
        }
        else
        {
            Assert.Equal(1, dispatcher.InFlightCount);
            drain = dispatcher.DrainInFlightAsync(TimeSpan.FromMinutes(1), _clock);
            dispatcher.ReleaseHeldDeliveries();
        }

        Assert.Equal(SubscriberClient.Reply.Nack, await waiting.WaitAsync(HangGuard));
        end.SetResult();
        Assert.Equal(SubscriberClient.Reply.Ack, await running.WaitAsync(HangGuard));
        await drain.WaitAsync(HangGuard);
        Assert.Equal(["first"], started);
        Assert.Equal(0, order.Count);
    }

    [Fact]
    public async Task AFailedResponse_DoesNotKeepTheNextOneBackForItsDelay()
    {
        // It comes again behind that one in any case.
        var (first, second) = (Response("first", "wait"), Response("second", "wait"));
        var order = Order();
        order.Arrange(Pull(first, second));
        await using var dispatcher = Dispatcher(
            message => message == first ? Task.FromException(new InvalidOperationException("handler failed")) : Task.CompletedTask,
            worker: false,
            order: order);

        var failed = dispatcher.HandleAsync(first, CancellationToken.None);
        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(second, CancellationToken.None).WaitAsync(HangGuard));
        Assert.False(failed.IsCompleted);
        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromSeconds(5), "the failed response does not wait");
        Assert.Equal(SubscriberClient.Reply.Nack, await failed.WaitAsync(HangGuard));
    }

    [Fact]
    public async Task UnderEarlyAck_ResponsesToOneWait_GetIntoTheQueueInTheirOrder()
    {
        var service = new PubSubLike(_clock);
        var names = Enumerable.Range(0, 50).Select(static i => $"response-{i}").ToArray();
        foreach (var name in names)
            service.Send(name, name, ("correlationId", "wait"));
        var handled = new ConcurrentQueue<string>();
        using var subscriber = Responses(
            service,
            (body, _) =>
            {
                handled.Enqueue(body);
                return Task.CompletedTask;
            },
            options => options.UseAckAfterEnqueue(1, 8, Second));

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => handled.Count == names.Length, () => $"{handled.Count} of {names.Length} responses are handled");
        await StopAsync(subscriber);
        Assert.Equal(names, handled);
    }

    [Fact]
    public void AResponseThatHasGivenUp_LeavesTheNextOneBehindTheFirst()
    {
        // The client of both has ended. The first is still being worked on, and the next client brings a third one.
        var (first, second, third) = (Response("first", "wait"), Response("second", "wait"), Response("third", "wait"));
        var order = Order();
        order.Arrange(Pull(first, second));
        var (running, waiting) = (order.Begin(first)!, order.Begin(second)!);
        Assert.Equal((true, false), (running.HasCome, waiting.HasCome));
        waiting.End(SubscriberClient.Reply.Nack);

        order.Arrange(Pull(third));
        var next = order.Begin(third)!;
        Assert.False(next.HasCome);
        running.End(SubscriberClient.Reply.Ack);
        Assert.True(next.HasCome);
        next.End(SubscriberClient.Reply.Ack);
        Assert.Equal(0, order.Count);
    }

    [Fact]
    public void WhatTheClientDrops_IsNotKeptForEver_AndWhatItStartsLateHasItsOrder()
    {
        var order = Order();
        var late = Response("late", "wait");
        order.Arrange(Pull(late));
        for (var i = 0; i < 100; i++)
        {
            order.Arrange(Pull([.. Enumerable.Range(0, 100).Select(n => Response($"dropped-{i}-{n}", $"wait-{i}-{n}"))]));
            _clock.Advance(TimeSpan.FromSeconds(10));
        }

        Assert.InRange(order.Count, 0, 1100);

        var next = Response("next", "wait");
        var started = order.Begin(late)!;
        order.Arrange(Pull(next));
        Assert.False(order.Begin(next)!.HasCome);
        started.End(SubscriberClient.Reply.Ack);
        Assert.True(order.Begin(next)!.HasCome);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseThatComesOnceMoreWhileItIsInHand_IsNotHandled_AndGetsTheSameReply(bool fails)
    {
        var (first, again) = (Response("first", "wait"), Response("first", "wait"));
        var order = Order();
        var handled = 0;
        var end = NewSignal();
        await using var dispatcher = Dispatcher(
            async _ =>
            {
                Interlocked.Increment(ref handled);
                await end.Task;
                if (fails)
                    throw new InvalidOperationException("handler failed");
            },
            options => options.RedeliveryDelay = TimeSpan.Zero,
            worker: false,
            order: order);

        order.Arrange(Pull(first));
        var one = dispatcher.HandleAsync(first, CancellationToken.None);
        order.Arrange(Pull(again));
        var other = dispatcher.HandleAsync(again, CancellationToken.None);
        end.SetResult();
        var expected = fails ? SubscriberClient.Reply.Nack : SubscriberClient.Reply.Ack;
        Assert.Equal((expected, expected), (await one.WaitAsync(HangGuard), await other.WaitAsync(HangGuard)));
        Assert.Equal(1, handled);
        Assert.Equal(0, order.Count);

        // After that it is a response like any other: one that has failed has to be handled when it comes again.
        var later = Response("first", "wait");
        order.Arrange(Pull(later));
        Assert.Equal(expected, await dispatcher.HandleAsync(later, CancellationToken.None).WaitAsync(HangGuard));
        Assert.Equal(2, handled);
    }

    private ResponseOrder Order() => new(message => message.Attributes["correlationId"], _clock);

    private static PubsubMessage Response(string name, string correlationId)
    {
        var message = Message(name);
        message.Attributes["correlationId"] = correlationId;
        return message;
    }

    private static StreamingPullResponse Pull(params PubsubMessage[] messages)
        => new() { ReceivedMessages = { messages.Select(message => new ReceivedMessage { AckId = message.MessageId, Message = message }) } };

    // ---------------------------------------------------------------- a recovery callback that waits

    public interface IOrders
    {
        Task GoOnAsync(string correlationId);
    }

    public sealed class Answer : IAsyncResponsePayload
    {
        public string? Name { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    private sealed class Orders(Func<string, Task> goOn) : IOrders
    {
        public Task GoOnAsync(string correlationId) => goOn(correlationId);
    }

    /// <summary>
    /// "Resume should re-attach", says the guide: to the id that the callback was called for. The answer may have come along with
    /// the response that has called it, or while it waits.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)] // a callback inside that one waits
    public async Task ACallbackThatWaitsForItsOwnId_GetsTheNextResponseToIt(bool cameAlong, bool inside)
    {
        var service = new PubSubLike(_clock);
        var calls = new ConcurrentQueue<string>();
        var answers = new ConcurrentQueue<string?>();
        await using var application = await AfterADeployAsync(
            async (services, id) =>
            {
                calls.Enqueue(id);
                if (inside && id == "order")
                    await services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer(), "inside");
                else
                    answers.Enqueue((await services.GetRequiredService<IAsyncResponseBuilder>().For<Answer>("order").WithTimeout(LongWait).WaitAsync()).Name);
            },
            inside ? ["order", "inside"] : ["order"]);
        using var subscriber = Responses(service, application.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync);

        SendAnswer(service, "first", "order");
        if (cameAlong)
            SendAnswer(service, "second", "order");
        await subscriber.StartAsync(CancellationToken.None);
        await UntilSomebodyWaitsAsync(application, "order", unless: () => !answers.IsEmpty);
        if (!cameAlong)
            SendAnswer(service, "second", "order");

        await UntilAsync(
            () => service.IsAcknowledged("first") && service.IsAcknowledged("second"),
            () => $"the answer waits for the callback that waits for it: {calls.Count} callback(s) called, {answers.Count} answer(s)");
        await StopAsync(subscriber);
        Assert.Equal(["second"], answers);
        Assert.Equal(inside ? ["order", "inside"] : ["order"], calls);
    }

    [Fact]
    public async Task AResponseThatComesOnceMore_IsNotTheAnswerThatItsOwnCallbackWaitsFor()
    {
        // Pub/Sub delivers a message again when its deadline has run out, over an outage say, or when its client has ended.
        var service = new PubSubLike(_clock);
        var calls = new ConcurrentQueue<string>();
        var answers = new ConcurrentQueue<string?>();
        await using var application = await AfterADeployAsync(
            async (services, id) =>
            {
                calls.Enqueue(id);
                if (id == "order")
                    answers.Enqueue((await services.GetRequiredService<IAsyncResponseBuilder>().For<Answer>(id).WithTimeout(LongWait).WaitAsync()).Name);
            },
            "order",
            "another");
        using var subscriber = Responses(service, application.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync);

        SendAnswer(service, "first", "order");
        await subscriber.StartAsync(CancellationToken.None);
        await UntilSomebodyWaitsAsync(application, "order");
        service.DeliverAgain("first");
        await UntilAsync(() => service.CountDeliveries("first") == 2, "the response does not come again");
        SendAnswer(service, "behind it", "another");
        await UntilAsync(() => service.IsAcknowledged("behind it"), "nothing else is handled while the callback waits");
        SendAnswer(service, "second", "order");

        await UntilAsync(() => service.IsAcknowledged("first") && service.IsAcknowledged("second"), "not every message is acknowledged");
        await StopAsync(subscriber);
        Assert.Equal(["second"], answers);
        Assert.Equal(["order", "another"], calls);
    }

    [Fact]
    public async Task ASecondResponseToAnId_WaitsForACallbackThatWaitsForSomethingElse()
    {
        // The registration is still there meanwhile: called for the second one as well, the callback would send its next request twice.
        var service = new PubSubLike(_clock);
        var calls = new ConcurrentQueue<string>();
        await using var application = await AfterADeployAsync(
            async (services, id) =>
            {
                calls.Enqueue(id);
                if (id == "order")
                    await services.GetRequiredService<IAsyncResponseBuilder>().For<Answer>("next").WithTimeout(LongWait).WaitAsync();
            },
            "order",
            "another");
        using var subscriber = Responses(service, application.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync);

        SendAnswer(service, "first", "order");
        await subscriber.StartAsync(CancellationToken.None);
        await UntilSomebodyWaitsAsync(application, "next");
        SendAnswer(service, "second", "order");
        SendAnswer(service, "behind it", "another");
        await UntilAsync(() => service.IsAcknowledged("behind it"), "nothing else is handled while the callback waits");
        Assert.False(service.IsAcknowledged("second"));
        Assert.Equal(["order", "another"], calls);

        SendAnswer(service, "the next one", "next");
        await UntilAsync(() => service.IsAcknowledged("first") && service.IsAcknowledged("second"), "the callback does not get its answer");
        await StopAsync(subscriber);
        Assert.Equal(["order", "another"], calls);
    }

    private static readonly TimeSpan LongWait = TimeSpan.FromHours(1);

    private static void SendAnswer(PubSubLike service, string name, string correlationId)
        => service.Send(name, $$"""{"Name":"{{name}}"}""", ("correlationId", correlationId));

    /// <summary>An application whose waits for <paramref name="lost"/> have ended with their process: a response to one of the ids calls <paramref name="goOn"/>.</summary>
    private static async Task<ServiceProvider> AfterADeployAsync(Func<IServiceProvider, string, Task> goOn, params string[] lost)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IOrders>(provider => new Orders(id => goOn(provider, id)));
        services.AddAsyncResponse().WithInMemoryChannel();
        var application = services.BuildServiceProvider();
        foreach (var id in lost)
        {
            await application.GetRequiredService<IRecoveryStateStore>().SaveAsync(
                id,
                new RecoveryState
                {
                    RegistrationId = Guid.NewGuid(),
                    CorrelationId = id,
                    PayloadTypeFullName = typeof(Answer).FullName,
                    RegisteredAtUtc = DateTime.UtcNow,
                    ResumeCallback = CallbackExpressionConverter.ToReflectionCall<IOrders>(orders => orders.GoOnAsync(Placeholder.CorrelationId()))
                },
                2 * LongWait);
        }

        return application;
    }

    private static Task UntilSomebodyWaitsAsync(IServiceProvider application, string id, Func<bool>? unless = null)
    {
        var waits = application.GetRequiredService<IActiveSubscriberProbe>();
        return UntilAsync(() => unless?.Invoke() is true || waits.CountActiveSubscribersAsync(id).AsTask().Result > 0, $"nobody waits for '{id}'");
    }

    // ---------------------------------------------------------------- the message as it was sent

    [Theory]
    [InlineData(false, "")]
    [InlineData(false, "tenant")]
    [InlineData(true, "tenant")]
    public async Task UnderEarlyAck_TheReportCarriesTheMessageAsItWasSent(bool orderedSubscription, string orderingKey)
    {
        // It may be all that is left of the response, and somebody may publish it again.
        var service = new PubSubLike(_clock) { KeepsOrder = orderedSubscription };
        service.Send("response", "{}", ("correlationId", "wait"), orderingKey);
        var reported = new TaskCompletionSource<PubsubMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscriber = Responses(
            service,
            (_, _) => Task.FromException(new InvalidOperationException("handler failed")),
            options =>
            {
                options.UseAckAfterEnqueue(1, 8, Second);
                options.OnBackgroundFailure = context =>
                {
                    reported.TrySetResult(context.Message);
                    return ValueTask.CompletedTask;
                };
            });

        await subscriber.StartAsync(CancellationToken.None);
        var message = await reported.Task.WaitAsync(HangGuard);
        await StopAsync(subscriber);
        Assert.Equal(orderingKey, message.OrderingKey);
        Assert.Equal("wait", message.Attributes["correlationId"]);
    }

    // ---------------------------------------------------------------- flows that wait

    [Theory]
    [InlineData(true, null)]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    [InlineData(false, null)]
    public async Task TheEngineIsTold_ToReplaceAMessageThatIsADayOld(bool worker, int? attempt)
    {
        // Pub/Sub drops a message at the end of its retention, held or not.
        (DateTime? Ends, bool Again)? told = null;
        await using var dispatcher = Dispatcher(
            () =>
            {
                told = DeliverySlot.Current is { } slot ? (slot.MessageEndsUtc, slot.IsRedelivery) : null;
                return Task.CompletedTask;
            },
            worker: worker);
        var published = _clock.GetUtcNow() - TimeSpan.FromHours(3);
        var message = Message("wake-up");
        message.PublishTime = Timestamp.FromDateTimeOffset(published);
        if (attempt is { } count)
            message.Attributes["googclient_deliveryattempt"] = count.ToString(System.Globalization.CultureInfo.InvariantCulture);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(message, CancellationToken.None).WaitAsync(HangGuard));
        Assert.Equal(worker ? ((published + TimeSpan.FromDays(1)).UtcDateTime, attempt > 1) : (null, false), told);
        Assert.True(told is { Ends: null or { Kind: DateTimeKind.Utc } });
    }

    [Theory]
    [InlineData(true, "MaxOutstandingMessages")]
    [InlineData(true, "MaxOutstandingBytes")]
    [InlineData(false, "MaxOutstandingMessages")] // recovery callbacks that wait
    public async Task WhenThoseThatWaitHoldEveryPlace_AWarningSaysSoAfterAMinute_AndThenEveryHour(bool worker, string option)
    {
        var answer = NewSignal();
        var waiting = 0;
        await using var dispatcher = Dispatcher(
            async () =>
            {
                DeliverySlot.Current?.Leave();
                Interlocked.Increment(ref waiting);
                await answer.Task;
            },
            options =>
            {
                if (option == "MaxOutstandingMessages")
                    options.MaxOutstandingMessages = 2;
                else
                    options.MaxOutstandingBytes = 2_000;
            },
            worker);
        int Warnings() => _logger.Levels.Count(entry => entry.Level is LogLevel.Warning && entry.Message.Contains($"{(worker ? "Worker" : "Response")}Subscriber.{option}", StringComparison.Ordinal));

        Task[] deliveries = [dispatcher.HandleAsync(Message("flow-1", 1_000), CancellationToken.None), dispatcher.HandleAsync(Message("flow-2", 1_000), CancellationToken.None)];
        await UntilAsync(() => Volatile.Read(ref waiting) == 2, "the flows do not begin to wait");
        Assert.Equal(0, Warnings());
        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromMinutes(1), "nobody looks whether anything is received any more");
        await UntilAsync(() => Warnings() == 1, () => $"nothing is received any more, and nothing says so: {string.Join(" | ", _logger.Messages)}");
        Assert.Contains(worker ? "2 durable flow(s) wait" : "2 recovery callback(s) wait", _logger.Messages.Single(message => message.Contains(option, StringComparison.Ordinal)), StringComparison.Ordinal);
        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromHours(1), "once is all there is, however long it lasts");
        await UntilAsync(() => Warnings() == 2, "once is all there is, however long it lasts");

        answer.SetResult();
        await Task.WhenAll(deliveries).WaitAsync(HangGuard);
        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromHours(1), "nobody looks again");
        await UntilAsync(() => _clock.NextTimerDueAt is null, "it goes on looking although there are places");
        Assert.Equal(2, Warnings());
    }

    [Fact]
    public async Task WhenJobsThatRunForLongHoldEveryPlace_NobodyIsWarned()
    {
        // To run so many at once, and no more, is what the option is for.
        var end = NewSignal();
        await using var dispatcher = Dispatcher(() => end.Task, options => options.MaxOutstandingMessages = 1);
        var job = dispatcher.HandleAsync(Message("job"), CancellationToken.None);

        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromMinutes(1), "nobody looks whether anything is received any more");
        await UntilAsync(() => _clock.NextTimerDueAt == _clock.GetUtcNow() + TimeSpan.FromHours(1), "it does not look again");
        Assert.Equal(LogLevel.Information, Assert.Single(_logger.Levels, entry => entry.Message.Contains("MaxOutstandingMessages", StringComparison.Ordinal)).Level);
        end.SetResult();
        await job.WaitAsync(HangGuard);
    }

    [Fact]
    public async Task ASubscriberThatIsMerelyBusy_IsNotWarnedAbout()
    {
        // Every place is taken most of the time, but none for long.
        var ends = new ConcurrentDictionary<string, TaskCompletionSource>();
        await using var dispatcher = Dispatcher(
            message => ends.GetOrAdd(message.MessageId, _ => NewSignal()).Task,
            options => options.MaxOutstandingMessages = 2);
        var first = dispatcher.HandleAsync(Message("1"), CancellationToken.None);
        var second = dispatcher.HandleAsync(Message("2"), CancellationToken.None);
        await UntilAsync(() => ends.Count == 2, "the jobs do not run");
        await UntilAsync(() => _clock.NextTimerDueAt is not null, "nobody looks whether anything is received any more");
        _clock.Advance(TimeSpan.FromSeconds(30));
        ends["1"].SetResult();
        await first.WaitAsync(HangGuard);
        var third = dispatcher.HandleAsync(Message("3"), CancellationToken.None);
        await UntilAsync(() => ends.Count == 3, "the next job does not run");

        await _clock.AdvanceToTimerAsync(_clock.GetUtcNow() + TimeSpan.FromSeconds(30), "nobody looks whether anything is received any more");
        await UntilAsync(() => _clock.NextTimerDueAt == _clock.GetUtcNow() + TimeSpan.FromSeconds(30), "it does not look again when the minute is over");
        Assert.DoesNotContain(_logger.Messages, message => message.Contains("MaxOutstandingMessages", StringComparison.Ordinal));
        ends["2"].SetResult();
        ends["3"].SetResult();
        await Task.WhenAll(second, third).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task WhatAnEndedClientHasHandedOver_TakesNoPlaceOfTheNextOne()
    {
        // Two flows wait. Pub/Sub ends their client, and delivers their messages once more to the next one: that is two of its three places.
        var answer = NewSignal();
        var waiting = 0;
        var clients = new ConcurrentQueue<HandDrivenClient>();
        var options = PubSubOptions();
        options.WorkerSubscriber.MaxOutstandingMessages = 3;
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(async () =>
        {
            DeliverySlot.Current?.Leave();
            Interlocked.Increment(ref waiting);
            await answer.Task;
        });
        using var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            _logger.For<GooglePubSubWorkerSubscriber>(),
            (_, _, _) =>
            {
                clients.Enqueue(new HandDrivenClient());
                return Task.FromResult<IGooglePubSubSubscriberClient>(clients.Last());
            })
        {
            Clock = _clock
        };

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => !clients.IsEmpty && clients.Last().IsStarted, "the subscriber has no client");
        clients.Last().HandOver(Message("flow-1"), Message("flow-2"));
        await UntilAsync(() => Volatile.Read(ref waiting) == 2, "the flows do not begin to wait");
        clients.Last().End(new RpcException(new Status(StatusCode.PermissionDenied, "revoked")));
        await UntilAsync(() => clients.Count == 2 && clients.Last().IsStarted, "the client is not replaced");
        clients.Last().HandOver(Message("flow-1"), Message("flow-2"));
        await UntilAsync(() => Volatile.Read(ref waiting) == 4, "the next client's messages are not handled");

        _clock.Advance(TimeSpan.FromSeconds(30));
        clients.Last().HandOver(Message("flow-3"));
        await UntilAsync(() => Volatile.Read(ref waiting) == 5, "the next client's messages are not handled");
        await UntilAsync(
            () =>
            {
                if (_clock.NextTimerDueAt is { } due)
                    _clock.AdvanceTo(due);
                return _logger.Messages.Any(message => message.Contains("handed out nothing more", StringComparison.Ordinal));
            },
            "nothing says that every place is taken");
        Assert.Contains(" 3 message(s)", _logger.Messages.First(message => message.Contains("handed out nothing more", StringComparison.Ordinal)), StringComparison.Ordinal);

        answer.SetResult();
        await StopAsync(subscriber);
    }

    /// <summary>A client library that hands over what the test gives it, and ends when the test says so.</summary>
    private sealed class HandDrivenClient : IGooglePubSubSubscriberClient
    {
        private readonly CancellationTokenSource _handlers = new();
        private readonly TaskCompletionSource _run = NewSignal();
        private Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>>? _handler;

        public bool IsStarted => Volatile.Read(ref _handler) is not null;

        public void HandOver(params PubsubMessage[] messages)
        {
            foreach (var message in messages)
                _ = _handler!(message, _handlers.Token);
        }

        public void End(Exception error)
        {
            _handlers.Cancel();
            _run.TrySetException(error);
        }

        public Task StartAsync(Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler)
        {
            Volatile.Write(ref _handler, handler);
            return _run.Task;
        }

        public Task StopAsync(SubscriberClient.ShutdownOptions options, CancellationToken cancellationToken)
        {
            _handlers.Cancel();
            _run.TrySetResult();
            return Task.CompletedTask;
        }
    }

    // ---------------------------------------------------------------- an application with one subscription

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASubscriberWithoutASubscription_IsNotStarted_AndSaysSoOnce(bool workerOnly)
    {
        var states = new SubscriberStates();
        var options = new GooglePubSubAsyncResponseOptions { ProjectId = "project-a" };
        if (workerOnly)
            options.WorkerSubscriptionId = "workers";
        else
            options.ResponseSubscriptionId = "responses";
        using BackgroundService unused = workerOnly
            ? new GooglePubSubResponseIngressSubscriber(Options.Create(options), Mock.Of<IAsyncResponseIngress>(), _logger.For<GooglePubSubResponseIngressSubscriber>(), NoClient, states: states)
            : new GooglePubSubWorkerSubscriber(Options.Create(options), Mock.Of<IAsyncResponseIngress>(), _logger.For<GooglePubSubWorkerSubscriber>(), NoClient, states: states);

        await unused.StartAsync(CancellationToken.None);
        await unused.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Null(unused.ExecuteTask);
        Assert.Empty(states.All);
        Assert.Contains(workerOnly ? "ResponseSubscriptionId" : "WorkerSubscriptionId", Assert.Single(_logger.Messages), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WithoutAnySubscription_TheStartIsRefused(bool worker)
    {
        var options = Options.Create(new GooglePubSubAsyncResponseOptions { ProjectId = "project-a" });
        using BackgroundService subscriber = worker
            ? new GooglePubSubWorkerSubscriber(options, Mock.Of<IAsyncResponseIngress>(), _logger.For<GooglePubSubWorkerSubscriber>(), NoClient)
            : new GooglePubSubResponseIngressSubscriber(options, Mock.Of<IAsyncResponseIngress>(), _logger.For<GooglePubSubResponseIngressSubscriber>(), NoClient);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));
        Assert.Contains("SubscriptionId must be configured", refusal.Message, StringComparison.Ordinal);
    }

    private static Task<IGooglePubSubSubscriberClient> NoClient(SubscriptionName subscription, GooglePubSubSubscriberOptions options, CancellationToken cancellationToken)
        => throw new InvalidOperationException("nothing is to be received");

    // ---------------------------------------------------------------- how a subscriber is doing

    [Fact]
    public async Task ASubscriber_SaysWhetherItsPullsWork_AndHowManyFlowsWait()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        var service = new PubSubLike(_clock) { RefusesPulls = true };
        var answer = NewSignal();
        using var subscriber = Worker(
            service,
            async _ =>
            {
                DeliverySlot.Current?.Leave();
                await answer.Task;
            },
            states: states);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => states.All is [{ Condition: SubscriberCondition.Failing }], "a refused pull is no failure");
        var state = Assert.Single(states.All);
        Assert.Equal(("google_pubsub", "worker", SubscriberCondition.Failing), (state.Transport, state.Role, state.Condition));

        service.RefusesPulls = false;
        service.Send("flow");
        await PassTimeAsync(service, () => state.Condition is SubscriberCondition.Receiving, "a pull that works changes nothing");
        await UntilAsync(() => state.CountWaitingFlows?.Invoke() == 1, () => $"one flow waits, and {state.CountWaitingFlows?.Invoke()} are counted");
        answer.SetResult();
        await UntilAsync(() => state.CountWaitingFlows!() == 0, "a flow that has ended is still counted");
        await StopAsync(subscriber);
        Assert.Empty(states.All);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(1)]
    [InlineData(5)]
    public async Task AFailedAttempt_IsAnError(int? attempt)
    {
        // A DeadLetterPolicy tells the number of the attempt, and nobody how many there are. The message goes to the dead
        // letters without another word, so an alert has to go by what was logged before.
        await using var dispatcher = Dispatcher(
            () => Task.FromException(new InvalidOperationException("handler failed")),
            options => options.RedeliveryDelay = TimeSpan.Zero);
        var message = Message("job");
        if (attempt is { } count)
            message.Attributes["googclient_deliveryattempt"] = count.ToString(System.Globalization.CultureInfo.InvariantCulture);

        Assert.Equal(SubscriberClient.Reply.Nack, await dispatcher.HandleAsync(message, CancellationToken.None).WaitAsync(HangGuard));
        Assert.Equal(LogLevel.Error, Assert.Single(_logger.Levels, entry => entry.Message.Contains("handling failed", StringComparison.Ordinal)).Level);
    }

    [Theory]
    [InlineData(1000, 999)]
    [InlineData(2, 1)]
    public async Task TheLimitForWaitingFlows_IsBelowWhatIsHandedOutAtOnce(int maxOutstandingMessages, int expected)
    {
        // With as many flows waiting nothing more is received.
        var states = new SubscriberStates(timeProvider: _clock);
        using var subscriber = Worker(new PubSubLike(_clock), _ => Task.CompletedTask, states: states, configure: options => options.MaxOutstandingMessages = maxOutstandingMessages);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => states.All is [{ WaitingLimit: not null }], "the subscriber has no limit for waiting flows");
        Assert.Equal(expected, states.All[0].WaitingLimit);
        await StopAsync(subscriber);
    }

    [Fact]
    public void OnePullThatFails_IsNoFailureWhileAnotherOneWorks()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("google_pubsub", "worker", "workers");
        var pulls = new PullWatch(_logger, "projects/p/subscriptions/s", "Worker", _clock, state);
        var refused = new RpcException(new Status(StatusCode.Unavailable, "refused"));

        var (first, second) = (pulls.Open(), pulls.Open());
        Assert.Equal(SubscriberCondition.Starting, state.Condition);
        first.Answered(keepAlive: true);
        Assert.Equal(SubscriberCondition.Receiving, state.Condition);
        second.Ended(refused);
        Assert.Equal(SubscriberCondition.Receiving, state.Condition);
        first.Ended(error: null); // the service ends every pull now and then
        Assert.Equal(SubscriberCondition.Receiving, state.Condition);
        pulls.Open().Ended(refused);
        Assert.Equal(SubscriberCondition.Failing, state.Condition);
        var third = pulls.Open();
        third.Answered(keepAlive: false);
        Assert.Equal(SubscriberCondition.Receiving, state.Condition);
        third.Dropped(); // its client is replaced
        pulls.Open().Ended(refused);
        Assert.Equal(SubscriberCondition.Failing, state.Condition);

        // How the pulls end at the stop says nothing.
        pulls.Stop();
        pulls.Open().Ended(refused);
        pulls.Open().Answered(keepAlive: true);
        Assert.Equal(SubscriberCondition.Paused, state.Condition);
    }

    [Fact]
    public void AnOutageOfThreeMinutes_IsAnError()
    {
        // The client library goes on trying by itself, for three quarters of an hour before it gives up.
        var pulls = new PullWatch(_logger, "projects/p/subscriptions/s", "Worker", _clock);
        var refused = new RpcException(new Status(StatusCode.Unavailable, "refused"));
        LogLevel[] Lines() => [.. _logger.Levels.Where(entry => entry.Message.Contains("no streaming pull has worked", StringComparison.Ordinal)).Select(entry => entry.Level)];
        void RefuseFor(TimeSpan duration)
        {
            for (var passed = TimeSpan.Zero; passed <= duration; passed += TimeSpan.FromSeconds(30))
            {
                pulls.Open().Ended(refused);
                _clock.Advance(TimeSpan.FromSeconds(30));
            }
        }

        RefuseFor(TimeSpan.FromMinutes(2));
        Assert.Equal([LogLevel.Warning], Lines());
        RefuseFor(TimeSpan.FromMinutes(10));
        Assert.Equal([LogLevel.Warning, LogLevel.Error], Lines());

        // The next one begins anew.
        pulls.Open().Answered(keepAlive: true);
        RefuseFor(TimeSpan.FromMinutes(2));
        Assert.Equal([LogLevel.Warning, LogLevel.Error, LogLevel.Warning], Lines());
    }

    // ---------------------------------------------------------------- the first job

    [Fact]
    public async Task AJobPublishedBefore_DoesNotRunWhileALaterServiceIsStillStarting()
    {
        var service = new PubSubLike(_clock);
        service.Send("job");
        var late = new LateService();
        var states = new SubscriberStates();
        var ranAfterwards = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddHostedService<BackgroundService>(provider => Worker(
            service,
            _ =>
            {
                ranAfterwards.TrySetResult(late.HasStarted);
                return Task.CompletedTask;
            },
            states: states,
            host: provider.GetRequiredService<IHostApplicationLifetime>()));
        builder.Services.AddHostedService(_ => late);
        using var host = builder.Build();

        var starting = host.StartAsync();
        await late.Starting.Task.WaitAsync(HangGuard);
        await UntilAsync(() => states.All is [{ Condition: SubscriberCondition.Paused }], "the worker does not wait for the application");
        late.Go.SetResult();
        await starting.WaitAsync(HangGuard);
        Assert.True(await ranAfterwards.Task.WaitAsync(HangGuard), "the job ran while the application was still starting");
        await UntilStoppedAsync(host.StopAsync());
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

    // ---------------------------------------------------------------- header names, here and on the siblings

    [Theory]
    [InlineData("Google Pub/Sub")]
    [InlineData("Kafka")]
    [InlineData("RabbitMQ")]
    [InlineData("Redis")]
    public void AHeaderName_IsMatchedWhateverItsCase_AndExactlyFirst(string transport)
    {
        Assert.Equal("id", Extract(("CorrelationID", "id")));
        Assert.Equal("exact", Extract(("CorrelationID", "other"), ("correlationId", "exact")));
        Assert.Equal("exact", Extract(("correlationId", "exact"), ("CorrelationID", "other")));
        Assert.Null(Extract(("correlation", "id")));

        string? Extract(params (string Name, string Value)[] headers)
        {
            switch (transport)
            {
                case "Google Pub/Sub":
                {
                    var message = new PubsubMessage();
                    foreach (var (name, value) in headers)
                        message.Attributes[name] = value;
                    return GooglePubSubCorrelationIdExtractor.Extract(message, "{}", new GooglePubSubAsyncResponseOptions());
                }

                case "Kafka":
                    return KafkaCorrelationIdExtractor.Extract(
                        [.. headers.Select(header => KafkaTransportHeader.Utf8(header.Name, header.Value))], "{}", KafkaTestData.NewOptions());

                case "RabbitMQ":
                    return RabbitMqCorrelationIdExtractor.Extract(
                        new RabbitMqDelivery(
                            "consumer", 1, false, "", "queue",
                            new BasicProperties { Headers = headers.ToDictionary(header => header.Name, header => (object?)header.Value) },
                            default,
                            CancellationToken.None),
                        "{}",
                        new RabbitMqAsyncResponseOptions());

                default:
                    return RedisCorrelationIdExtractor.Extract(
                        new StreamEntry("1-0", [.. headers.Select(header => new NameValueEntry(header.Name, header.Value))]), "{}", new RedisAsyncResponseTransportOptions());
            }
        }
    }

    // ---------------------------------------------------------------- helpers

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static PubsubMessage Message(string id, int bytes = 0)
        => new() { MessageId = id, Data = ByteString.CopyFrom(new byte[bytes]) };

    private GooglePubSubMessageDispatcher Dispatcher(
        Func<Task> handler,
        Action<GooglePubSubSubscriberOptions>? configure = null,
        bool worker = true)
        => Dispatcher(_ => handler(), configure, worker);

    private GooglePubSubMessageDispatcher Dispatcher(
        Func<PubsubMessage, Task> handler,
        Action<GooglePubSubSubscriberOptions>? configure = null,
        bool worker = true,
        ResponseOrder? order = null)
    {
        var options = new GooglePubSubSubscriberOptions();
        configure?.Invoke(options);
        return GooglePubSubMessageDispatcher.Create((message, _) => handler(message), new GooglePubSubAsyncResponseOptions(), options, _logger, "workers", worker ? GooglePubSubSubscriberRole.Worker : GooglePubSubSubscriberRole.ResponseIngress, clock: _clock, order: order);
    }

    private static GooglePubSubAsyncResponseOptions PubSubOptions()
        => new()
        {
            ProjectId = "project-a",
            WorkerTopicId = "workers",
            WorkerSubscriptionId = "workers",
            ResponseSubscriptionId = "responses",
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };

    private GooglePubSubWorkerSubscriber Worker(
        PubSubLike service,
        Func<string, Task> handler,
        SubscriberStates? states = null,
        IHostApplicationLifetime? host = null,
        Action<GooglePubSubSubscriberOptions>? configure = null)
    {
        var options = PubSubOptions();
        configure?.Invoke(options.WorkerSubscriber);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(async (string body) =>
        {
            await handler(body);
            service.IsHandled(body);
        });
        GooglePubSubWorkerSubscriber? created = null;
        return created = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            _logger.For<GooglePubSubWorkerSubscriber>(),
            (subscription, subscriberOptions, cancellationToken) => ClientAsync(created!, service, subscription, subscriberOptions, cancellationToken),
            host,
            states)
        {
            Clock = _clock
        };
    }

    private GooglePubSubResponseIngressSubscriber Responses(PubSubLike service, Func<string, string?, Task> handler, Action<GooglePubSubSubscriberOptions>? configure = null)
    {
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns(async (string body, string? correlationId) =>
        {
            await handler(body, correlationId);
            service.IsHandled(body);
        });
        var options = PubSubOptions();
        configure?.Invoke(options.ResponseSubscriber);
        GooglePubSubResponseIngressSubscriber? created = null;
        return created = new GooglePubSubResponseIngressSubscriber(
            Options.Create(options),
            ingress.Object,
            _logger.For<GooglePubSubResponseIngressSubscriber>(),
            (subscription, subscriberOptions, cancellationToken) => ClientAsync(created!, service, subscription, subscriberOptions, cancellationToken))
        {
            Clock = _clock
        };
    }

    /// <summary>The transport's own builder. Nothing is changed but the wire and the clock.</summary>
    private async Task<IGooglePubSubSubscriberClient> ClientAsync(
        GooglePubSubSubscriberService subscriber,
        PubSubLike service,
        SubscriptionName subscription,
        GooglePubSubSubscriberOptions options,
        CancellationToken cancellationToken)
    {
        var time = new ClientTime(_clock, service);
        var builder = subscriber.CreateBuilder(subscription, options);
        builder.CallInvoker = service;
        builder.Settings.Scheduler = time;
        builder.Settings.Clock = time;
        builder.ApiSettings.Scheduler = time;
        builder.ApiSettings.Clock = time;
        return new GooglePubSubSubscriberClientAdapter(await builder.BuildAsync(cancellationToken));
    }

    private sealed class ClientTime(VirtualTimeProvider clock, PubSubLike service) : IScheduler, IClock
    {
        /// <summary>
        /// The client extends the deadline of what a pull has brought every 45 seconds, 15 before it is over. Right behind the
        /// timer for that it sets one of half that margin, and nowhere else.
        /// </summary>
        private static readonly TimeSpan BehindAnExtensionTimer = TimeSpan.FromSeconds(7.5);

        public DateTime GetCurrentDateTimeUtc() => clock.GetUtcNow().UtcDateTime;

        public Task Delay(TimeSpan delay, CancellationToken cancellationToken)
        {
            var timer = Task.Delay(delay, clock, cancellationToken);
            if (delay == BehindAnExtensionTimer)
                service.ExtensionTimerIsSet();
            return timer;
        }
    }

    /// <summary>
    /// Lets time pass until the condition holds, from one thing that is due to the next. What comes of each happens on the
    /// thread pool, and late on a slow machine. So the service has a say in when the clock may go on. When nothing happens
    /// for five seconds, what it expects does not come: then the test is to show what becomes of that.
    /// </summary>
    private async Task PassTimeAsync(PubSubLike service, Func<bool> until, string otherwise)
    {
        var passing = Stopwatch.StartNew();
        var standing = Stopwatch.StartNew();
        while (!until())
        {
            if (passing.Elapsed > HangGuard)
                Assert.Fail(otherwise);

            if (_clock.NextTimerDueAt is { } due && (service.LetsTimePass(due) || standing.Elapsed > 5 * Second))
            {
                if (service.WaitsFor is { } missing)
                    _waitedInVainFor.Add($"{missing}, {_clock.GetUtcNow() - _began} after the start");
                _clock.AdvanceTo(due);
                standing.Restart();
            }
            else
            {
                await Task.Delay(1);
            }
        }
    }

    private Task StopAsync(BackgroundService subscriber) => UntilStoppedAsync(subscriber.StopAsync(CancellationToken.None));

    /// <summary>Waits for a stop, the short pauses of the client library included, which goes by the virtual clock.</summary>
    private async Task UntilStoppedAsync(Task stopping)
    {
        await UntilAsync(
            () =>
            {
                if (stopping.IsCompleted)
                    return true;

                if (_clock.NextTimerDueAt is { } due && due <= _clock.GetUtcNow() + Second)
                    _clock.AdvanceTo(due);
                return false;
            },
            "the subscriber does not stop");
        await stopping;
    }

    /// <summary>
    /// Pub/Sub at the level of its gRPC calls. A message is held for 60 seconds from its delivery or its last extension, and
    /// delivered again after that.
    /// </summary>
    private sealed class PubSubLike(VirtualTimeProvider clock) : CallInvoker
    {
        private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(60);

        private static readonly TimeSpan BetweenExtensions = TimeSpan.FromSeconds(45);

        private readonly object _gate = new();
        private readonly List<Stored> _messages = [];
        private readonly List<Lease> _leases = [];
        private DateTimeOffset? _acknowledgeOutageEnds;
        private DateTimeOffset? _extensionOutageEnds;
        private int _extensions;
        private int _openPulls;
        private bool _wasCalled;
        private volatile bool _refusesPulls;
        private volatile bool _hasRefusedAReceipt;

        private sealed class Stored(PubsubMessage message)
        {
            public PubsubMessage Message => message;
            public int Deliveries { get; set; }
            public DateTimeOffset HeldUntil { get; set; }

            /// <summary>The client does not extend it any more: it settles the message, or has dropped it.</summary>
            public bool IsLetGo { get; set; }

            /// <summary>The last try to acknowledge it was refused, or to extend it. The next one is due within a second.</summary>
            public (bool Acknowledge, bool Extend) IsRefused { get; set; }

            /// <summary>Its handler has ended well, and the client is about to acknowledge it, on another thread.</summary>
            public bool AwaitsItsAcknowledgement { get; set; }

            public bool IsGivenBack { get; set; }
            public bool IsAcknowledged { get; set; }
            public bool IsDead { get; set; }
            public string AckId => $"{message.MessageId}#{Deliveries}";
        }

        /// <summary>What one pull has brought. The client extends all of it together.</summary>
        private sealed class Lease(IReadOnlyList<(Stored Message, string AckId)> messages)
        {
            /// <summary>When the client has set its timer for the next extension; <c>null</c> until it has seen the messages.</summary>
            public DateTimeOffset? TimerSetAt { get; set; }

            /// <summary>That timer has gone off, and the client is about to ask for the extension, on another thread.</summary>
            public bool AwaitsItsExtension { get; set; }

            public bool Has(string ackId) => messages.Any(one => one.AckId == ackId);

            public bool IsHeld => messages.Any(one => one.Message.AckId == one.AckId && one.Message is { IsLetGo: false, IsGivenBack: false });
        }

        /// <summary>For how long acknowledgements are refused, from the first one on.</summary>
        public TimeSpan AcknowledgeOutage { get; init; }

        /// <summary>The same for extensions of the deadline, from the second one on. The first comes along with the delivery.</summary>
        public TimeSpan ExtensionOutage { get; init; }

        public StatusCode Refusal { get; init; } = StatusCode.Unavailable;

        /// <summary>The message whose first receipt is refused, on a subscription with exactly-once delivery.</summary>
        public string? RefusesReceiptOf { get; init; }

        public bool HasRefusedAReceipt => _hasRefusedAReceipt;

        /// <summary>The limit of a <c>DeadLetterPolicy</c>.</summary>
        public int? MaxDeliveries { get; init; }

        /// <summary>Whether message ordering is enabled on the subscription.</summary>
        public bool KeepsOrder { get; init; }

        public bool RefusesPulls
        {
            get => _refusesPulls;
            set => _refusesPulls = value;
        }

        /// <summary>How long each call had until its deadline when it was made.</summary>
        public ConcurrentQueue<TimeSpan> AcknowledgeLimits { get; } = new();

        /// <inheritdoc cref="AcknowledgeLimits"/>
        public ConcurrentQueue<TimeSpan> ExtensionLimits { get; } = new();

        /// <summary>
        /// Whether the clock may go on to <paramref name="due"/>. Not while something is to happen before that, however long the
        /// machine takes for it: the first pull; the delivery of a message; its acknowledgement; the next try after a refused settlement, which is
        /// due within a second; the client's timer for the next extension, the call that goes with it, and an extension before the
        /// deadline is over.
        /// </summary>
        public bool LetsTimePass(DateTimeOffset due)
        {
            lock (_gate)
            {
                WaitsFor =
                    !_wasCalled ? "the first pull"
                    : _openPulls > 0 && _messages.Exists(IsAvailable) ? "the delivery of a message"
                    : _messages.Exists(static message => message is { IsLetGo: false, AwaitsItsAcknowledgement: true }) ? "the acknowledgement of a message whose handler has ended"
                    : due > clock.GetUtcNow() + Second && _messages.Exists(message => message.IsRefused is not (false, false)) ? "the next try after a refusal"
                    : _leases.Exists(LacksItsTimer) ? "the client's timer for the next extension"
                    : _leases.Exists(static lease => lease is { IsHeld: true, AwaitsItsExtension: true }) ? "the extension that a timer has gone off for"
                    : _messages.Exists(message => message is { IsLetGo: false, Deliveries: > 0 } && due >= message.HeldUntil) ? "an extension before the deadline is over"
                    : null;
                return WaitsFor is null;
            }
        }

        /// <summary>What has kept <see cref="LetsTimePass"/> from saying yes the last time.</summary>
        public string? WaitsFor { get; private set; }

        private bool LacksItsTimer(Lease lease) => lease.IsHeld && !(clock.GetUtcNow() < lease.TimerSetAt + BetweenExtensions);

        /// <summary>The client has set its timer for the next extension of what a pull has brought.</summary>
        public void ExtensionTimerIsSet()
        {
            lock (_gate)
            {
                if (_leases.Find(LacksItsTimer) is { } lease)
                    (lease.TimerSetAt, lease.AwaitsItsExtension) = (clock.GetUtcNow(), lease.TimerSetAt is not null);
            }
        }

        public void Send(string id, string? body = null, (string Name, string Value)? attribute = null, string? orderingKey = null)
        {
            var message = new PubsubMessage
            {
                MessageId = id,
                Data = ByteString.CopyFromUtf8(body ?? id),
                OrderingKey = orderingKey ?? "",
                PublishTime = Timestamp.FromDateTimeOffset(clock.GetUtcNow())
            };
            if (attribute is { } one)
                message.Attributes[one.Name] = one.Value;
            lock (_gate)
                _messages.Add(new Stored(message));
        }

        /// <summary>The handler of the message with this text has ended well.</summary>
        public void IsHandled(string body)
        {
            lock (_gate)
            {
                foreach (var message in _messages.Where(message => message.Message.Data.ToStringUtf8() == body))
                    message.AwaitsItsAcknowledgement = true;
            }
        }

        public bool IsAcknowledged(string id) => Is(id, static message => message.IsAcknowledged);

        public bool IsDead(string id) => Is(id, static message => message.IsDead);

        public int CountDeliveries(string id) => Is(id, static message => message.Deliveries);

        /// <summary>Its deadline has run out, whatever the client believes.</summary>
        public void DeliverAgain(string id) => Is(id, static message => message.IsGivenBack = true);

        private T Is<T>(string id, Func<Stored, T> state)
        {
            lock (_gate)
                return state(_messages.Single(message => message.Message.MessageId == id));
        }

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options)
        {
            var refused = _refusesPulls;
            lock (_gate)
            {
                _wasCalled = true;
                if (!refused)
                    _openPulls++;
            }

            var responses = Channel.CreateUnbounded<StreamingPullResponse>();
            var disposed = new CancellationTokenSource();
            if (!refused)
                _ = DeliverAsync(responses.Writer, disposed.Token, options.CancellationToken);
            return (AsyncDuplexStreamingCall<TRequest, TResponse>)(object)new AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse>(
                new Requests(responses.Writer, refused),
                new Responses(responses.Reader, options.CancellationToken),
                Task.FromResult(new Metadata()),
                () => Status.DefaultSuccess,
                () => new Metadata(),
                disposed.Cancel);
        }

        private async Task DeliverAsync(ChannelWriter<StreamingPullResponse> responses, CancellationToken disposed, CancellationToken call)
        {
            while (!disposed.IsCancellationRequested && !call.IsCancellationRequested)
            {
                var response = new StreamingPullResponse();
                lock (_gate)
                {
                    Stored[] messages = [.. _messages.Where(IsAvailable)];
                    foreach (var message in messages)
                    {
                        message.Deliveries++;
                        (message.IsGivenBack, message.IsLetGo, message.AwaitsItsAcknowledgement, message.IsRefused) = (false, false, false, default);
                        message.HeldUntil = clock.GetUtcNow() + Deadline;
                        response.ReceivedMessages.Add(new ReceivedMessage
                        {
                            AckId = message.AckId,
                            Message = message.Message.Clone(),
                            DeliveryAttempt = MaxDeliveries is null ? 0 : message.Deliveries
                        });
                    }

                    if (messages.Length > 0)
                        _leases.Add(new Lease([.. messages.Select(message => (message, message.AckId))]));
                }

                if (response.ReceivedMessages.Count > 0)
                {
                    response.SubscriptionProperties = new StreamingPullResponse.Types.SubscriptionProperties
                    {
                        MessageOrderingEnabled = KeepsOrder,
                        ExactlyOnceDeliveryEnabled = RefusesReceiptOf is not null
                    };
                    responses.TryWrite(response);
                }

                await Task.Delay(5, CancellationToken.None);
            }

            lock (_gate)
                _openPulls--;
        }

        /// <summary>Whether it is to be delivered, for the first time or once more.</summary>
        private bool IsAvailable(Stored message)
            => message is { IsAcknowledged: false, IsDead: false }
                && (message.Deliveries == 0 || message.IsGivenBack || clock.GetUtcNow() >= message.HeldUntil);

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
        {
            if (request is ModifyAckDeadlineRequest { AckDeadlineSeconds: > 0 } receipt && RefusesReceiptOf is { } name && receipt.AckIds.Contains($"{name}#1"))
            {
                lock (_gate)
                    Of(receipt.AckIds).Single().IsLetGo = true;
                _hasRefusedAReceipt = true;
                return Answer(Task.FromException<TResponse>(new RpcException(new Status(StatusCode.FailedPrecondition, "the id is not valid any more"))));
            }

            var limit = options.Deadline is { } deadline ? deadline - DateTime.UtcNow : TimeSpan.MaxValue;
            var refused = false;
            var isRepeated = Refusal is not StatusCode.PermissionDenied;
            lock (_gate)
            {
                var now = clock.GetUtcNow();
                switch (request)
                {
                    case AcknowledgeRequest acknowledge:
                        AcknowledgeLimits.Enqueue(limit);
                        _acknowledgeOutageEnds ??= now + AcknowledgeOutage;
                        refused = now < _acknowledgeOutageEnds;
                        foreach (var message in Of(acknowledge.AckIds))
                        {
                            (message.IsLetGo, message.IsAcknowledged) = (true, !refused);
                            message.IsRefused = refused ? (isRepeated, message.IsRefused.Extend) : default;
                        }

                        break;

                    case ModifyAckDeadlineRequest { AckDeadlineSeconds: 0 } handBack:
                        foreach (var message in Of(handBack.AckIds))
                        {
                            // It is available again at once, or a dead letter.
                            (message.IsLetGo, message.IsDead) = (true, message.Deliveries >= MaxDeliveries);
                            message.IsGivenBack = !message.IsDead;
                        }

                        break;

                    case ModifyAckDeadlineRequest extension:
                        ExtensionLimits.Enqueue(limit);
                        if (++_extensions > 1)
                            _extensionOutageEnds ??= now + ExtensionOutage;
                        refused = now < _extensionOutageEnds;
                        foreach (var lease in _leases.Where(lease => extension.AckIds.Any(lease.Has)))
                            lease.AwaitsItsExtension = false;

                        foreach (var message in Of(extension.AckIds))
                        {
                            message.IsRefused = (message.IsRefused.Acknowledge, refused && isRepeated);
                            if (!refused)
                                message.HeldUntil = now + TimeSpan.FromSeconds(extension.AckDeadlineSeconds);
                        }

                        break;
                }
            }

            return Answer(refused
                ? Task.FromException<TResponse>(new RpcException(new Status(Refusal, "scripted outage")))
                : Task.FromResult((TResponse)(object)new Empty()));
        }

        private static AsyncUnaryCall<TResponse> Answer<TResponse>(Task<TResponse> answer)
            => new(answer, Task.FromResult(new Metadata()), () => Status.DefaultSuccess, () => new Metadata(), () => { });

        /// <summary>The id of an earlier delivery is good for nothing any more.</summary>
        private IEnumerable<Stored> Of(IEnumerable<string> ackIds) => [.. _messages.Where(message => ackIds.Contains(message.AckId))];

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) => throw new NotSupportedException();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) => throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) => throw new NotSupportedException();

        /// <summary>The service answers every request, keep-alives included, with an empty response.</summary>
        private sealed class Requests(ChannelWriter<StreamingPullResponse> responses, bool refused) : IClientStreamWriter<StreamingPullRequest>
        {
            public WriteOptions? WriteOptions { get; set; }

            public Task WriteAsync(StreamingPullRequest message)
            {
                if (refused)
                    return Task.FromException(new RpcException(new Status(StatusCode.Unavailable, "refused")));

                responses.TryWrite(new StreamingPullResponse());
                return Task.CompletedTask;
            }

            public Task WriteAsync(StreamingPullRequest message, CancellationToken cancellationToken) => WriteAsync(message);

            public Task CompleteAsync() => Task.CompletedTask;
        }

        private sealed class Responses(ChannelReader<StreamingPullResponse> responses, CancellationToken call) : IAsyncStreamReader<StreamingPullResponse>
        {
            public StreamingPullResponse Current { get; private set; } = new();

            public async Task<bool> MoveNext(CancellationToken cancellationToken)
            {
                try
                {
                    Current = await responses.ReadAsync(call);
                    return true;
                }
                catch (OperationCanceledException)
                {
                    throw new RpcException(new Status(StatusCode.Cancelled, "the call was cancelled"));
                }
            }
        }
    }
}
