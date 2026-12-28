using AsyncResponse.Testing;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.SQS;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;

namespace AsyncResponse.Tests;

/// <summary>
/// SQS and Google Pub/Sub against calls that hang and pulls that end: how long one renewal and one
/// settlement may take, what the report of a lost early-ACKed job holds, and what the real Pub/Sub
/// client does with a pull the server refuses.
/// </summary>
public sealed class Round69CloudTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- SQS: renewing the visibility

    [Theory]
    [InlineData(60, 20)]
    [InlineData(60, 40)] // a second attempt must fit into what is left of the visibility, not only into the interval
    [InlineData(30, 20)]
    public async Task Sqs_ARenewalOnADeadConnection_IsGivenUp_AndTriedAgainInsideTheVisibility(int visibilitySeconds, int renewalSeconds)
    {
        var clock = new VirtualTimeProvider();
        var firstRenewal = clock.GetUtcNow() + TimeSpan.FromSeconds(renewalSeconds);
        var lastChance = clock.GetUtcNow() + TimeSpan.FromSeconds(visibilitySeconds - 1);
        var handler = new ParkedHandler();
        var renewals = 0;
        var client = new FakeSqsClient();
        client.Enqueue(SqsMessage("job", changeVisibility: (_, token) =>
            Interlocked.Increment(ref renewals) == 1 ? NoAnswer(token) : ValueTask.CompletedTask));
        using var subscriber = SqsSubscriber(client, clock, _ => handler.RunAsync(), configure: options =>
        {
            options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromSeconds(visibilitySeconds);
            options.WorkerSubscriber.VisibilityRenewalInterval = TimeSpan.FromSeconds(renewalSeconds);
        });

        await subscriber.StartAsync(CancellationToken.None);
        await handler.Parked.WaitAsync(HangGuard);
        await clock.AdvanceToTimerAsync(firstRenewal, "no renewal is planned");
        await UntilAsync(() => Volatile.Read(ref renewals) == 1, "the visibility is not renewed");
        await clock.AdvanceToTimerAsync(
            clock.GetUtcNow(),
            lastChance,
            $"nothing gives the hanging renewal up before the visibility of {visibilitySeconds} s ends: the message is about to run a second time");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), lastChance, "no second attempt is planned before the visibility ends");
        await UntilAsync(() => Volatile.Read(ref renewals) == 2, "the second attempt never reached SQS");

        handler.Release();
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task Sqs_ARenewalOnADeadConnection_DoesNotCostTheRestOfTheBatchItsVisibility()
    {
        // The response subscriber takes a batch. The second response goes to the same wait as the first, so
        // it waits for it; both are renewed.
        var clock = new VirtualTimeProvider();
        var firstRenewal = clock.GetUtcNow() + TimeSpan.FromSeconds(20);
        var visibilityEnds = clock.GetUtcNow() + TimeSpan.FromSeconds(60);
        var handler = new ParkedHandler();
        var firstRenewals = 0;
        var secondRenewals = 0;
        var client = new FakeSqsClient();
        client.Enqueue(SqsMessage("first", correlationId: "one-wait", changeVisibility: (_, token) =>
            Interlocked.Increment(ref firstRenewals) == 1 ? NoAnswer(token) : ValueTask.CompletedTask));
        client.Enqueue(SqsMessage("second", correlationId: "one-wait", changeVisibility: (_, _) =>
        {
            Interlocked.Increment(ref secondRenewals);
            return ValueTask.CompletedTask;
        }));
        using var subscriber = SqsSubscriber(client, clock, body => body == "first" ? handler.RunAsync() : Task.CompletedTask, worker: false, configure: options =>
        {
            options.ResponseSubscriber.VisibilityTimeout = TimeSpan.FromSeconds(60);
            options.ResponseSubscriber.VisibilityRenewalInterval = TimeSpan.FromSeconds(20);
        });

        await subscriber.StartAsync(CancellationToken.None);
        await handler.Parked.WaitAsync(HangGuard);
        await clock.AdvanceToTimerAsync(firstRenewal, "no renewal is planned");
        await UntilAsync(() => Volatile.Read(ref firstRenewals) == 1, "the first message is not renewed");
        await UntilAsync(
            () =>
            {
                // Its heartbeat may have been planned a moment after the first one's.
                if (Volatile.Read(ref secondRenewals) > 0)
                    return true;

                clock.Advance(TimeSpan.FromSeconds(1));
                return clock.GetUtcNow() >= visibilityEnds;
            },
            "the second message is not renewed");
        Assert.True(Volatile.Read(ref secondRenewals) > 0, "the second message waits behind the first one's renewal until its visibility has ended");

        handler.Release();
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task Sqs_ARenewalGivenUpButStillRunning_CannotOverwriteTheRetryDelay()
    {
        // A client that ignores its token: the call goes on after it was given up, and lands late.
        var clock = new VirtualTimeProvider();
        var firstRenewal = clock.GetUtcNow() + TimeSpan.FromSeconds(20);
        var lastChance = clock.GetUtcNow() + TimeSpan.FromSeconds(59);
        var handler = new ParkedHandler();
        var firstAnswer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var landed = new ConcurrentQueue<TimeSpan>();
        var running = 0;
        var overlapped = false;
        var calls = 0;
        var client = new FakeSqsClient();
        client.Enqueue(SqsMessage("job", changeVisibility: async (visibility, _) =>
        {
            overlapped |= Interlocked.Increment(ref running) > 1;
            if (Interlocked.Increment(ref calls) == 1)
                await firstAnswer.Task;
            landed.Enqueue(visibility);
            Interlocked.Decrement(ref running);
        }));
        var logger = new CollectingLogger();
        using var subscriber = SqsSubscriber(
            client,
            clock,
            async _ =>
            {
                await handler.RunAsync();
                throw new InvalidOperationException("handler failed");
            },
            logger,
            configure: options =>
            {
                options.ShutdownTimeout = HangGuard; // also how long, in real time, the retry delay waits for the call to end
                options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromSeconds(60);
                options.WorkerSubscriber.VisibilityRenewalInterval = TimeSpan.FromSeconds(20);
                options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(3);
            });

        await subscriber.StartAsync(CancellationToken.None);
        await handler.Parked.WaitAsync(HangGuard);
        await clock.AdvanceToTimerAsync(firstRenewal, "no renewal is planned");
        await UntilAsync(() => Volatile.Read(ref calls) == 1, "the visibility is not renewed");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), lastChance, "the hanging renewal is never given up");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), lastChance, "no second attempt is planned");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), lastChance, "the second attempt, which waits for the first call to end, is never given up");
        await logger.WaitForAsync("Failed to renew visibility", occurrences: 2);

        handler.Release();
        await logger.WaitForAsync("SQS message handling failed");
        firstAnswer.TrySetResult();
        await UntilAsync(() => landed.Contains(TimeSpan.FromSeconds(3)), "the retry delay never reached SQS");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.False(overlapped, "two visibility changes of one message ran at the same time");
        Assert.Equal(TimeSpan.FromSeconds(3), landed.Last());
    }

    // ---------------------------------------------------------------- SQS: a settlement that hangs at the stop

    [Fact]
    public async Task Sqs_ADeleteThatHangsAtTheStop_DoesNotKeepTheQueuedJobsFromBeingReported()
    {
        // Early ACK: the queued jobs are deleted from SQS, so this report is all that is left of them.
        var clock = new VirtualTimeProvider();
        var never = new TaskCompletionSource();
        var handler = new ParkedHandler();
        var hanging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reported = new ConcurrentQueue<string>();
        var shutdownTimeout = TimeSpan.Zero;
        var client = new FakeSqsClient();
        client.Enqueue(SqsMessage("running"));
        client.Enqueue(SqsMessage("queued"));
        client.Enqueue(SqsMessage("hanging", delete: () =>
        {
            hanging.TrySetResult();
            return new ValueTask(never.Task);
        }));
        using var subscriber = SqsSubscriber(client, clock, _ => handler.RunAsync(), configure: options =>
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
        await handler.Parked.WaitAsync(HangGuard);
        await hanging.Task.WaitAsync(HangGuard);
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(stopBegan + shutdownTimeout, "the stop waits for the delete without a limit, and reports nothing");
        await stopping.WaitAsync(HangGuard);

        // The worker, free again, reports whatever a busy machine left the stop no time for.
        handler.Release();
        await UntilAsync(() => reported.Count == 2, () => $"reported: [{string.Join(", ", reported)}]");
        Assert.Equal(["hanging", "queued"], reported.Order(StringComparer.Ordinal));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)] // the retry delay of a failed message is a settlement too
    [InlineData(true, true)]
    public async Task Sqs_ASettlementThatHangsAtTheStop_StaysWithinTheStopBudgetStartupChecked(bool renewal, bool handlerFails)
    {
        // Startup counts one ShutdownTimeout. Settling the message in hand and handing the rest of its
        // batch back both hang here, and share it.
        var clock = new VirtualTimeProvider();
        var never = new TaskCompletionSource();
        var settling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ValueTask Hang()
        {
            settling.TrySetResult();
            return new ValueTask(never.Task);
        }

        var handedBack = 0;
        var client = new FakeSqsClient();
        client.Enqueue(SqsMessage("handled", correlationId: "one-wait", delete: Hang, changeVisibility: (_, _) => Hang()));
        client.Enqueue(SqsMessage("unstarted", correlationId: "one-wait", changeVisibility: (_, _) =>
        {
            Interlocked.Increment(ref handedBack);
            return new ValueTask(never.Task);
        }));
        var logger = new CollectingLogger();
        var shutdownTimeout = TimeSpan.Zero;
        using var subscriber = SqsSubscriber(
            client,
            clock,
            _ => handlerFails ? Task.FromException(new InvalidOperationException("handler failed")) : Task.CompletedTask,
            logger,
            worker: false, // the response subscriber takes both messages in one receive, and handles them in their order
            configure: options =>
            {
                shutdownTimeout = options.ShutdownTimeout;
                options.ResponseSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(3);
                if (renewal)
                {
                    options.ResponseSubscriber.VisibilityTimeout = TimeSpan.FromMinutes(10);
                    options.ResponseSubscriber.VisibilityRenewalInterval = TimeSpan.FromMinutes(5);
                }
            });

        await subscriber.StartAsync(CancellationToken.None);
        await settling.Task.WaitAsync(HangGuard);
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(
            stopBegan + shutdownTimeout,
            "the stop waits for the settlement or the hand-back without a limit",
            timers: 3); // the settlement, the hand-back beside it, and the calls that this one makes
        await UntilAsync(() => stopping.IsCompleted, "the stop goes on waiting after the one ShutdownTimeout it may spend");
        await stopping;

        Assert.Equal(1, Volatile.Read(ref handedBack));
        Assert.Contains(logger.Entries, entry =>
            entry.Exception is TimeoutException
            && entry.Message.Contains(
                handlerFails ? "Failed to change visibility of SQS message handled" : "Failed to delete SQS message handled",
                StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- SQS: the report of a lost job

    [Fact]
    public async Task Sqs_TheReportOfALostEarlyAckedJob_CarriesTheMessage()
    {
        // Two ways to lose one: its handler fails, or the stop ends before it was started.
        const string body = """{"Call":{"MethodName":"Ship"},"Order":"order-42"}""";
        var handler = new ParkedHandler();
        var reports = new ConcurrentQueue<SqsBackgroundFailureContext>();
        var dispatcher = SqsMessageDispatcher.Create(
            (delivery, _) => delivery.MessageId == "failing"
                ? Task.FromException(new InvalidOperationException("boom"))
                : handler.RunAsync(),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    reports.Enqueue(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(1)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Job("failing"), CancellationToken.None);
        await dispatcher.HandleAsync(Job("running"), CancellationToken.None);
        await handler.Parked.WaitAsync(HangGuard);
        await dispatcher.HandleAsync(Job("never-started"), CancellationToken.None);
        await dispatcher.DisposeAsync();
        handler.Release(); // the worker, free again, reports what a busy machine left the drain no time for
        await UntilAsync(() => reports.Count == 2, () => $"{reports.Count} report(s)");

        Assert.Equal(["failing", "never-started"], reports.Select(report => report.MessageId));
        Assert.All(reports, report =>
        {
            Assert.Equal(body, report.Body);
            Assert.Equal("acme", report.MessageAttributes["tenant"]);
        });

        static SqsTransportDelivery Job(string messageId)
            => SqsMessage(messageId) with
            {
                Body = body,
                MessageAttributes = new Dictionary<string, string>(StringComparer.Ordinal) { ["tenant"] = "acme" }
            };
    }

    // ---------------------------------------------------------------- Google Pub/Sub: a pull the server refuses

    [Theory]
    [InlineData(StatusCode.Cancelled, 1)]        // the SDK takes it for its own stop, and would never pull again
    [InlineData(StatusCode.PermissionDenied, 2)] // the SDK gives its client up, and the subscriber builds another
    public async Task PubSub_ARefusedPull_DoesNotLeaveTheSubscriberDeafWhileAHandlerRuns(StatusCode refusal, int expectedClients)
    {
        // The real SDK client over a scripted server. It opens a new pull whenever the server closes
        // one, at the latest every 30 minutes; here the server refuses the second one.
        var handler = new ParkedHandler();
        var nextHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new ScriptedPubSub
        {
            Pulls =
            [
                new Pull { Deliver = "parked", ThenClose = StatusCode.Unavailable },
                new Pull { Refuse = refusal },
                new Pull { Deliver = "next" }
            ]
        };
        var clients = 0;
        var logger = new CollectingLogger();
        using var subscriber = PubSubSubscriber(
            server,
            body =>
            {
                if (body == "parked")
                    return handler.RunAsync();

                nextHandled.TrySetResult();
                return Task.CompletedTask;
            },
            logger,
            onClient: () => Interlocked.Increment(ref clients));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await handler.Parked.WaitAsync(HangGuard);
            await UntilAsync(
                () => nextHandled.Task.IsCompleted,
                () => $"after the server had refused the reopened pull nothing is pulled any more: {server.Opened} pull(s), {clients} client(s), and no word about it");
            Assert.Equal(expectedClients, clients);

            // The client that lives on still holds the running handler's message: neither handed back
            // to run a second time nor left unsettled when the handler is done.
            if (refusal is StatusCode.Cancelled)
            {
                Assert.DoesNotContain("parked", server.Nacked);
                handler.Release();
                await UntilAsync(() => server.Acked.Contains("parked"), "the running handler's message is never acknowledged");
            }
        }
        finally
        {
            handler.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }
    }

    [Theory]
    [InlineData(StatusCode.Cancelled, false, true, StatusCode.Unavailable)]
    [InlineData(StatusCode.Cancelled, true, true, StatusCode.Cancelled)]   // the client's own stop: it must see it as one
    [InlineData(StatusCode.Cancelled, false, false, StatusCode.Cancelled)] // a later request decides nothing for the SDK
    [InlineData(StatusCode.PermissionDenied, false, true, StatusCode.PermissionDenied)]
    [InlineData(StatusCode.Unavailable, false, true, StatusCode.Unavailable)]
    public async Task PubSub_OnlyARefusalNobodyAskedFor_IsReportedAsUnavailable(
        StatusCode answer,
        bool clientCancelledTheCall,
        bool firstRequest,
        StatusCode expected)
    {
        using var call = new CancellationTokenSource();
        var server = new ScriptedPubSub { Pulls = [firstRequest ? new Pull { Refuse = answer } : new Pull { RefuseSecondRequest = answer }] };
        var builder = GooglePubSubSubscriberService.CreateSubscriberBuilder(
            SubscriptionName.FromProjectSubscription("project-a", "workers"),
            new GooglePubSubSubscriberOptions());
        var client = await new SubscriberServiceApiClientBuilder { CallInvoker = server, Settings = builder.ApiSettings }.BuildAsync();
        var pull = client.StreamingPull(Google.Api.Gax.Grpc.CallSettings.FromCancellationToken(call.Token));
        if (!firstRequest)
            await pull.WriteAsync(new StreamingPullRequest());
        if (clientCancelledTheCall)
            await call.CancelAsync();

        var failure = await Assert.ThrowsAsync<RpcException>(() => pull.WriteAsync(new StreamingPullRequest()));

        Assert.Equal(expected, failure.StatusCode);
    }

    [Fact]
    public async Task PubSub_ARequestItsOwnCallerCancelled_StaysCancelled()
    {
        var pull = new Method<StreamingPullRequest, StreamingPullResponse>(
            MethodType.DuplexStreaming,
            "google.pubsub.v1.Subscriber",
            "StreamingPull",
            Marshallers.Create(message => message.ToByteArray(), StreamingPullRequest.Parser.ParseFrom),
            Marshallers.Create(message => message.ToByteArray(), StreamingPullResponse.Parser.ParseFrom));
        using var call = new ScriptedPubSub().Intercept(new SubscriberCallInterceptor()).AsyncDuplexStreamingCall(pull, host: null, new CallOptions());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => call.RequestStream.WriteAsync(new StreamingPullRequest(), new CancellationToken(canceled: true)));
    }

    // ---------------------------------------------------------------- helpers

    private static BackgroundService SqsSubscriber(
        FakeSqsClient client,
        TimeProvider clock,
        Func<string, Task> handler,
        CollectingLogger? logger = null,
        bool worker = true,
        Action<SqsAsyncResponseOptions>? configure = null)
    {
        var options = new SqsAsyncResponseOptions { WorkerQueue = "workers", ResponseQueue = "responses" };
        configure?.Invoke(options);
        var ingress = Ingress(handler);
        logger ??= new CollectingLogger();
        return worker
            ? new SqsWorkerSubscriber(Options.Create(options), client, ingress, logger.For<SqsWorkerSubscriber>()) { Clock = clock, LastReceiveLimit = TimeSpan.Zero }
            : new SqsResponseIngressSubscriber(Options.Create(options), client, ingress, logger.For<SqsResponseIngressSubscriber>()) { Clock = clock, LastReceiveLimit = TimeSpan.Zero };
    }

    private static GooglePubSubWorkerSubscriber PubSubSubscriber(ScriptedPubSub server, Func<string, Task> handler, CollectingLogger logger, Action onClient)
        => new(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                ShutdownTimeout = TimeSpan.FromSeconds(1),
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5),
                WorkerSubscriber = { BackgroundDrainTimeout = TimeSpan.FromSeconds(5) }
            }),
            Ingress(handler),
            logger.For<GooglePubSubWorkerSubscriber>(),
            async (subscription, options, cancellationToken) =>
            {
                // The package's own client, except that the scripted server takes the network's place.
                var builder = GooglePubSubSubscriberService.CreateSubscriberBuilder(subscription, options);
                builder.CallInvoker = server;
                onClient();
                return new GooglePubSubSubscriberClientAdapter(await builder.BuildAsync(cancellationToken));
            });

    private static IAsyncResponseIngress Ingress(Func<string, Task> handler)
    {
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns<string>(handler);
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns<string, string?>((body, _) => handler(body));
        return ingress.Object;
    }

    private static SqsTransportDelivery SqsMessage(
        string messageId,
        Func<ValueTask>? delete = null,
        Func<TimeSpan, CancellationToken, ValueTask>? changeVisibility = null,
        string? correlationId = null)
        => new(
            FakeSqsClient.UrlFor("workers"),
            Body: messageId,
            messageId,
            $"{messageId}-receipt",
            ReceiveCount: 1,
            correlationId is null ? [] : new Dictionary<string, string>(StringComparer.Ordinal) { ["correlationId"] = correlationId },
            delete ?? (() => ValueTask.CompletedTask),
            changeVisibility ?? ((_, _) => ValueTask.CompletedTask));

    /// <summary>A request on a pooled connection that is dead without anybody knowing: only its token ends it.</summary>
    private static ValueTask NoAnswer(CancellationToken cancellationToken)
        => new(Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken));

    /// <summary>A handler that runs until the test releases it.</summary>
    private sealed class ParkedHandler
    {
        private readonly TaskCompletionSource _parked = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Parked => _parked.Task;

        public Task RunAsync()
        {
            _parked.TrySetResult();
            return _release.Task;
        }

        public void Release() => _release.TrySetResult();
    }

    /// <summary>What the scripted server does with one streaming pull.</summary>
    private sealed record Pull
    {
        /// <summary>The body (and ack id) of the one message it delivers.</summary>
        public string? Deliver { get; init; }

        /// <summary>Ends the pull with this status once the message is delivered; otherwise it stays open.</summary>
        public StatusCode? ThenClose { get; init; }

        /// <summary>Answers the pull's first request with this status.</summary>
        public StatusCode? Refuse { get; init; }

        /// <summary>Answers its second request (a keep-alive) with this status.</summary>
        public StatusCode? RefuseSecondRequest { get; init; }
    }

    /// <summary>The Pub/Sub service at the gRPC call level: everything above it is the real client library.</summary>
    private sealed class ScriptedPubSub : CallInvoker
    {
        private int _opened;

        /// <summary>The pulls in the order they are opened; every later one stays open and idle.</summary>
        public IReadOnlyList<Pull> Pulls { get; init; } = [];

        public int Opened => Volatile.Read(ref _opened);

        public ConcurrentQueue<string> Acked { get; } = new();

        public ConcurrentQueue<string> Nacked { get; } = new();

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method,
            string? host,
            CallOptions options)
        {
            var index = Interlocked.Increment(ref _opened) - 1;
            var pull = index < Pulls.Count ? Pulls[index] : new Pull();
            var call = new AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse>(
                new Requests(pull),
                new Responses(pull, options.CancellationToken),
                Task.FromResult(new Metadata()),
                () => Status.DefaultSuccess,
                () => new Metadata(),
                () => { });
            return (AsyncDuplexStreamingCall<TRequest, TResponse>)(object)call;
        }

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method,
            string? host,
            CallOptions options,
            TRequest request)
        {
            if (request is AcknowledgeRequest acknowledge)
            {
                foreach (var ackId in acknowledge.AckIds)
                    Acked.Enqueue(ackId);
            }
            else if (request is ModifyAckDeadlineRequest { AckDeadlineSeconds: 0 } nack)
            {
                foreach (var ackId in nack.AckIds)
                    Nacked.Enqueue(ackId);
            }

            return new AsyncUnaryCall<TResponse>(
                Task.FromResult((TResponse)(object)new Google.Protobuf.WellKnownTypes.Empty()),
                Task.FromResult(new Metadata()),
                () => Status.DefaultSuccess,
                () => new Metadata(),
                () => { });
        }

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
            => throw new NotSupportedException();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
            => throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options)
            => throw new NotSupportedException();

        private sealed class Requests(Pull pull) : IClientStreamWriter<StreamingPullRequest>
        {
            private int _written;

            public WriteOptions? WriteOptions { get; set; }

            public Task WriteAsync(StreamingPullRequest message)
                => (Interlocked.Increment(ref _written) == 1 ? pull.Refuse : pull.RefuseSecondRequest) is { } refusal
                    ? Task.FromException(new RpcException(new Status(refusal, "scripted")))
                    : Task.CompletedTask;

            public Task WriteAsync(StreamingPullRequest message, CancellationToken cancellationToken)
                => cancellationToken.IsCancellationRequested ? Task.FromCanceled(cancellationToken) : WriteAsync(message);

            public Task CompleteAsync() => Task.CompletedTask;
        }

        private sealed class Responses(Pull pull, CancellationToken call) : IAsyncStreamReader<StreamingPullResponse>
        {
            private int _reads;

            public StreamingPullResponse Current { get; private set; } = new();

            public async Task<bool> MoveNext(CancellationToken cancellationToken)
            {
                await Task.Yield();
                if (Interlocked.Increment(ref _reads) == 1 && pull.Deliver is { } body)
                {
                    Current = new StreamingPullResponse
                    {
                        ReceivedMessages =
                        {
                            new ReceivedMessage
                            {
                                AckId = body,
                                Message = new PubsubMessage { MessageId = body, Data = ByteString.CopyFromUtf8(body) }
                            }
                        }
                    };
                    return true;
                }

                if (pull.ThenClose is { } status)
                    throw new RpcException(new Status(status, "the server closed the pull"));

                await Task.Delay(Timeout.InfiniteTimeSpan, call).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                throw new RpcException(new Status(StatusCode.Cancelled, "the call was cancelled"));
            }
        }
    }
}
