using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Threading.Channels;
using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.Redis;
using AsyncResponse.Transports.SQS;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using StackExchange.Redis;
using Xunit;
using Encoding = System.Text.Encoding;

namespace AsyncResponse.Tests;

/// <summary>
/// The delivery that brings a response, for as long as the response is worked on: a recovery callback that waits for another
/// response lets the queue go on that has it, and a response that is too large to be read is reported to its waiter.
/// </summary>
public sealed class Round71RecoveryDeliveryTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>How long the callbacks wait for their next answer: none of them may come to its end.</summary>
    private static readonly TimeSpan LongWait = TimeSpan.FromHours(1);

    public sealed class Done : IAsyncResponsePayload
    {
        public int N { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public interface IOrders
    {
        Task GoOnAsync(string correlationId);

        Task FailAsync(Exception exception, string correlationId);
    }

    public interface IOtherOrders
    {
        Task GoOnAsync(string correlationId);
    }

    private sealed class Orders : IOrders, IOtherOrders
    {
        public ConcurrentQueue<string> Begun { get; } = new();

        public ConcurrentQueue<string> Ended { get; } = new();

        public ConcurrentQueue<Exception> Failures { get; } = new();

        public Func<string, Task> OnGoOn { get; set; } = static _ => Task.CompletedTask;

        public async Task GoOnAsync(string correlationId)
        {
            Begun.Enqueue(correlationId);
            await OnGoOn(correlationId);
            Ended.Enqueue(correlationId);
        }

        public Task FailAsync(Exception exception, string correlationId)
        {
            Failures.Enqueue(exception);
            return Task.CompletedTask;
        }
    }

    /// <summary>Always finds something on the publisher's flow, so that a callback registered without a context runs apart from it.</summary>
    private sealed class ShowsThrough : IAsyncResponseContextPropagator
    {
        public void Capture(IDictionary<string, string> carrier) => carrier["tenant"] = "publisher";

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier) => Mock.Of<IDisposable>();
    }

    private static ServiceProvider Build(Orders orders, bool apart = false, CollectingLogger? log = null, int? maxInboundChars = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        if (log is not null)
            services.AddSingleton(log.For<InMemoryAsyncResponseChannel>());
        services.AddSingleton<IOrders>(orders);
        services.AddSingleton<IOtherOrders>(orders);
        var builder = services.AddAsyncResponse(options => options.MaxInboundMessageChars = maxInboundChars).WithInMemoryChannel();
        if (apart)
            builder.WithContextPropagator<ShowsThrough>();
        return services.BuildServiceProvider();
    }

    private static readonly ReflectionCallDto GoOn = CallbackExpressionConverter.ToReflectionCall<IOrders>(orders => orders.GoOnAsync(Placeholder.CorrelationId()));

    /// <summary>What waits whose process has died leave behind.</summary>
    private static async Task RegisterAsync(IServiceProvider provider, ReflectionCallDto resume, params string[] ids)
    {
        foreach (var id in ids)
        {
            await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
                id,
                new RecoveryState
                {
                    RegistrationId = Guid.NewGuid(),
                    CorrelationId = id,
                    PayloadTypeFullName = typeof(Done).FullName,
                    RegisteredAtUtc = DateTime.UtcNow,
                    ResumeCallback = resume,
                    FailureCallback = CallbackExpressionConverter.ToReflectionCall<IOrders>(orders => orders.FailAsync(Placeholder.Exception(), Placeholder.CorrelationId()))
                },
                TimeSpan.FromHours(2));
        }
    }

    private static async Task UntilAsync(Func<bool> condition, Func<string> otherwise)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < giveUp, otherwise());
            await Task.Delay(5);
        }
    }

    private static Task UntilSomebodyWaitsAsync(IServiceProvider provider, string id)
    {
        var waits = provider.GetRequiredService<IActiveSubscriberProbe>();
        return UntilAsync(() => waits.CountActiveSubscribersAsync(id).AsTask().Result > 0, () => $"nobody waits for '{id}'");
    }

    public enum Broker
    {
        /// <summary>The places alone, used as every subscriber uses them.</summary>
        None,
        RabbitMq,
        Sqs,
        ServiceBus,
        Nats
    }

    /// <summary>The queue that the remote system answers to, and the one response subscriber of this process that reads it.</summary>
    private sealed class Responses : IAsyncDisposable
    {
        private readonly Channel<(string Id, string Body)> _queue = Channel.CreateUnbounded<(string Id, string Body)>();
        private readonly Round70RabbitMqTests.WorkQueueBroker _rabbitMq = new();
        private readonly FakeNatsJetStreamTransport _nats = new();
        private Broker _broker;
        private Task _reading = Task.CompletedTask;
        private Round70RabbitMqTests.SubscriberHost? _rabbitMqSubscriber;
        private IHostedService? _subscriber;
        private int _sent;
        private int _settled;

        /// <summary>The responses that have been handled to their end.</summary>
        public int Settled => Volatile.Read(ref _settled);

        /// <summary>The subscriber's places; only without a broker.</summary>
        public DeliverySlots Places { get; private set; } = null!;

        /// <summary>What lies between the return of a message and the broker's answer to it, on SQS and Service Bus.</summary>
        public Func<string, Task> OnBack { get; set; } = static _ => Task.CompletedTask;

        /// <summary>The queue of SQS and Service Bus.</summary>
        public Round70CloudDeliveryTests.CloudBroker Cloud { get; private init; } = null!;

        public static async Task<Responses> ReadAsync(
            IServiceProvider provider,
            int places,
            Broker broker = Broker.None,
            TimeProvider? clock = null,
            Action<SqsSubscriberOptions>? sqs = null)
        {
            Responses responses = null!;
            responses = new Responses
            {
                _broker = broker,
                Cloud = new Round70CloudDeliveryTests.CloudBroker
                {
                    OnDone = _ =>
                    {
                        Interlocked.Increment(ref responses._settled);
                        return Task.CompletedTask;
                    },
                    OnBack = body => responses.OnBack(body)
                }
            };
            var ingress = provider.GetRequiredService<IAsyncResponseIngress>();
            switch (broker)
            {
                case Broker.RabbitMq:
                    responses._rabbitMqSubscriber = await Round70RabbitMqTests.SubscriberHost.StartAsync(
                        responses._rabbitMq,
                        RabbitMqSubscriberRole.ResponseIngress,
                        new RabbitMqAsyncResponseOptions
                        {
                            ResponseSubscriber = { MaxConcurrency = places },
                            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
                        },
                        async body =>
                        {
                            await ingress.HandleResponseMessageAsync(body, IdIn(body));
                            Interlocked.Increment(ref responses._settled);
                        });
                    break;
                case Broker.Sqs:
                    var sqsOptions = new SqsAsyncResponseOptions
                    {
                        WorkerQueue = "workers",
                        ResponseQueue = "responses",
                        ReceiveWaitTime = TimeSpan.FromMilliseconds(10),
                        ResponseSubscriber = { MaxConcurrency = places, RedeliveryDelay = TimeSpan.Zero }
                    };
                    sqs?.Invoke(sqsOptions.ResponseSubscriber);
                    responses._subscriber = new SqsResponseIngressSubscriber(Options.Create(sqsOptions), responses.Cloud, ingress, NullLogger<SqsResponseIngressSubscriber>.Instance)
                    {
                        Clock = clock ?? TimeProvider.System
                    };
                    break;
                case Broker.ServiceBus:
                    responses._subscriber = new AzureServiceBusResponseIngressSubscriber(
                        Options.Create(new AzureServiceBusAsyncResponseOptions
                        {
                            WorkerQueue = "workers",
                            ResponseQueue = "responses",
                            ResponseSubscriber = { MaxConcurrency = places, RedeliveryDelay = TimeSpan.Zero }
                        }),
                        responses.Cloud,
                        ingress,
                        NullLogger<AzureServiceBusResponseIngressSubscriber>.Instance);
                    break;
                case Broker.Nats:
                    responses._subscriber = new NatsResponseIngressSubscriber(
                        Options.Create(new NatsAsyncResponseTransportOptions { ResponseSubscriber = { MaxConcurrency = places } }),
                        responses._nats,
                        ingress,
                        NullLogger<NatsResponseIngressSubscriber>.Instance);
                    break;
                default:
                    responses.Places = new DeliverySlots(places, waitingLimit: 256);
                    responses._reading = responses.ReadAsync(ingress);
                    break;
            }

            if (responses._subscriber is { } subscriber)
                await subscriber.StartAsync(CancellationToken.None);
            return responses;
        }

        private async Task ReadAsync(IAsyncResponseIngress ingress)
        {
            await foreach (var (id, body) in _queue.Reader.ReadAllAsync())
            {
                await Places.RunAsync(
                    async () =>
                    {
                        await DeliverySlot.TakeTurnAsync();
                        await ingress.HandleResponseMessageAsync(body, id);
                        Interlocked.Increment(ref _settled);
                    },
                    key: id);
            }

            await Places.WhenAllEndedAsync();
        }

        private static string IdIn(string body) => System.Text.Json.JsonDocument.Parse(body).RootElement.GetProperty("Id").GetString()!;

        /// <summary>Another message, with the answer <paramref name="n"/>. Returns its body, which no other message has.</summary>
        public string Send(string id, int n = 1)
        {
            var body = $$"""{"N":{{n}},"Id":"{{id}}","Message":{{Interlocked.Increment(ref _sent)}}}""";
            ValueTask Settle()
            {
                Interlocked.Increment(ref _settled);
                return ValueTask.CompletedTask;
            }

            switch (_broker)
            {
                case Broker.RabbitMq:
                    _rabbitMq.Send(name: body, correlationId: id);
                    break;
                case Broker.Sqs or Broker.ServiceBus:
                    Cloud.SendResponse(body, id);
                    break;
                case Broker.Nats:
                    _nats.EnqueueDelivery(new NatsJobDelivery(
                        "responses", body, new Dictionary<string, string> { ["AR-Correlation-Id"] = id }, 1, Settle, _ => ValueTask.CompletedTask, () => ValueTask.CompletedTask));
                    break;
                default:
                    _queue.Writer.TryWrite((id, body));
                    break;
            }

            return body;
        }

        /// <summary>The broker takes a message for lost and delivers it once more. Completes when the subscriber has it.</summary>
        public async Task DeliverAgainAsync(string id, string body)
        {
            if (_broker is Broker.RabbitMq)
            {
                _rabbitMq.DropConnections();
                await UntilAsync(() => _rabbitMq.Consumers == 2 && (_rabbitMq.Unsettled == 1 || Settled > 0), () => "the message has not been received again");
                return;
            }

            // Both tell a message by its id, which is the body here.
            var taken = Cloud.Count($"take {body}");
            Cloud.SendResponse(body, id);
            await UntilAsync(() => Cloud.Count($"take {body}") > taken, () => "the message has not been received again");
        }

        /// <summary>Lets whatever still waits go when the test has failed, so that the failure is what is reported.</summary>
        public async ValueTask DisposeAsync()
        {
            _queue.Writer.TryComplete();
            using var stop = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            if (_subscriber is not null)
                await _subscriber.StopAsync(stop.Token);
            await Task.WhenAll(_reading, _rabbitMqSubscriber?.StopAsync() ?? Task.CompletedTask).WaitAsync(stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    // ----- a callback that goes on with another wait -----

    /// <summary>
    /// A redeploy has lost more waits than the subscriber has places. Each callback goes on with its order: it sends the next request and
    /// waits for the answer, which lies in the queue behind the others.
    /// </summary>
    [Theory]
    [InlineData(Broker.None, false)]
    [InlineData(Broker.None, true)]
    [InlineData(Broker.RabbitMq, false)]
    [InlineData(Broker.Sqs, false)]
    [InlineData(Broker.Nats, false)]
    public async Task CallbacksThatWaitForTheirNextAnswer_DoNotHoldUpTheQueueThatHasIt(Broker broker, bool apart)
    {
        var orders = new Orders();
        await using var provider = Build(orders, apart);
        await using var responses = await Responses.ReadAsync(provider, places: 2, broker);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        orders.OnGoOn = _ => builder.For<Done>().WithTimeout(LongWait).WaitAsync(context =>
        {
            responses.Send(context.CorrelationId);
            return Task.CompletedTask;
        });
        var lost = Enumerable.Range(0, 5).Select(static i => $"order-{i}").ToArray();
        await RegisterAsync(provider, GoOn, lost);

        foreach (var id in lost)
            responses.Send(id);

        await UntilAsync(() => responses.Settled == 2 * lost.Length, () => $"{orders.Begun.Count} callbacks have begun and {orders.Ended.Count} have ended: the others wait for answers that nobody takes from the queue");
        Assert.Equal(lost, orders.Begun.Order());
        Assert.Equal(lost, orders.Ended.Order());
    }

    /// <summary>
    /// "Resume should re-attach", says the guide. The answer is the next response to the very id that the callback was called for, also
    /// when it is a callback inside that one which waits.
    /// </summary>
    [Theory]
    [InlineData(Broker.None, false)]
    [InlineData(Broker.None, true)]
    [InlineData(Broker.RabbitMq, false)]
    [InlineData(Broker.Nats, false)]
    public async Task ACallbackThatWaitsForItsOwnId_GetsTheNextResponseToIt(Broker broker, bool inside)
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1, broker);
        orders.OnGoOn = id => inside && id == "order"
            ? provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Done(), "inside")
            : provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("order").WithTimeout(LongWait).WaitAsync();
        await RegisterAsync(provider, GoOn, inside ? ["order", "inside"] : ["order"]);

        responses.Send("order");
        await UntilSomebodyWaitsAsync(provider, "order");
        responses.Send("order");

        await UntilAsync(() => responses.Settled == 2, () => "the answer waits for the callback that waits for it");
        Assert.Equal(inside ? ["order", "inside"] : ["order"], orders.Begun);
    }

    /// <summary>
    /// The same response may come twice, or again because its broker takes the first delivery for lost. While the callback waits for
    /// something else, its registration is still there, and called for the second one it would send its next request once more.
    /// </summary>
    [Theory]
    [InlineData(Broker.None)]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Nats)]
    public async Task ASecondResponseToTheId_WaitsForTheCallbackOfTheFirst(Broker broker)
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1, broker);
        orders.OnGoOn = id => id == "order"
            ? provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("next").WithTimeout(LongWait).WaitAsync()
            : Task.CompletedTask;
        await RegisterAsync(provider, GoOn, "order", "behind it");

        responses.Send("order");
        await UntilSomebodyWaitsAsync(provider, "next");
        responses.Send("order");
        responses.Send("behind it");
        await UntilAsync(() => orders.Ended.Contains("behind it"), () => "the queue does not move while the callback waits");
        Assert.Equal(["order", "behind it"], orders.Begun);

        responses.Send("next");
        await UntilAsync(() => responses.Settled == 4, () => $"only {responses.Settled} of 4 responses have been handled");
        Assert.Equal(["order", "behind it"], orders.Begun);
        Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync("order"));
    }

    /// <summary>
    /// The hold on the message is lost, over an outage, say, while the callback waits for the next answer to the same id. The broker delivers
    /// the response once more, and that is not the next one.
    /// </summary>
    [Theory]
    [InlineData(Broker.Sqs)]
    [InlineData(Broker.ServiceBus)]
    [InlineData(Broker.RabbitMq)]
    public async Task TheSameResponseAgain_IsNotTheAnswerThatItsCallbackWaitsFor(Broker broker)
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1, broker);
        var got = 0;
        orders.OnGoOn = async _ => got = (await provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("order").WithTimeout(LongWait).WaitAsync()).N;
        await RegisterAsync(provider, GoOn, "order");
        var first = responses.Send("order", n: 1);
        await UntilSomebodyWaitsAsync(provider, "order");

        await responses.DeliverAgainAsync("order", first);
        responses.Send("order", n: 2);

        await UntilAsync(() => !orders.Ended.IsEmpty, () => "the callback has not got the next answer");
        Assert.Equal(2, got);
        Assert.Equal(["order"], orders.Begun);
    }

    /// <summary>
    /// Left alone is only what is still worked on. A response that has gone back is a new delivery when it comes again, and that can be
    /// before the broker has answered to its return.
    /// </summary>
    [Theory]
    [InlineData(Broker.Sqs)]
    [InlineData(Broker.ServiceBus)]
    public async Task AResponseWhoseCallbackHasFailed_IsHandledWhenItComesAgain(Broker broker)
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 2, broker);
        responses.OnBack = body => UntilAsync(() => responses.Cloud.Count($"take {body}") == 2, () => "the message has not been received again");
        orders.OnGoOn = _ => orders.Begun.Count <= 4 // the tries of one delivery
            ? throw new InvalidOperationException("the order's database is away")
            : Task.CompletedTask;
        await RegisterAsync(provider, GoOn, "order");

        responses.Send("order");

        await UntilAsync(() => !orders.Ended.IsEmpty, () => $"the callback has not been called again after {orders.Begun.Count} calls");
        Assert.Equal(5, orders.Begun.Count);
        Assert.Equal(1, responses.Cloud.Count("back"));
    }

    /// <summary>Parked behind the callback, each of them would stay there, and in the end they would take the places as well.</summary>
    [Theory]
    [InlineData(Broker.Sqs)]
    [InlineData(Broker.ServiceBus)]
    public async Task TheSameResponseAgainAndAgain_DoesNotFillTheSubscriber(Broker broker)
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1, broker);
        orders.OnGoOn = _ => provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("next").WithTimeout(LongWait).WaitAsync();
        await RegisterAsync(provider, GoOn, "order");
        var first = responses.Send("order");
        await UntilSomebodyWaitsAsync(provider, "next");

        for (var again = 0; again < 6; again++)
            await responses.DeliverAgainAsync("order", first);
        responses.Send("next");

        await UntilAsync(() => !orders.Ended.IsEmpty, () => "the subscriber takes nothing more: the answer stays in the queue");
        Assert.Equal(["order"], orders.Begun);
    }

    /// <summary>
    /// SQS delivers a message again when its visibility is over, 30 seconds after the receive by default, to this replica or another.
    /// That is no time for a callback that waits for another answer, so the message is held whatever the options say.
    /// </summary>
    [Theory]
    [InlineData(null, null, 15, 60)]
    [InlineData(20, null, 5, 20)]
    [InlineData(40, 30, 30, 40)]
    public async Task OnSqs_TheVisibilityOfAResponseIsRenewed_ForAsLongAsItsCallbackWaits(int? visibility, int? interval, int renewedAfter, int renewedFor)
    {
        var clock = new VirtualTimeProvider();
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1, Broker.Sqs, clock, options =>
        {
            options.VisibilityTimeout = visibility is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
            options.VisibilityRenewalInterval = interval is { } every ? TimeSpan.FromSeconds(every) : null;
        });
        orders.OnGoOn = _ => provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("next").WithTimeout(LongWait).WaitAsync();
        await RegisterAsync(provider, GoOn, "order");
        var firstRenewal = clock.GetUtcNow() + TimeSpan.FromSeconds(renewedAfter);
        var body = responses.Send("order");
        await UntilSomebodyWaitsAsync(provider, "next");

        await UntilAsync(() => clock.NextTimerDueAt is not null, () => "nothing is planned that would hold the message");
        Assert.Equal(firstRenewal, clock.NextTimerDueAt);
        for (var renewals = 1; renewals <= 3; renewals++)
        {
            await UntilAsync(
                () =>
                {
                    clock.Advance(TimeSpan.FromSeconds(1));
                    return responses.Cloud.Count($"hold {body}") >= renewals;
                },
                () => $"only {responses.Cloud.Count("hold")} renewals");
        }

        Assert.All(responses.Cloud.Visibilities, held => Assert.Equal(TimeSpan.FromSeconds(renewedFor), held));

        responses.Send("next");
        await UntilAsync(() => responses.Settled == 2, () => "the callback has not come to its end");
        Assert.Equal(0, responses.Cloud.Count("back"));
    }

    /// <summary>The same for the places alone: whatever a delivery waits for, the next one of its key is not to overtake it.</summary>
    [Fact]
    public async Task ADeliveryThatOnlyWaits_KeepsTheNextOneOfItsKeyBehindIt()
    {
        var places = new DeliverySlots(places: 1, waitingLimit: 8);
        var goOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var steps = new ConcurrentQueue<string>();
        await places.RunAsync(
            async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                var slot = DeliverySlot.Current!;
                slot.Leave();
                await goOn.Task;
                await slot.ReturnAsync(CancellationToken.None);
                steps.Enqueue("the first of the key");
            },
            "key").WaitAsync(HangGuard);
        await places.RunAsync(
            async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                steps.Enqueue("the second of the key");
            },
            "key").WaitAsync(HangGuard);
        await places.RunAsync(
            async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                steps.Enqueue("another key");
                goOn.SetResult();
            },
            "another").WaitAsync(HangGuard);

        await places.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["another key", "the first of the key", "the second of the key"], steps);
    }

    /// <summary><c>MaxConcurrency = 1</c> is for callbacks that must not run beside each other. Only their waits overlap.</summary>
    [Fact]
    public async Task ACallbackWhoseAnswerIsThere_GoesOnOnlyInAPlaceOfItsOwn()
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1);
        var slot = new TaskCompletionSource<DeliverySlot>(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var steps = new ConcurrentQueue<string>();
        orders.OnGoOn = async id =>
        {
            if (id == "waits")
            {
                slot.SetResult(DeliverySlot.Current!);
                await provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("next").WithTimeout(LongWait).WaitAsync();
                steps.Enqueue("goes on");
            }
            else
            {
                steps.Enqueue("works");
                await finish.Task;
                steps.Enqueue("is done");
            }
        };
        await RegisterAsync(provider, GoOn, "waits", "works");

        responses.Send("waits");
        await UntilSomebodyWaitsAsync(provider, "next");
        responses.Send("works");
        await UntilAsync(() => steps.Contains("works"), () => "nothing else is handled while the callback waits");
        await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Done(), "next"); // from another process
        var waits = await slot.Task.WaitAsync(HangGuard);
        await UntilAsync(() => waits.State is DeliverySlotState.Returning, () => $"the callback does not ask for a place again, it is {waits.State}");
        Assert.Equal(["works"], steps);

        finish.SetResult();
        await UntilAsync(() => responses.Settled == 2, () => $"only {responses.Settled} of 2 responses have been handled");
        Assert.Equal(["works", "is done", "goes on"], steps);
        Assert.Equal((1, 0), (responses.Places.Room, responses.Places.Waiting));
    }

    /// <summary>Both answers come through the one place there is. With the callback back in it after the first, the second would never get through.</summary>
    [Fact]
    public async Task ACallbackMayWaitForSeveralAnswersAtOnce()
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1);
        var answers = new ConcurrentQueue<string>();
        async Task WaitForAsync(string id)
        {
            await provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>(id).WithTimeout(LongWait).WaitAsync();
            answers.Enqueue(id);
        }

        orders.OnGoOn = _ => Task.WhenAll(WaitForAsync("first"), WaitForAsync("second"));
        await RegisterAsync(provider, GoOn, "order");

        responses.Send("order");
        await UntilSomebodyWaitsAsync(provider, "first");
        await UntilSomebodyWaitsAsync(provider, "second");
        responses.Send("first");
        await UntilAsync(() => answers.Contains("first"), () => "the callback does not go on with the first answer");
        responses.Send("second");

        await UntilAsync(() => responses.Settled == 3, () => $"only {responses.Settled} of 3 responses have been handled: the callback holds the place while it still waits");
        Assert.Equal(["first", "second"], answers);
        Assert.Equal(["order"], orders.Ended);
        Assert.Equal((1, 0), (responses.Places.Room, responses.Places.Waiting));
    }

    /// <summary>A wait that the callback has begun and not awaited is not the delivery's any more once the callback has returned.</summary>
    [Fact]
    public async Task AWaitThatACallbackLeavesBehind_DoesNotTouchTheNextDelivery()
    {
        var orders = new Orders();
        await using var provider = Build(orders);
        await using var responses = await Responses.ReadAsync(provider, places: 1);
        Task<Done>? leftBehind = null;
        var states = new ConcurrentQueue<DeliverySlotState>();
        orders.OnGoOn = id =>
        {
            states.Enqueue(DeliverySlot.Current!.State);
            if (id == "order")
                leftBehind = provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>("later").WithTimeout(LongWait).WaitAsync();
            return Task.CompletedTask;
        };
        await RegisterAsync(provider, GoOn, "order", "order", "another"); // two waits have shared the first id

        responses.Send("order");
        responses.Send("another");
        await UntilAsync(() => responses.Settled == 2, () => $"only {responses.Settled} of 2 responses have been handled");
        Assert.Equal(["order", "order", "another"], orders.Ended);
        Assert.Equal(Enumerable.Repeat(DeliverySlotState.Running, 3), states);

        await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Done { N = 7 }, "later");
        Assert.Equal(7, (await leftBehind!.WaitAsync(HangGuard)).N);
        Assert.Equal((1, 0), (responses.Places.Room, responses.Places.Waiting));
    }

    private const string CostsSomething = "waits for another response";

    /// <summary>
    /// Nobody counts places on Kafka, on Pub/Sub and in a webhook, so whoever brought the response waits as long as the callback does. Said once
    /// for each callback, since every lost response would say the same.
    /// </summary>
    [Fact]
    public async Task WhereThereIsNoPlaceToGiveAway_TheLogSaysOnceWhatTheWaitCosts()
    {
        var orders = new Orders();
        var log = new CollectingLogger();
        await using var provider = Build(orders, log: log);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        orders.OnGoOn = id => provider.GetRequiredService<IAsyncResponseBuilder>().For<Done>($"{id}-next").WithTimeout(LongWait).WaitAsync();
        await RegisterAsync(provider, GoOn, "a", "b");
        await RegisterAsync(provider, CallbackExpressionConverter.ToReflectionCall<IOtherOrders>(other => other.GoOnAsync(Placeholder.CorrelationId())), "c");
        string[] Lines() => [.. log.Messages.Where(static message => message.Contains(CostsSomething, StringComparison.Ordinal))];

        foreach (var (id, lines) in new[] { ("a", 1), ("b", 1), ("c", 2) })
        {
            var publish = publisher.SetResponse(new Done(), id);
            await UntilSomebodyWaitsAsync(provider, $"{id}-next");
            await UntilAsync(() => Lines().Length == lines, () => $"{Lines().Length} of {lines} lines say what the wait of '{id}' costs");
            await publisher.SetResponse(new Done(), $"{id}-next");
            await publish.WaitAsync(HangGuard);
        }

        Assert.Equal(["a", "b", "c"], orders.Ended);
        Assert.Equal(2, Lines().Length);
        Assert.Contains(nameof(IOrders), Lines()[0], StringComparison.Ordinal);
        Assert.Contains(nameof(IOtherOrders), Lines()[1], StringComparison.Ordinal);
    }

    public interface IRelay
    {
        Task PassOnAsync(string correlationId);

        Task WorkAsync();

        Task LookAroundAsync();
    }

    private sealed class Relay(IAsyncResponsePublisher publisher, ConcurrentQueue<string> steps) : IRelay
    {
        public async Task PassOnAsync(string correlationId)
        {
            await publisher.SetResponse(new Done(), correlationId);
            steps.Enqueue("the first job is done");
        }

        public Task WorkAsync()
        {
            steps.Enqueue("the second job runs");
            return Task.CompletedTask;
        }

        public Task LookAroundAsync()
        {
            steps.Enqueue(RecoveryCallbackScope.Current is null ? "a job of its own" : "a part of the callback");
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// A job that publishes a lost response has the callback run inside itself. A plain job that waits keeps its place, whatever waits in it:
    /// nothing but the wake-up of a flow may be taken for one that only waits.
    /// </summary>
    [Fact]
    public async Task ACallbackInsideAWorkerJob_KeepsTheJobsPlace_AndTheLogSaysSo()
    {
        var orders = new Orders();
        var log = new CollectingLogger();
        var steps = new ConcurrentQueue<string>();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options => options.ConfigureServices = services => services
            .AddSingleton(log.For<InMemoryAsyncResponseChannel>())
            .AddSingleton<IOrders>(orders)
            .AddSingleton(steps)
            .AddSingleton<IRelay, Relay>());
        orders.OnGoOn = _ => harness.Builder.For<Done>("next").WithTimeout(LongWait).WaitAsync();
        await RegisterAsync(harness.Services, GoOn, "order");
        var places = harness.Services.GetRequiredService<InMemoryWorkerTransport>().Slots;

        await harness.Builder.EnqueueWorkerAsync<IRelay>(relay => relay.PassOnAsync("order"));
        await UntilSomebodyWaitsAsync(harness.Services, "next");
        await harness.Builder.EnqueueWorkerAsync<IRelay>(relay => relay.WorkAsync());
        await UntilAsync(() => log.Messages.Any(message => message.Contains(CostsSomething, StringComparison.Ordinal)), () => "nothing says that the job waits");
        Assert.Equal((0, 0), (places.Room, places.Waiting));
        Assert.Empty(steps);

        await harness.PublishAsync(new Done(), "next");
        await harness.WaitForWorkerIdleAsync();
        Assert.Equal(["the first job is done", "the second job runs"], steps);
    }

    /// <summary>
    /// The in-memory transport runs a job under the flow of whoever has enqueued it. What the job waits for or publishes is its own
    /// affair all the same, also while the callback still runs.
    /// </summary>
    [Fact]
    public async Task AJobThatACallbackEnqueues_IsNoPartOfTheCallback()
    {
        var orders = new Orders();
        var steps = new ConcurrentQueue<string>();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options => options.ConfigureServices = services => services
            .AddSingleton<IOrders>(orders)
            .AddSingleton(steps)
            .AddSingleton<IRelay, Relay>());
        orders.OnGoOn = async _ =>
        {
            await harness.Builder.EnqueueWorkerAsync<IRelay>(relay => relay.LookAroundAsync());
            await UntilAsync(() => !steps.IsEmpty, () => "the job does not run beside the callback");
            Assert.NotNull(RecoveryCallbackScope.Current);
        };
        await RegisterAsync(harness.Services, GoOn, "order");

        await harness.PublishAsync(new Done(), "order").WaitAsync(HangGuard);

        Assert.Equal(["order"], orders.Ended);
        Assert.Equal(["a job of its own"], steps);
        Assert.Null(RecoveryCallbackScope.Current);
    }

    // ----- a response that is too large to be read -----

    private const int Budget = 64;

    private static readonly string TooLarge = $$"""{"N":1,"text":"{{new string('x', Budget)}}"}""";

    /// <summary>One that is no JSON is reported at once. This one is as final, and its waiter would wait for a week by default.</summary>
    [Fact]
    public async Task AResponseOverTheBudget_IsReportedToItsWaiter()
    {
        await using var provider = Build(new Orders(), maxInboundChars: Budget);
        var ingress = provider.GetRequiredService<IAsyncResponseIngress>();

        var failure = await Assert.ThrowsAnyAsync<Exception>(() => provider.GetRequiredService<IAsyncResponseBuilder>()
            .For<Done>()
            .WithTimeout(LongWait)
            .WaitAsync(context => ingress.HandleResponseMessageAsync(TooLarge, context.CorrelationId))
            .WaitAsync(HangGuard));

        Assert.Contains(nameof(AsyncResponseOptions.MaxInboundMessageChars), failure.Message, StringComparison.Ordinal);
        Assert.Contains(TooLarge.Length.ToString(CultureInfo.InvariantCulture), failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AResponseOverTheBudget_IsReportedToTheFailureCallbackOfALostWait()
    {
        var orders = new Orders();
        await using var provider = Build(orders, maxInboundChars: Budget);
        await RegisterAsync(provider, GoOn, "order");

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(TooLarge, "order").WaitAsync(HangGuard);

        Assert.Contains(nameof(AsyncResponseOptions.MaxInboundMessageChars), Assert.Single(orders.Failures).Message, StringComparison.Ordinal);
        Assert.Empty(orders.Begun);
        Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync("order"));
    }

    public sealed class ReportFlow : IDurableFlow<string>
    {
        public static readonly ConcurrentQueue<(string Input, string Id)> Requests = new();

        public static readonly ConcurrentQueue<(string Input, string Message)> Failures = new();

        /// <summary>What the call that sends the request does, by the input of the flow.</summary>
        public static readonly ConcurrentDictionary<string, Func<string, Task>> Trigger = new();

        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            try
            {
                await flow.AwaitStepAsync<Done>(
                    "report",
                    id =>
                    {
                        Requests.Enqueue((input, id));
                        return Trigger[input](id);
                    },
                    timeout: TimeSpan.FromDays(7));
            }
            catch (Exception ex) when (ex is not DurableFlowInterruptedException)
            {
                Failures.Enqueue((input, ex.Message));
                throw;
            }
        }
    }

    /// <summary>
    /// The remote system has done the work, and would answer the next request the same way. So the run ends, as it does over an answer that
    /// its ledger can never store, and as it does when nobody waits at the moment. Its operator reads why.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the answer comes within the call, and only the reply to that is lost
    public async Task ADurableRun_EndsOverAnAnswerThatIsTooLarge_AndDoesNotSendItsRequestAgain(bool triggerFails)
    {
        var input = $"round71-report-{triggerFails}";
        var answer = $$"""{"text":"{{new string('x', Budget * 1024)}}"}""";
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureServices = services => services.Configure<AsyncResponseOptions>(engine => engine.MaxInboundMessageChars = Budget * 1024);
            options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<ReportFlow, string>();
        });
        var ingress = harness.Engine.Services.GetRequiredService<IAsyncResponseIngress>();
        ReportFlow.Trigger[input] = async id =>
        {
            if (!triggerFails)
                return;
            await ingress.HandleResponseMessageAsync(answer, id);
            throw new HttpRequestException("the reply to the call is lost");
        };
        var registrations = harness.Engine.Services.GetRequiredService<IRecoveryStateStore>();
        var run = await harness.StartFlowAsync<ReportFlow, string>(input, input);
        if (!triggerFails)
        {
            // Beside that of the wait there is one of an execution whose process has died, and nobody could remove it.
            var awaited = await run.WaitForAwaitingStepAsync("report");
            var registration = Assert.Single(await registrations.GetAllAsync(awaited));
            await registrations.SaveAsync(
                awaited,
                new RecoveryState
                {
                    RegistrationId = Guid.NewGuid(),
                    CorrelationId = awaited,
                    PayloadTypeFullName = registration.PayloadTypeFullName,
                    RegisteredAtUtc = registration.RegisteredAtUtc,
                    ResumeCallback = registration.ResumeCallback,
                    FailureCallback = registration.FailureCallback
                },
                TimeSpan.FromHours(2));
            await ingress.HandleResponseMessageAsync(answer, awaited).WaitAsync(HangGuard);
        }

        Assert.Equal(FlowRunStatus.Failed, await run.WaitForFinishedAsync());
        Assert.Contains(nameof(AsyncResponseOptions.MaxInboundMessageChars), Assert.Single(ReportFlow.Failures, failure => failure.Input == input).Message, StringComparison.Ordinal);
        var ledger = (await run.GetStateAsync())!;
        Assert.StartsWith("Step 'report' has received a response that can never be stored.", ledger.LastMessage, StringComparison.Ordinal);
        Assert.Contains(nameof(AsyncResponseOptions.MaxInboundMessageChars), ledger.LastMessage, StringComparison.Ordinal);
        await harness.AdvanceAsync(TimeSpan.FromHours(1)); // and no other attempt begins
        var (_, id) = Assert.Single(ReportFlow.Requests, request => request.Input == input);
        Assert.Empty(await registrations.GetAllAsync(id));
    }

    /// <summary>
    /// A build that does not know the mark reads a failure like any other, and one that does never finds it where it does not belong.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TheMarkOfAnAnswerThatIsTooLarge_CrossesTheChannel(bool isOversized)
    {
        var json = AsyncResponseEnvelopeJson.Serialize(new AsyncResponseEnvelope<object> { Success = false, ExceptionMessage = "why", IsOversized = isOversized });
        Assert.Equal(isOversized, json.EndsWith(""","IsOversized":true}""", StringComparison.Ordinal));
        Assert.Equal(isOversized, json.Contains("IsOversized", StringComparison.Ordinal));

        var failure = OversizedResponse.ReadFailure(AsyncResponseEnvelopeJson.SafeDeserialize<Done>(json)!);

        Assert.Equal(typeof(Exception), failure.GetType()); // what every waiter gets for a failure from elsewhere
        Assert.Equal("why", failure.Message);
        Assert.Equal(isOversized, OversizedResponse.IsMarked(failure));
    }

    /// <summary>Tells a waiter as often as the test wants it to fail first.</summary>
    private sealed class ScriptedChannel(int failures) : IRawAsyncResponsePublisher, IAsyncResponsePublisher
    {
        public int Tries { get; private set; }

        public ConcurrentQueue<(string Id, Exception Refusal)> Told { get; } = new();

        public Task SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("a response that is too large is never published");

        public Task SetResponse<T>(T response, string correlationId, CancellationToken cancellationToken = default) where T : IAsyncResponsePayload
            => throw new NotSupportedException();

        public Task SetException(Exception exception, string correlationId, CancellationToken cancellationToken = default)
        {
            if (++Tries <= failures)
                throw new IOException("the channel is out of reach");

            Told.Enqueue((correlationId, exception));
            return Task.CompletedTask;
        }
    }

    private static AsyncResponseIngress IngressOver(ScriptedChannel channel, TimeProvider clock, ILogger<AsyncResponseIngress>? logger = null) => new(
        channel,
        channel,
        new WorkerJobExecutor(new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
        new AsyncResponseContextPropagation([]),
        logger ?? NullLogger<AsyncResponseIngress>.Instance,
        clock,
        _options: Options.Create(new AsyncResponseOptions { MaxInboundMessageChars = Budget }));

    private static async Task DriveAsync(VirtualTimeProvider clock, Task work)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!work.IsCompleted && DateTime.UtcNow < giveUp)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        await work.WaitAsync(HangGuard);
    }

    /// <summary>The message is all that is left of the response. Acknowledged while the channel is away, it would leave the wait standing after all.</summary>
    [Theory]
    [InlineData(2)]
    [InlineData(int.MaxValue)]
    public async Task AResponseOverTheBudget_IsAcknowledgedOnlyOnceItsWaiterHasBeenTold(int failures)
    {
        var clock = new VirtualTimeProvider();
        var channel = new ScriptedChannel(failures);

        var handling = DriveAsync(clock, IngressOver(channel, clock).HandleResponseMessageAsync(TooLarge, "order"));

        if (failures == 2)
        {
            await handling;
            Assert.Equal("order", Assert.Single(channel.Told).Id);
        }
        else
        {
            await Assert.ThrowsAsync<IOException>(() => handling);
            Assert.Equal(4, channel.Tries); // and the pauses between them pace the broker
        }
    }

    /// <summary>Nobody can be told without an id. Neither is worth another delivery, because the message never gets smaller.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData(" order")]
    public async Task AResponseOverTheBudget_WithoutAUsableId_IsOnlyDropped(string? id)
    {
        var log = new CollectingLogger();
        var channel = new ScriptedChannel(failures: 0);

        await IngressOver(channel, TimeProvider.System, log.For<AsyncResponseIngress>()).HandleResponseMessageAsync(TooLarge, id).WaitAsync(HangGuard);

        Assert.Equal(0, channel.Tries);
        Assert.Contains(TooLarge.Length.ToString(CultureInfo.InvariantCulture), Assert.Single(log.Messages), StringComparison.Ordinal);
    }

    /// <summary>A transport that learns the size of a message before it fetches the body leaves such a body where it is.</summary>
    [Theory]
    [InlineData("order")]
    [InlineData(null)]
    public async Task WhatATransportRefusesByItsSizeAlone_EndsLikeWhatItHasRead(string? id)
    {
        var log = new CollectingLogger();
        var channel = new ScriptedChannel(failures: 0);
        IOversizedMessageIngress ingress = IngressOver(channel, TimeProvider.System, log.For<AsyncResponseIngress>());

        await ingress.RefuseResponseAsync(5_000_000_000, "bytes", id).WaitAsync(HangGuard);
        ingress.RefuseWorkerJob(6_000_000_000, "bytes");

        Assert.Equal(id is null ? [] : [id], channel.Told.Select(static told => told.Id));
        Assert.All(channel.Told, static told => Assert.Contains("5000000000 bytes", told.Refusal.Message, StringComparison.Ordinal));
        Assert.Contains("5000000000 bytes", log.Messages[0], StringComparison.Ordinal);
        Assert.Contains("6000000000 bytes", log.Messages[1], StringComparison.Ordinal);
        Assert.Equal(2, log.Messages.Count);
    }

    private const string InTheHeader = "from the header";

    private static readonly string BodyWithAnId = $$"""{"correlationId":"from the body","text":"{{new string('x', Budget)}}"}""";

    private static readonly byte[] BodyBytes = Encoding.UTF8.GetBytes(BodyWithAnId);

    private static object? Invoke(object subscriber, string method, params object?[] arguments)
    {
        for (var type = subscriber.GetType(); type is not null; type = type.BaseType)
        {
            if (type.GetMethod(method, BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly) is { } found)
                return found.Invoke(subscriber, arguments);
        }

        throw new MissingMethodException(subscriber.GetType().FullName, method);
    }

    private static Task HandleAsync(object subscriber, object? delivery) => (Task)Invoke(subscriber, "HandleMessageAsync", delivery, CancellationToken.None)!;

    private static Task ReceiveAsync(string transport, IAsyncResponseIngress ingress, string? id)
    {
        static ValueTask Nothing() => ValueTask.CompletedTask;
        var strings = id is null ? [] : new Dictionary<string, string> { ["correlationId"] = id };
        switch (transport)
        {
            case "RabbitMQ":
                var headers = id is null ? [] : new Dictionary<string, object?> { ["correlationId"] = Encoding.UTF8.GetBytes(id) };
                return HandleAsync(
                    new RabbitMqResponseIngressSubscriber(Options.Create(new RabbitMqAsyncResponseOptions()), ingress, NullLogger<RabbitMqResponseIngressSubscriber>.Instance),
                    new RabbitMqDelivery("consumer", 1, false, string.Empty, "responses", new BasicProperties { Headers = headers }, BodyBytes, CancellationToken.None));
            case "Kafka":
                var kafka = new KafkaResponseIngressSubscriber(
                    Options.Create(new KafkaAsyncResponseTransportOptions { BootstrapServers = "127.0.0.1:1" }),
                    Mock.Of<IKafkaConsumerClientFactory>(),
                    Mock.Of<IKafkaProducerClient>(),
                    Mock.Of<IKafkaAdminClient>(),
                    ingress,
                    NullLogger<KafkaResponseIngressSubscriber>.Instance);
                return HandleAsync(kafka, Invoke(kafka, "CreateDelivery", new KafkaIncomingMessage("responses", 0, 1, BodyBytes, id is null ? [] : [KafkaTransportHeader.Utf8("correlationId", id)])));
            case "Redis":
                var redis = new RedisResponseIngressSubscriber(
                    Options.Create(new RedisAsyncResponseTransportOptions()), Mock.Of<IRedisStreamDatabase>(), ingress, NullLogger<RedisResponseIngressSubscriber>.Instance);
                NameValueEntry payload = new("payload", BodyWithAnId);
                return HandleAsync(redis, Invoke(redis, "CreateDelivery", new StreamEntry("1-0", id is null ? [payload] : [payload, new("correlationId", id)]), 1));
            case "NATS":
                return HandleAsync(
                    new NatsResponseIngressSubscriber(Options.Create(new NatsAsyncResponseTransportOptions()), Mock.Of<INatsJetStreamTransport>(), ingress, NullLogger<NatsResponseIngressSubscriber>.Instance),
                    new NatsJobDelivery("responses", BodyWithAnId, id is null ? [] : new Dictionary<string, string> { ["AR-Correlation-Id"] = id }, 1, Nothing, _ => Nothing(), Nothing));
            case "SQS":
                return HandleAsync(
                    new SqsResponseIngressSubscriber(Options.Create(new SqsAsyncResponseOptions()), Mock.Of<ISqsClient>(), ingress, NullLogger<SqsResponseIngressSubscriber>.Instance),
                    new SqsTransportDelivery("responses", BodyWithAnId, "message", "receipt", 1, strings, Nothing, (_, _) => Nothing()));
            case "Service Bus":
                return HandleAsync(
                    new AzureServiceBusResponseIngressSubscriber(Options.Create(new AzureServiceBusAsyncResponseOptions()), Mock.Of<IAzureServiceBusClient>(), ingress, NullLogger<AzureServiceBusResponseIngressSubscriber>.Instance),
                    new AzureServiceBusTransportDelivery(
                        "responses", BodyWithAnId, "message", id, 1, 1, new Dictionary<string, object?>(), Nothing, Nothing, (_, _) => Nothing(), _ => Nothing()));
            default:
                var message = new PubsubMessage { Data = ByteString.CopyFromUtf8(BodyWithAnId) };
                foreach (var (name, value) in strings)
                    message.Attributes[name] = value;
                return HandleAsync(
                    new GooglePubSubResponseIngressSubscriber(Options.Create(new GooglePubSubAsyncResponseOptions()), ingress, NullLogger<GooglePubSubResponseIngressSubscriber>.Instance),
                    message);
        }
    }

    /// <summary>
    /// Its waiter can only be told where the subscriber hands the id over. Never one from the body: to look for it there is what the budget
    /// is there to prevent.
    /// </summary>
    [Theory]
    [InlineData("RabbitMQ")]
    [InlineData("Kafka")]
    [InlineData("Redis")]
    [InlineData("NATS")]
    [InlineData("SQS")]
    [InlineData("Service Bus")]
    [InlineData("Pub/Sub")]
    public async Task AResponseOverTheBudget_KeepsTheIdThatItsHeaderHas(string transport)
    {
        foreach (var isOver in new[] { true, false })
        {
            var ids = new List<string?>();
            var ingress = new Mock<IAsyncResponseIngress>();
            ingress.Setup(i => i.IsOverInboundBudget(It.IsAny<string>())).Returns(isOver);
            ingress.Setup(i => i.HandleResponseMessageAsync(BodyWithAnId, It.IsAny<string?>())).Callback((string _, string? id) => ids.Add(id)).Returns(Task.CompletedTask);

            await ReceiveAsync(transport, ingress.Object, InTheHeader);
            await ReceiveAsync(transport, ingress.Object, id: null);

            Assert.Equal([InTheHeader, isOver ? null : "from the body"], ids);
        }
    }
}
