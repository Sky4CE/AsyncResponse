using AsyncResponse.Testing;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;
using Cloud = AsyncResponse.Tests.Round70CloudDeliveryTests.Cloud;
using CloudBroker = AsyncResponse.Tests.Round70CloudDeliveryTests.CloudBroker;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using WorkQueueBroker = AsyncResponse.Tests.Round70RabbitMqTests.WorkQueueBroker;

namespace AsyncResponse.Tests;

/// <summary>
/// What an operator hears of a subscriber that has failed once and is only busy since. With every place taken by long work
/// it asks its broker for nothing, so nothing can tell it that the broker is back, and nobody may take that for an outage.
/// </summary>
public sealed class Round71BusySubscriberTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>What a subscriber can read from. RabbitMQ hands messages out by itself, and is here to stay as it is.</summary>
    public enum Broker
    {
        Sqs,
        ServiceBus,
        Redis,
        Nats,
        PostgreSql,
        SqlServer,
        MongoDb,
        RabbitMq
    }

    private readonly VirtualTimeProvider _time = new();

    /// <summary>
    /// A flow waits for its answer, and its place is free. One receive fails. Before the next one the answer is there, and the
    /// flow comes back and takes the only place for a long step.
    /// </summary>
    [Theory]
    [InlineData(Broker.Sqs)]
    [InlineData(Broker.ServiceBus)]
    [InlineData(Broker.Redis)]
    [InlineData(Broker.Nats)]
    [InlineData(Broker.PostgreSql)]
    [InlineData(Broker.SqlServer)]
    [InlineData(Broker.MongoDb)]
    [InlineData(Broker.RabbitMq)]
    public async Task ASubscriberThatIsOnlyBusy_IsNotReportedAsCutOff(Broker broker)
    {
        var states = new SubscriberStates(timeProvider: _time);
        var flow = new LongFlow();
        await using var subscriber = await StartAsync(broker, states, flow);
        try
        {
            await flow.WorksAsync();

            _time.Advance(TimeSpan.FromMinutes(10));
            await UntilAsync(() => Check(states) is { Status: HealthStatus.Healthy }, () => $"10 minutes later it says: {Check(states).Description}");
        }
        finally
        {
            flow.EndsItsWork();
        }

        await UntilAsync(
            () => states.All.All(static state => state.Condition is SubscriberCondition.Receiving),
            () => $"its place is free again and its broker answers, and it is {string.Join(", ", states.All.Select(static state => state.Condition))}");
    }

    /// <summary>The time in which nobody has asked the broker for anything does not count. From the moment there is room its answer is due.</summary>
    [Fact]
    public async Task TheTimeForAnAnswer_BeginsWhenThereIsRoom()
    {
        var transport = $"busy-{Guid.NewGuid():N}";
        var states = new SubscriberStates(timeProvider: _time);
        using var state = states.Add(transport, "worker", "jobs");
        state.Receiving();
        state.Failed();
        var (slots, works) = OnePlaceThatIsTaken();

        var room = SubscriberState.WaitForRoomAsync(state, slots.WaitForRoomAsync(CancellationToken.None));
        _time.Advance(TimeSpan.FromMinutes(10));
        Assert.Equal(HealthStatus.Healthy, Check(states).Status);
        Assert.Null(Round71OperabilityTests.Connected(transport, "worker")); // no 0, which alerts go by, and no 1, which nobody knows

        works.SetResult();
        await room.WaitAsync(HangGuard);
        Assert.Equal(HealthStatus.Healthy, Check(states).Status);
        _time.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal(HealthStatus.Degraded, Check(states).Status);
        Assert.Equal(0, Round71OperabilityTests.Connected(transport, "worker"));
    }

    [Fact]
    public async Task ASubscriberThatReceives_CountsAsReceiving_AlsoWhileItIsBusy()
    {
        var transport = $"busy-{Guid.NewGuid():N}";
        var states = new SubscriberStates(timeProvider: _time);
        using var state = states.Add(transport, "worker", "jobs");
        state.Receiving();
        var (slots, works) = OnePlaceThatIsTaken();

        var room = SubscriberState.WaitForRoomAsync(state, slots.WaitForRoomAsync(CancellationToken.None));
        Assert.Equal(1, Round71OperabilityTests.Connected(transport, "worker"));
        works.SetResult();
        await room.WaitAsync(HangGuard);
        Assert.Equal(SubscriberCondition.Receiving, state.Condition);
    }

    /// <summary>What an earlier delivery has ended with comes out of the wait for room, and restarts the subscriber's loop.</summary>
    [Fact]
    public async Task AWaitForRoomThatFails_PassesTheFailureOn_AndEndsThePause()
    {
        using var state = new SubscriberStates(timeProvider: _time).Add("redis", "worker", "jobs");
        state.Failed();
        var room = new TaskCompletionSource();
        var waits = SubscriberState.WaitForRoomAsync(state, room.Task);
        Assert.Equal(SubscriberCondition.Paused, state.Condition);

        room.SetException(new InvalidDataException("an earlier delivery"));

        await Assert.ThrowsAsync<InvalidDataException>(() => waits.WaitAsync(HangGuard));
        Assert.Equal(SubscriberCondition.Starting, state.Condition);
    }

    private static (DeliverySlots Slots, TaskCompletionSource Works) OnePlaceThatIsTaken()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 1);
        var works = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await works.Task;
        });
        return (slots, works);
    }

    // ------------------------------------------------------------------------------- the flow, and the brokers

    /// <summary>
    /// A flow that waits. Its answer comes when the log says that the subscriber has failed, and the subscriber's loop goes on
    /// only when the flow has its place again.
    /// </summary>
    private sealed class LongFlow
    {
        private readonly TaskCompletionSource _answer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _works = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _ends = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public LongFlow() => Listen(Log);

        public CollectingLogger Log { get; } = new();

        /// <summary>What happens just before the flow begins to wait: the next receive is to fail.</summary>
        public Action BrokerGoes { get; set; } = static () => { };

        /// <summary>What happens once a receive has failed.</summary>
        public Action BrokerIsBack { get; set; } = static () => { };

        /// <summary>For a rig whose clock has to move meanwhile.</summary>
        public Func<Func<bool>, Task>? PassTimeUntilAsync { get; set; }

        public async Task RunAsync()
        {
            var place = DeliverySlot.Current!;
            BrokerGoes();
            place.Leave();
            await _answer.Task;
            await place.ReturnAsync(CancellationToken.None);
            _works.TrySetResult();
            await _ends.Task;
        }

        public Task WorksAsync() => PassTimeUntilAsync is { } pass ? pass(() => _works.Task.IsCompleted) : _works.Task.WaitAsync(HangGuard);

        public void EndsItsWork()
        {
            _answer.TrySetResult();
            _ends.TrySetResult();
        }

        public void Listen(CollectingLogger log) => log.OnMessage = line =>
        {
            if (!line.Contains("subscriber failed for", StringComparison.Ordinal) || !line.Contains("(Worker)", StringComparison.Ordinal))
                return;

            BrokerIsBack();
            _answer.TrySetResult();
            _works.Task.Wait(HangGuard);
        };
    }

    private static async Task<IAsyncDisposable> StartAsync(Broker broker, SubscriberStates states, LongFlow flow)
    {
        switch (broker)
        {
            case Broker.Sqs or Broker.ServiceBus:
                var queue = new CloudBroker { FailReceive = 2, EmptyReceive = 3 };
                queue.Send("flow");
                return await RedisTransportRig.RunningAsync(Round70CloudDeliveryTests.Subscriber(
                    broker is Broker.Sqs ? Cloud.Sqs : Cloud.ServiceBus, queue, _ => flow.RunAsync(), logger: flow.Log, states: states));

            case Broker.Redis:
                var away = 0;
                var stream = new RedisStreamModel
                {
                    Before = (command, _) => command == "XREADGROUP" && Interlocked.Exchange(ref away, 0) == 1
                        ? Task.FromException(RedisTransportRig.ConnectionLost())
                        : Task.CompletedTask
                };
                stream.Append("flow");
                flow.BrokerGoes = () => Volatile.Write(ref away, 1);
                return await RedisTransportRig.RunningAsync(RedisTransportRig.Worker(
                    stream, TimeProvider.System, new ScriptedIngress(_ => flow.RunAsync()), logger: flow.Log.For<RedisWorkerSubscriber>(), states: states));

            case Broker.Nats:
                var lost = 0;
                var consumer = new FakeNatsJetStreamTransport { FetchFailure = () => Interlocked.Exchange(ref lost, 0) == 1 ? new IOException("the connection was lost") : null };
                consumer.EnqueueDelivery(new NatsJobDelivery(
                    "subj", "flow", new Dictionary<string, string>(), NumDelivered: 1, static () => ValueTask.CompletedTask, static _ => ValueTask.CompletedTask, static () => ValueTask.CompletedTask));
                flow.BrokerGoes = () => Volatile.Write(ref lost, 1);
                var nats = new NatsAsyncResponseTransportOptions { SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1), SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5) };
                return await RedisTransportRig.RunningAsync(new NatsWorkerSubscriber(
                    Options.Create(nats), consumer, new ScriptedIngress(_ => flow.RunAsync()), flow.Log.For<NatsWorkerSubscriber>(), states: states));

            case Broker.RabbitMq:
                var rabbit = new WorkQueueBroker();
                rabbit.Send("flow");
                flow.BrokerGoes = rabbit.DropConnections;
                return await RedisTransportRig.RunningAsync(new RabbitMqWorkerSubscriber(
                    Options.Create(Round70RabbitMqTests.NewOptions()), new ScriptedIngress(_ => flow.RunAsync()), flow.Log.For<RabbitMqWorkerSubscriber>(), rabbit, hostLifetime: null, states));

            default:
                var table = new DbQueueTable(broker switch
                {
                    Broker.PostgreSql => Provider.PostgreSql,
                    Broker.SqlServer => Provider.SqlServer,
                    _ => Provider.MongoDb
                });
                table.Publish("flow");
                var host = table.NewHost((_, _) => flow.RunAsync(), new() { Application = services => services.AddSingleton(states) });
                flow.Listen(host.Log);
                flow.BrokerGoes = host.LoseTheDatabase;
                flow.BrokerIsBack = host.FindTheDatabase;
                flow.PassTimeUntilAsync = until => table.PassUntilAsync(until, "the flow has its answer and its place");
                await host.StartAsync();
                return table;
        }
    }

    private static HealthCheckResult Check(SubscriberStates states)
        => new AsyncResponseSubscriberHealthCheck(states, TimeSpan.FromMinutes(1)).CheckHealthAsync(new HealthCheckContext
        {
            Registration = new HealthCheckRegistration("subscribers", static _ => throw new NotSupportedException(), HealthStatus.Degraded, tags: null)
        }).GetAwaiter().GetResult();

    private static async Task UntilAsync(Func<bool> condition, Func<string> otherwise)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, otherwise());
            await Task.Delay(10);
        }
    }
}
