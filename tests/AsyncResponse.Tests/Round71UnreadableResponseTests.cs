using System.Globalization;
using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A response that somebody waits for and that this build cannot read, on the two transports that keep to the order of their
/// queue: the ones behind it go first, and it comes to an end.
/// </summary>
public sealed class Round71UnreadableResponseTests
{
    private const string Lost = "lost";
    private const string Live = "live";

    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>How long such a response may go round. As long as one whose channel is away.</summary>
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(4);

    /// <summary>The least time between two looks at one response.</summary>
    private static readonly TimeSpan Round = TimeSpan.FromSeconds(5);

    public sealed class Shipment : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>What the publish fails with: made by a channel, for a step whose payload type no assembly here has.</summary>
    private static async Task<Exception> RefusalAsync()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddAsyncResponse().WithInMemoryChannel();
        await using var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            "order",
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = "order",
                PayloadTypeFullName = "Shop.Contracts.V2.Shipment",
                RegisteredAtUtc = DateTime.UtcNow,
                ResumeCallback = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(
                    executor => executor.RecoverAsync("flow", Placeholder.Payload<Shipment>()!, Placeholder.CorrelationId())),
                FailureCallback = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(
                    executor => executor.FailAsync("flow", Placeholder.Exception(), Placeholder.CorrelationId()))
            },
            TimeSpan.FromHours(1));
        return await Assert.ThrowsAsync<RecoveryStateUnreadableException>(
            () => provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Shipment(), "order").WaitAsync(HangGuard));
    }

    /// <summary>
    /// Lets virtual time jump to the next timer whenever one is set. While the subscriber is still at work on something, there is none for it,
    /// so the times that a test sees do not depend on the machine.
    /// </summary>
    private static async Task RunUntilAsync(VirtualTimeProvider clock, Func<bool> reached)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!reached() && DateTime.UtcNow < giveUp)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }
    }

    // ----- RabbitMQ -----

    private static RabbitMqAsyncResponseOptions Options(int prefetchCount = 4, int cap = 0, bool hasDeadLetters = false, bool earlyAck = false)
    {
        var options = Round70RabbitMqTests.NewOptions();
        options.ResponseSubscriber.PrefetchCount = (ushort)prefetchCount;
        options.ResponseSubscriber.MaxDeliveryAttempts = cap;
        options.DeadLetterExchange = hasDeadLetters ? "dlx" : null;
        if (earlyAck)
            options.ResponseSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        return options;
    }

    /// <summary>
    /// A deploy has dropped a step together with its payload type, and more late answers to it come than the subscriber may hold. The
    /// answer behind them is for a wait that is alive and well.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnRabbitMq_AsManyOfThemAsThePrefetchCount_DoNotKeepTheOthersFromBeingReceived(bool earlyAck)
    {
        const int lost = 6;
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var broker = new Round70RabbitMqTests.WorkQueueBroker();
        var looks = 0;
        var looksBeforeTheLiveOne = 0;
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            Options(prefetchCount: 4, earlyAck: earlyAck),
            response =>
            {
                if (response != Live)
                {
                    Interlocked.Increment(ref looks);
                    throw refusal;
                }

                Volatile.Write(ref looksBeforeTheLiveOne, Volatile.Read(ref looks));
                return Task.CompletedTask;
            },
            clock: clock);
        for (var number = 1; number <= lost; number++)
            broker.Send($"{Lost}-{number}", correlationId: $"{number}");
        await RunUntilAsync(clock, () => Volatile.Read(ref looks) >= 2 * lost);
        var sentAfter = Volatile.Read(ref looks);

        broker.Send(Live, correlationId: Live);
        await RunUntilAsync(clock, () => Volatile.Read(ref looksBeforeTheLiveOne) > 0);

        // Each of them was in front of it once at most, and those that were taken along with it may have come first.
        Assert.InRange(looksBeforeTheLiveOne - sentAfter, 0, lost + 4);
        Assert.Empty(broker.Errors);
    }

    /// <summary>Whoever waits for it has waited in vain by then, and a dead letter can be sent again once a build is there that has the type.</summary>
    [Theory]
    [InlineData(0, true)]
    [InlineData(5, true)]
    [InlineData(5, false)]
    public async Task OnRabbitMq_AResponseThatNoReplicaCanRead_IsRejectedAfterFourMinutes(int cap, bool hasDeadLetters)
    {
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var broker = new Round70RabbitMqTests.WorkQueueBroker();
        var log = new Round69RabbitMqTests.LevelLogger();
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(
            broker, RabbitMqSubscriberRole.ResponseIngress, Options(cap: cap, hasDeadLetters: hasDeadLetters), _ => throw refusal, log, clock);
        broker.Send(Lost, correlationId: "order");

        await RunUntilAsync(clock, () => broker.Events.Contains($"reject:{Lost}"));

        Assert.Equal($"reject:{Lost}", broker.Events.Last());
        Assert.InRange(clock.GetElapsedTime(began), Limit, Limit + Round);
        Assert.InRange(broker.Published.Count, 1, (int)(Limit / Round) + 2); // however idle the queue is
        Assert.DoesNotContain($"requeue:{Lost}", broker.Events);
        Assert.Equal(0, broker.Left);

        // Said once when it begins, and once more, as an error, when it ends: behind the reject.
        await RunUntilAsync(clock, () => log.Entries.Any(static entry => entry.Level == LogLevel.Error));
        var said = log.Entries.Where(static entry => entry.Level >= LogLevel.Warning && entry.Exception is RecoveryStateUnreadableException).ToArray();
        Assert.Equal([LogLevel.Warning, LogLevel.Error], said.Select(static entry => entry.Level));
        Assert.All(said, static entry => Assert.Contains("order", entry.Message, StringComparison.Ordinal));
        Assert.Contains(hasDeadLetters ? "dead-letters it to 'dlx'" : "drops it", said[1].Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// With no limit and nowhere to put a dead message, nothing that is waited for may be dropped. It goes on going round, behind the
    /// others, until a replica has the type or the ledger says that nobody waits any more.
    /// </summary>
    [Fact]
    public async Task OnRabbitMq_WithoutALimitAndWithoutDeadLetters_ItGoesRoundUntilItCanBeRead()
    {
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var broker = new Round70RabbitMqTests.WorkQueueBroker { DeliveryLimit = 20 };
        var looks = 0;
        var handled = 0;
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            Options(),
            _ =>
            {
                Interlocked.Increment(ref looks);
                if (clock.GetElapsedTime(began) < 2 * Limit)
                    throw refusal;
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            },
            clock: clock);
        broker.Send(Lost);

        await RunUntilAsync(clock, () => Volatile.Read(ref handled) == 1 && broker.Left == 0);

        Assert.Equal(1, handled);
        Assert.All(broker.Events, static entry => Assert.Equal($"ack:{Lost}", entry)); // a quorum queue drops what comes back too often
        Assert.InRange(looks, 2, (int)(2 * Limit / Round) + 2);
    }

    /// <summary>The broker has forgotten the message by then, so all that is left of it is the copy at the end of the queue.</summary>
    [Fact]
    public async Task OnRabbitMq_UnderEarlyAck_ItGoesRoundAsWell_AndIsReportedInTheEnd()
    {
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var broker = new Round70RabbitMqTests.WorkQueueBroker();
        var options = Options(earlyAck: true);
        var lostAt = TimeSpan.Zero;
        var reports = 0;
        options.ResponseSubscriber.OnBackgroundFailure = _ =>
        {
            lostAt = clock.GetElapsedTime(began);
            Interlocked.Increment(ref reports);
            return ValueTask.CompletedTask;
        };
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.ResponseIngress, options, _ => throw refusal, clock: clock);
        broker.Send(Lost);

        await RunUntilAsync(clock, () => Volatile.Read(ref reports) == 1);

        Assert.Equal(1, reports);
        Assert.InRange(lostAt, Limit, Limit + Round);
    }

    /// <summary>A user without the right to write to the default exchange: then it goes back like any failed message, and the log says why.</summary>
    [Fact]
    public async Task OnRabbitMq_WhereNoCopyCanBeWritten_ItGoesBackAsBefore()
    {
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var broker = new Round70RabbitMqTests.WorkQueueBroker { OnPublish = _ => throw new InvalidOperationException("ACCESS_REFUSED") };
        var log = new Round69RabbitMqTests.LevelLogger();
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(
            broker, RabbitMqSubscriberRole.ResponseIngress, Options(cap: 3, hasDeadLetters: true), _ => throw refusal, log, clock);
        broker.Send(Lost);

        await RunUntilAsync(clock, () => broker.Left == 0);

        Assert.Equal([$"requeue:{Lost}", $"requeue:{Lost}", $"reject:{Lost}"], broker.Events);
        Assert.Contains(log.Entries, static entry => entry.Level is LogLevel.Warning && entry.Message.Contains("amq.default", StringComparison.Ordinal));
    }

    /// <summary>
    /// In a retry cycle that a queue with a TTL makes. From RabbitMQ 4.0 on the broker does not go on counting from the list of its
    /// dead-letterings (<c>x-death</c>) that comes back to it with a copy.
    /// </summary>
    [Theory]
    [InlineData(true)] // RabbitMQ 3.13
    [InlineData(false)] // 4.0 and later
    public async Task OnRabbitMq_ACopy_KeepsTheAttemptsThatARetryCycleHasCounted(bool readsDeathsOfPublishers)
    {
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var broker = new Round70RabbitMqTests.WorkQueueBroker { BringsBackWhatIsRejected = true, ReadsDeathsOfPublishers = readsDeathsOfPublishers };
        var options = Options(cap: 4, hasDeadLetters: true);
        options.ParkQueue = "parked";
        var looks = 0;
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            _ => throw (Interlocked.Increment(ref looks) == 1 ? refusal : new InvalidOperationException("the callback fails")),
            clock: clock);
        broker.Send(Lost, headers: new Dictionary<string, object?>
        {
            ["x-death"] = new List<object?> { new Dictionary<string, object?> { ["queue"] = "response.q"u8.ToArray(), ["reason"] = "rejected"u8.ToArray(), ["count"] = 2L } }
        });

        await RunUntilAsync(clock, () => broker.Published.Any(static publish => publish.RoutingKey == "parked") && broker.Left == 0);

        Assert.Equal(1 + 2, looks); // two attempts were behind it, and four is the limit
        Assert.Equal(0, broker.Left);
    }

    /// <summary>Whoever may publish responses can write the header, too.</summary>
    [Theory]
    [InlineData("in a year", 240)]
    [InlineData("a year ago", 0)]
    [InlineData("no time at all", 240)]
    public async Task OnRabbitMq_NoHeaderKeepsAResponseFromBeingGivenUp(string refusedSince, int secondsLeft)
    {
        var refusal = await RefusalAsync();
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var year = TimeSpan.FromDays(365);
        var value = refusedSince switch
        {
            "in a year" => string.Create(CultureInfo.InvariantCulture, $"{clock.GetUtcNow() + year:O};{clock.GetUtcNow() + year:O}"),
            "a year ago" => string.Create(CultureInfo.InvariantCulture, $"{clock.GetUtcNow() - year:O};{clock.GetUtcNow() - year:O}"),
            _ => "yesterday;tomorrow"
        };
        var broker = new Round70RabbitMqTests.WorkQueueBroker();
        await using var host = await Round70RabbitMqTests.SubscriberHost.StartAsync(
            broker, RabbitMqSubscriberRole.ResponseIngress, Options(hasDeadLetters: true), _ => throw refusal, clock: clock);
        broker.Send(Lost, headers: new Dictionary<string, object?> { ["AR-Put-Back"] = System.Text.Encoding.UTF8.GetBytes(value) });

        await RunUntilAsync(clock, () => broker.Left == 0);

        Assert.Equal($"reject:{Lost}", broker.Events.Last());
        Assert.InRange(clock.GetElapsedTime(began), TimeSpan.FromSeconds(secondsLeft), TimeSpan.FromSeconds(secondsLeft) + 2 * Round);
    }

    // ----- Kafka -----

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnKafka_ItLeavesTheHeadOfItsPartitionAtOnce(bool earlyAck)
    {
        var refusal = await RefusalAsync();
        await using var partition = new Round69KafkaTests.ResponsePartition(
            refuses: static (id, _) => !id.StartsWith(Live, StringComparison.Ordinal), earlyAck, refusal: _ => refusal);
        partition.Append("lost-1", "lost-2", "lost-3", Live);

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey(Live));

        Assert.Equal(TimeSpan.Zero, partition.Taken[Live]);

        // By now they come up again as soon as they are written, and the head of the partition is where they wait before the next round.
        partition.Append("live-2");
        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("live-2"));

        Assert.InRange(partition.Taken["live-2"], TimeSpan.Zero, Round + TimeSpan.FromSeconds(1));
        Assert.Empty(partition.DeadLetters);
    }

    /// <summary>The partition moves on to a replica with the next build, say.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnKafka_ItIsTakenAsSoonAsSomebodyCanReadIt(bool earlyAck)
    {
        var refusal = await RefusalAsync();
        var deployed = TimeSpan.FromMinutes(3);
        await using var partition = new Round69KafkaTests.ResponsePartition(refuses: (_, elapsed) => elapsed < deployed, earlyAck, refusal: _ => refusal);
        partition.Append(Lost);

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey(Lost) || !partition.DeadLetters.IsEmpty);

        Assert.Empty(partition.DeadLetters);
        Assert.InRange(partition.Taken[Lost], deployed, deployed + Round);
        Assert.InRange(partition.Copies, 1, (int)(deployed / Round) + 2);
        Assert.Single(partition.Logger.Entries, static entry => entry.Level >= LogLevel.Warning); // said once, not at every look
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnKafka_AResponseThatNoReplicaCanRead_IsDeadLetteredAfterFourMinutes(bool earlyAck)
    {
        var refusal = await RefusalAsync();
        await using var partition = new Round69KafkaTests.ResponsePartition(refuses: static (_, _) => true, earlyAck, refusal: _ => refusal);
        partition.Append(Lost);

        await partition.RunUntilAsync(() => !partition.DeadLetters.IsEmpty);

        // At once then, and not after another round of attempts that hold the partition up.
        Assert.InRange(partition.DeadLetters[Lost].At, Limit, Limit + Round);
        Assert.Equal("1", partition.DeadLetters[Lost].Attempts);
        Assert.Single(partition.Logger.Entries, static entry => entry.Level is LogLevel.Error);
    }

    /// <summary>An application need not have the right to write to its response topic. Then each look is an attempt, or every one of them would hold the partition up for minutes.</summary>
    [Fact]
    public async Task OnKafka_WhereNoCopyCanBeWritten_ItsAttemptsCount()
    {
        var refusal = await RefusalAsync();
        await using var partition = new Round69KafkaTests.ResponsePartition(refuses: static (id, _) => id != Live, readOnly: true, refusal: _ => refusal);
        partition.Append("lost-1", "lost-2", "lost-3", Live);

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey(Live));

        Assert.InRange(partition.Taken[Live], TimeSpan.Zero, TimeSpan.FromMinutes(1));
        Assert.Equal(3, partition.DeadLetters.Count);
        Assert.All(partition.DeadLetters.Values, static dead => Assert.Equal("2", dead.Attempts)); // as configured
    }
}
