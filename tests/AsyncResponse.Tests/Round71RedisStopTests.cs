using AsyncResponse.Testing;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using StackExchange.Redis;
using System.Collections.Concurrent;
using Xunit;
using static AsyncResponse.Tests.RedisTransportRig;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis Streams transport at a stop: what will not start here any more goes back at once and without the delivery that nobody
/// has used, what still runs stays, and a server that does not answer holds nobody up for long.
/// </summary>
public sealed class Round71RedisStopTests
{
    /// <summary>What a peer asks for that already has twice the default PendingMessageMinIdleTime.</summary>
    private static readonly TimeSpan ForAPeer = TimeSpan.FromSeconds(60);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABatchThatIsOnItsWayWhenTheStopComes_GoesBackAtOnce(bool theApplicationStopsFirst)
    {
        var clock = new VirtualTimeProvider();
        var (asked, answer) = (NewSignal(), NewSignal());
        var redis = new RedisStreamModel(clock) { After = HoldBack("XREADGROUP", asked, answer) };
        for (var i = 0; i < 16; i++)
            redis.Append("job");
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);
        var subscriber = Worker(redis, clock, ingress, static options => options.UseAckAfterEnqueue(2, 64, TimeSpan.FromSeconds(20)), hostLifetime: host);
        await subscriber.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);
        Assert.Equal(16, redis.Pending.Count);

        var stopping = Task.CompletedTask;
        if (theApplicationStopsFirst)
            host.StopApplication();
        else
            stopping = subscriber.StopAsync(CancellationToken.None);
        answer.SetResult();

        await EventuallyAsync(() => redis.Free(ForAPeer).Count == 16, () => $"all of them to be free for a peer ({redis.Free(ForAPeer).Count} are)");
        Assert.All(redis.Pending, id => Assert.Equal(0, redis.DeliveriesOf(id)));
        await stopping.WaitAsync(HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Empty(ingress.Started);
        AssertRetired(redis);
    }

    [Theory]
    [InlineData("XREADGROUP", 0)]
    [InlineData("XCLAIM", 2)]
    public async Task AnEntryThatIsOnItsWayWhenTheStopComes_GoesBackAtOnce_WithoutThisDelivery(string command, int deliveries)
    {
        var clock = new VirtualTimeProvider();
        var (asked, answer) = (NewSignal(), NewSignal());
        var redis = new RedisStreamModel(clock) { After = HoldBack(command, asked, answer) };
        var id = command == "XCLAIM" ? redis.AddIdle("job", TimeSpan.FromMinutes(1), deliveries: 2) : redis.Append("job");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);
        var subscriber = Worker(redis, clock, ingress);
        await subscriber.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);
        Assert.Equal(deliveries + 1, redis.DeliveriesOf(id));

        var stopping = subscriber.StopAsync(CancellationToken.None);
        answer.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal([id], redis.Free(ForAPeer));
        Assert.Equal(deliveries, redis.DeliveriesOf(id));
        Assert.Empty(ingress.Started);
        AssertRetired(redis);
    }

    [Fact]
    public async Task TheRestOfABatch_GoesBackWhenTheApplicationBeginsToStop_AndWhatHasBeenAccepted_Runs()
    {
        var clock = new VirtualTimeProvider();
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var redis = new RedisStreamModel(clock)
        {
            Before = (command, _) =>
            {
                if (command == "XACK+XDEL")
                    host.StopApplication();
                return Task.CompletedTask;
            }
        };
        for (var i = 1; i <= 3; i++)
            redis.Append($"job {i}");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var subscriber = await RunningAsync(
            Worker(redis, clock, ingress, static options => options.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(20)), hostLifetime: host));

        await EventuallyAsync(() => redis.Free(ForAPeer).Count == 2, "the rest to be free for a peer");
        await EventuallyAsync(() => ingress.Started.Count == 1, "the first job to run");
        Assert.Equal(["2-0", "3-0"], redis.Pending);
        Assert.All(redis.Pending, id => Assert.Equal(0, redis.DeliveriesOf(id)));
        Assert.Equal(["job 1"], ingress.Started);
    }

    [Fact]
    public async Task AnEntryThatWaitsForItsTurn_GoesBackAtTheStop_ThoughTheOneBeforeItRunsOn()
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        redis.Append("first", "same wait");
        redis.Append("second", "same wait");
        var busy = NewSignal();
        var ingress = new ScriptedIngress(_ => busy.Task);
        var subscriber = Responses(redis, clock, ingress);
        await subscriber.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => redis.Pending.Count == 2 && ingress.Started.Count == 1, "the second to wait for its turn");

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await EventuallyAsync(() => redis.Free(ForAPeer).Count > 0, "the second to be free for a peer");

        // The first one's job runs on, so its entry has to stay.
        Assert.Equal(["2-0"], redis.Free(TimeSpan.FromMilliseconds(1)));
        Assert.Equal((1, 0), (redis.DeliveriesOf("1-0"), redis.DeliveriesOf("2-0")));
        Assert.False(stopping.IsCompleted);
        clock.Advance(TimeSpan.FromSeconds(10));
        await EventuallyAsync(() => redis.Count("XCLAIM JUSTID 1-0") > 0, "the heartbeat of the first one to go on");
        busy.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["first"], ingress.Started);
        Assert.Equal(["2-0"], redis.Pending);
        AssertRetired(redis);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatIsHandedBackAtAStop_IsFreeForAPeerAtOnce_AndHasUsedUpNoAttempt(bool thisSubscriberIsStoppedToo)
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        var flow = redis.AddIdle("flow", TimeSpan.FromSeconds(40), deliveries: 3); // for this host, and not yet for the peer
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var (runs, comesToAWait) = (NewSignal(), NewSignal());
        var ingress = new ScriptedIngress(async _ =>
        {
            runs.SetResult();
            await comesToAWait.Task;
            throw new DurableFlowInterruptedException("The host is stopping.");
        });
        var subscriber = Worker(redis, clock, ingress, hostLifetime: host);
        await subscriber.StartAsync(CancellationToken.None);
        await runs.Task.WaitAsync(HangGuard);

        host.StopApplication();
        var stopping = thisSubscriberIsStoppedToo ? subscriber.StopAsync(CancellationToken.None) : Task.CompletedTask;
        comesToAWait.SetResult();

        await EventuallyAsync(() => redis.Free(ForAPeer).Count == 1, "the wake-up to be free for a peer");
        await stopping.WaitAsync(HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal([flow], redis.Pending);
        Assert.Equal(3, redis.DeliveriesOf(flow));
        Assert.Equal(["flow"], ingress.Started);
        AssertRetired(redis);
    }

    [Fact]
    public async Task AFlowWhoseStepOutlastsTheStop_IsLeftToAPeerAtOnce()
    {
        // The flow engine itself: a step is at work when the host and this subscriber are stopped, and the flow comes to a timer
        // afterwards. Redis has no timers, so the flow would wait here for that hour, and the engine hands the run back instead.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var step = new StepAtWork();
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<IHostApplicationLifetime>(host);
        services.AddSingleton<IWorkerTransport>(new ToTheStream(redis));
        services.AddSingleton(step);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<StepAndTimerFlow, string>();
        await using var application = services.BuildServiceProvider();
        await application.GetRequiredService<IDurableFlows>().StartAsync<StepAndTimerFlow, string>("order", "order-4711");
        var wakeUp = Assert.Single(redis.Unread);
        var subscriber = Worker(redis, clock, application.GetRequiredService<IAsyncResponseIngress>(), hostLifetime: host);
        await subscriber.StartAsync(CancellationToken.None);
        await step.Begun.Task.WaitAsync(HangGuard);

        host.StopApplication();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        step.Ends.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal([wakeUp], redis.Free(ForAPeer));
        Assert.Equal(0, redis.DeliveriesOf(wakeUp));
        AssertRetired(redis);
    }

    [Fact]
    public async Task AJobThatSaysItIsHandedBack_WhileNobodyStops_UsesUpItsAttempts()
    {
        // The exception's type is public, and a subscriber that meets it takes nothing more. Passed on at once and uncounted, such a
        // job would silence one replica after the other, without end.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        redis.AddIdle("job", TimeSpan.FromSeconds(40), deliveries: 3);
        var ingress = new ScriptedIngress(static _ => throw new DurableFlowInterruptedException("The application's own mistake."));
        var states = new SubscriberStates();

        await using (await RunningAsync(Worker(redis, clock, ingress, states: states)))
            await EventuallyAsync(() => states.All is [{ Condition: SubscriberCondition.Paused }], "the subscriber to take nothing more");

        Assert.Equal(["job"], ingress.Started);
        Assert.Equal(4, redis.DeliveriesOf("1-0"));
        Assert.Empty(redis.Free(TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task AnEntryThatAPeerMayHaveByNow_IsLeftAlone()
    {
        // No heartbeat has got through for half a minute, so a peer may run the second one by now. Given back, it would run once more.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock) { Before = RefuseWith(ConnectionLost(), "XCLAIM JUSTID", "XCLAIM RETRYCOUNT") };
        redis.Append("first", "same wait");
        redis.Append("second", "same wait");
        var busy = NewSignal();
        var ingress = new ScriptedIngress(_ => busy.Task);
        var subscriber = Responses(redis, clock, ingress);
        var readAt = clock.GetTimestamp();
        await subscriber.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => redis.Pending.Count == 2 && ingress.Started.Count == 1, "the second to wait for its turn");
        await DriveAsync(clock, () => clock.GetElapsedTime(readAt) > TimeSpan.FromSeconds(31));

        var stopping = subscriber.StopAsync(CancellationToken.None);
        busy.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["2-0"], redis.Pending);
        Assert.DoesNotContain(redis.Commands, static command => command.StartsWith("GIVE BACK", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false, 1_000)]
    [InlineData(true, 500)] // a quarter of the drain's two seconds, which it comes out of
    public async Task AReadWithoutAnAnswer_HoldsTheStopForAMomentAtMost(bool earlyAck, int milliseconds)
    {
        var clock = new VirtualTimeProvider();
        var asked = NewSignal();
        var redis = new RedisStreamModel(clock) { After = HoldBack("XREADGROUP", asked, NewSignal()) };
        redis.Append("job");
        var subscriber = Worker(redis, clock, new ScriptedIngress(static _ => Task.CompletedTask), options =>
        {
            if (earlyAck)
                options.UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(2));
        });
        await subscriber.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        var over = clock.GetUtcNow() + TimeSpan.FromMilliseconds(milliseconds);
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await DriveAsync(clock, () => stopping.IsCompleted, notPast: over);
        await stopping;
    }

    [Theory]
    [InlineData(false, 1_000)]
    [InlineData(true, 500)]
    public async Task AGiveBackWithoutAnAnswer_HoldsTheStopForAMomentAtMost(bool earlyAck, int milliseconds)
    {
        var clock = new VirtualTimeProvider();
        var (asked, answer) = (NewSignal(), NewSignal());
        var redis = new RedisStreamModel(clock)
        {
            Before = static (command, _) => command == "GIVE BACK" ? new TaskCompletionSource().Task : Task.CompletedTask,
            After = HoldBack("XREADGROUP", asked, answer)
        };
        for (var i = 0; i < 3; i++)
            redis.Append("job");
        var subscriber = Worker(redis, clock, new ScriptedIngress(static _ => Task.CompletedTask), options =>
        {
            if (earlyAck)
                options.UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(2));
        });
        await subscriber.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        // The first half of the time is what the read may take. The clock may have moved on by it before the entries go back.
        var over = clock.GetUtcNow() + 2 * TimeSpan.FromMilliseconds(milliseconds);
        var stopping = subscriber.StopAsync(CancellationToken.None);
        answer.SetResult();
        await DriveAsync(clock, () => stopping.IsCompleted, notPast: over);
        await stopping;
    }

    [Fact]
    public async Task WhatAReadTakesAtAStop_ComesOutOfTheDrain()
    {
        // Startup validation counts BackgroundDrainTimeout and nothing beside it. One job is stuck in the only worker.
        var clock = new VirtualTimeProvider();
        var (asked, stuck) = (NewSignal(), NewSignal());
        var reads = 0;
        var redis = new RedisStreamModel(clock)
        {
            After = (command, _) =>
            {
                if (command != "XREADGROUP" || Interlocked.Increment(ref reads) != 2)
                    return Task.CompletedTask;
                asked.SetResult();
                return new TaskCompletionSource().Task;
            }
        };
        redis.Append("job");
        var subscriber = Worker(redis, clock, new ScriptedIngress(_ => stuck.Task), static options => options.UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(8)));
        await subscriber.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        var stoppedAt = clock.GetTimestamp();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await DriveAsync(clock, () => stopping.IsCompleted);

        Assert.InRange(clock.GetElapsedTime(stoppedAt), TimeSpan.FromSeconds(6), TimeSpan.FromSeconds(8));
        stuck.SetResult();
        await stopping;
    }

    [Fact]
    public async Task ARedisThatRefusesToTakeEntriesBack_LeavesThemPending()
    {
        var clock = new VirtualTimeProvider();
        var (asked, answer) = (NewSignal(), NewSignal());
        var redis = new RedisStreamModel(clock)
        {
            Before = RefuseWith(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "ERR syntax error"), "GIVE BACK"),
            After = HoldBack("XREADGROUP", asked, answer)
        };
        redis.Append("job");
        var logs = new RecordingLogger<RedisWorkerSubscriber>();
        var subscriber = Worker(redis, clock, new ScriptedIngress(static _ => Task.CompletedTask), logger: logs);
        await subscriber.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        var stopping = subscriber.StopAsync(CancellationToken.None);
        answer.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["1-0"], redis.Pending);
        Assert.Contains(logs.Lines, static line => line.Level is LogLevel.Debug && line.Failure is RedisServerException && line.Text.Contains("could not be given back", StringComparison.Ordinal));
        Assert.DoesNotContain(logs.Lines, static line => line.Level >= LogLevel.Warning);
    }

    [Fact]
    public async Task OnceAnEntryHasGoneBack_NothingMoreIsSentForIt()
    {
        // The loop may correct the counts of all entries in hand just then. The command would take the entry back.
        var sent = new ConcurrentQueue<string>();
        var entry = new RedisEntryInHand(3, (count, _) =>
        {
            sent.Enqueue($"claim with {count}");
            return Task.CompletedTask;
        }, new VirtualTimeProvider());
        entry.WaitsForItsTurn();
        Assert.True(entry.NeedsCorrection);

        await entry.GoesBackAsync(count =>
        {
            sent.Enqueue($"back with {count}");
            return Task.CompletedTask;
        }, CancellationToken.None);
        await entry.CorrectAsync();
        await entry.RefreshAsync(CancellationToken.None);
        await entry.EndsAsync(counts: true);

        Assert.Equal(["back with 2"], sent);
    }

    [Fact]
    public async Task TheCommandThatGivesEntriesBack_IsSentAsRedisWantsIt()
    {
        object[]? sent = null;
        var database = new Mock<IDatabase>();
        database.Setup(d => d.ExecuteAsync("XCLAIM", It.IsAny<object[]>()))
            .Callback<string, object[]>((_, args) => sent = args)
            .ReturnsAsync(RedisResult.Create([(RedisValue)"1-0", (RedisValue)"2-0"]));
        IRedisStreamDatabase adapter = new RedisStreamDatabaseAdapter(database.Object, TimeSpan.FromSeconds(10));

        var back = await adapter.StreamGiveBackAsync("stream", "group", "nobody", ["1-0", "2-0"], TimeSpan.FromSeconds(90), 2, CancellationToken.None);

        Assert.Equal(["1-0", "2-0"], back);
        Assert.IsType<RedisKey>(sent![0]); // what a cluster client finds the node by
        Assert.Equal("stream group nobody 0 1-0 2-0 IDLE 90000 RETRYCOUNT 2 JUSTID", string.Join(' ', sent));
    }

    // ---------------------------------------------------------------- helpers

    private sealed class StepAtWork
    {
        public TaskCompletionSource Begun { get; } = NewSignal();

        public TaskCompletionSource Ends { get; } = NewSignal();
    }

    private sealed class StepAndTimerFlow(StepAtWork step) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            await flow.StepAsync("charge", () =>
            {
                step.Begun.TrySetResult();
                return step.Ends.Task;
            });
            await flow.DelayAsync("grace period", TimeSpan.FromHours(1));
        }
    }

    /// <summary>The producer's side of the transport, as far as the model needs it.</summary>
    private sealed class ToTheStream(RedisStreamModel redis) : IWorkerTransport
    {
        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            redis.Append(AsyncResponseJson.Serialize(job), job.CorrelationId ?? "corr");
            return Task.CompletedTask;
        }
    }

    /// <summary>For <see cref="RedisStreamModel.After"/>: the command has taken effect, and its reply comes only once <paramref name="answer"/> is set.</summary>
    private static Func<string, string?, Task> HoldBack(string command, TaskCompletionSource asked, TaskCompletionSource answer)
        => (name, _) =>
        {
            if (name != command)
                return Task.CompletedTask;

            asked.TrySetResult();
            return answer.Task;
        };

    /// <summary>The process has taken its own consumer out of the group, which it does only while no entry is pending under that name.</summary>
    private static void AssertRetired(RedisStreamModel redis)
    {
        Assert.Contains("XGROUP DELCONSUMER", redis.Commands);
        Assert.DoesNotContain(redis.Consumers, static consumer => consumer.EndsWith("-worker", StringComparison.Ordinal) || consumer.EndsWith("-responseingress", StringComparison.Ordinal));
    }
}
