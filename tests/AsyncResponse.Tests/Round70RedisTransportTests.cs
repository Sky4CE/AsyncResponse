using AsyncResponse.Testing;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis Streams transport: a job that only waits lets the next one run and keeps its entry, responses to
/// different waits are handled side by side, a finished job is settled whatever one round trip does, and a stop
/// names every job that it leaves behind.
/// </summary>
public sealed class Round70RedisTransportTests
{
    private const string PayloadField = "payload";
    private const string CorrelationField = "correlationId";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- places

    [Fact]
    public async Task AJobThatOnlyWaits_LetsTheNextOneRun_AndKeepsItsEntry()
    {
        var stream = new StreamModel();
        var waiting = stream.Append("waits");
        stream.Append("runs");
        var answer = NewSignal();
        var ran = NewSignal();
        var ingress = new ScriptedIngress(async (payload, _) =>
        {
            if (payload == "waits")
                await WaitWithoutAPlaceAsync(answer.Task);
            else
                ran.SetResult();
        });

        await using var host = await RunningAsync(Worker(stream, ingress));

        await EventuallyAsync(() => ran.Task.IsCompleted, "the next job to run");
        Assert.Contains(waiting, stream.Pending); // what wakes the run up again if this process dies now
        answer.SetResult();
        await EventuallyAsync(() => stream.Pending.Count == 0, "both jobs to be settled");
        Assert.Equal(["waits", "runs"], ingress.Started);
    }

    [Fact]
    public async Task AResponseWhoseWaiterIsBusy_HoldsUpOnlyTheOnesForTheSameWait()
    {
        var stream = new StreamModel();
        stream.Append("a1", "a");
        stream.Append("a2", "a");
        stream.Append("b1", "b");
        var busy = NewSignal();
        var ended = new ConcurrentQueue<string>();
        var ingress = new ScriptedIngress(async (payload, _) =>
        {
            if (payload == "a1")
                await busy.Task;
            ended.Enqueue(payload);
        });

        await using var host = await RunningAsync(Responses(stream, ingress));

        await EventuallyAsync(() => ended.Contains("b1"), "the response to the other wait");
        Assert.DoesNotContain("a2", ingress.Started);
        busy.SetResult();
        await EventuallyAsync(() => stream.Pending.Count == 0, "all three to be settled");
        Assert.Equal(["b1", "a1", "a2"], ended);
    }

    [Fact]
    public async Task NoMoreJobsRunAtOnceThanMaxConcurrencySays()
    {
        var stream = new StreamModel();
        for (var i = 1; i <= 3; i++)
            stream.Append($"job {i}");
        var end = NewSignal();
        var ingress = new ScriptedIngress((_, _) => end.Task);

        await using var host = await RunningAsync(Worker(stream, ingress, options => options.MaxConcurrency = 2));

        await EventuallyAsync(() => ingress.Started.Count == 2, "two jobs to run beside each other");
        Assert.Equal(["1-0", "2-0"], stream.Pending); // the third is nobody's yet, so any host may take it
        end.SetResult();
        await EventuallyAsync(() => stream.Length == 0, "all three to be settled");
        Assert.Equal(["job 1", "job 2", "job 3"], ingress.Started.Order());
    }

    [Fact]
    public async Task PastMaxWaitingJobs_TheQueueGoesOn_AndTheLogSaysSo()
    {
        var stream = new StreamModel();
        stream.Append("waits");
        stream.Append("waits too");
        stream.Append("runs");
        var answers = new Dictionary<string, TaskCompletionSource> { ["waits"] = NewSignal(), ["waits too"] = NewSignal() };
        var ingress = new ScriptedIngress((payload, _) => answers.TryGetValue(payload, out var answer) ? WaitWithoutAPlaceAsync(answer.Task) : Task.CompletedTask);
        var logs = new LeveledLogger<RedisWorkerSubscriber>();

        await using var host = await RunningAsync(Worker(stream, ingress, options => options.MaxWaitingJobs = 1, logs));

        // What the two wait for may be this very job.
        await EventuallyAsync(() => stream.Length == 2 && ingress.Started.Contains("runs"), "the job behind them to run");
        await EventuallyAsync(() => logs.Lines.Any(static line => line.Message.Contains("MaxWaitingJobs", StringComparison.Ordinal)), "the warning");
        Assert.Equal(LogLevel.Warning, Assert.Single(logs.Lines, static line => line.Message.Contains("MaxWaitingJobs", StringComparison.Ordinal)).Level);
        Assert.Equal(["1-0", "2-0"], stream.Pending);
        foreach (var answer in answers.Values)
            answer.SetResult();
        await EventuallyAsync(() => stream.Length == 0, "all three to be settled");
    }

    [Fact]
    public void ThePlacesOfASubscriber_AreChecked_AndDefaultToOneJobAndSixteenResponses()
    {
        var options = new RedisAsyncResponseTransportOptions();
        Assert.Equal((1, 256), (options.WorkerSubscriber.MaxConcurrency, options.WorkerSubscriber.MaxWaitingJobs));
        Assert.Equal((16, 256), (options.ResponseSubscriber.MaxConcurrency, options.ResponseSubscriber.MaxWaitingJobs));

        options.WorkerSubscriber.MaxConcurrency = 0;
        Assert.Contains("WorkerSubscriber.MaxConcurrency must be at least 1", Refused(options.WorkerSubscriber, RedisSubscriberRole.Worker), StringComparison.Ordinal);
        options.WorkerSubscriber.MaxConcurrency = 1;
        options.WorkerSubscriber.MaxWaitingJobs = -1;
        Assert.Contains("WorkerSubscriber.MaxWaitingJobs cannot be negative", Refused(options.WorkerSubscriber, RedisSubscriberRole.Worker), StringComparison.Ordinal);
        options.WorkerSubscriber.MaxWaitingJobs = 0;
        RedisMessageDispatcher.ValidateOptions(options, options.WorkerSubscriber, RedisSubscriberRole.Worker);

        string Refused(RedisSubscriberOptions subscriber, RedisSubscriberRole role)
            => Assert.Throws<InvalidOperationException>(() => RedisMessageDispatcher.ValidateOptions(options, subscriber, role)).Message;
    }

    // ---------------------------------------------------------------- attempts

    [Fact]
    public async Task AJobThatKillsItsProcess_IsBuried_AndTheFlowsThatWaitBesideItAreNot()
    {
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        string[] waiting = [redis.Append("waits"), redis.Append("waits"), redis.Append("waits")];
        var killer = redis.Append("kills its process");
        var never = NewSignal();

        var deaths = await LiveUntilADeadLetterAsync(redis, clock, async (payload, die) =>
        {
            if (payload == "waits")
                await WaitWithoutAPlaceAsync(never.Task);
            else
                await die();
        });

        Assert.Equal(5, deaths);
        Assert.Equal([killer], redis.DeadLetters.Select(static copy => copy["messageId"]));
        await EventuallyAsync(() => !redis.Pending.Contains(killer), "the entry of the buried job to be settled");
        Assert.Equal(waiting, redis.Pending);
    }

    [Fact]
    public async Task AFlowThatKillsItsProcessAfterAWait_IsBuriedLikeAnyOtherJob()
    {
        // The end of the wait is in its ledger, so the next delivery comes to the same code without a wait.
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        var flow = redis.Append("flow");
        var answered = false;

        var deaths = await LiveUntilADeadLetterAsync(redis, clock, async (_, die) =>
        {
            if (!answered)
                await WaitWithoutAPlaceAsync(MinutePassesAsync(clock));
            answered = true;
            await die();
        });

        Assert.InRange(deaths, 5, 6);
        Assert.Equal([flow], redis.DeadLetters.Select(static copy => copy["messageId"]));
    }

    [Fact]
    public async Task AFlowThatWaitsForItsLeaseAndThenKillsItsProcess_IsBuriedLikeAnyOtherJob()
    {
        // The process that has died still holds the lease of the run, so every delivery waits first. That wait is in
        // no ledger.
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        var flow = redis.Append("flow");

        var deaths = await LiveUntilADeadLetterAsync(redis, clock, async (_, die) =>
        {
            await WaitWithoutAPlaceAsync(MinutePassesAsync(clock));
            await die();
        });

        Assert.InRange(deaths, 5, 6);
        Assert.Equal([flow], redis.DeadLetters.Select(static copy => copy["messageId"]));
    }

    [Fact]
    public async Task AWakeUpWhoseRunIsAliveOnTheSameJob_IsLookedAtAgain_AndUsesUpNoAttempt()
    {
        // Redis was away for longer than an entry is kept, and has handed out the job of a run that goes on elsewhere.
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        var wakeUp = redis.Append("wake-up");
        var goesOn = true;
        var ingress = new ScriptedIngress((_, _) => goesOn
            ? Task.FromException(new DurableFlowLeaseContendedException("run", "its lease is renewed by this very job") { IsHeldByOwnJob = true })
            : Task.CompletedTask);
        var logs = new LeveledLogger<RedisWorkerSubscriber>();
        var subscriber = Worker(redis, ingress, options => options.MaxDeliveryAttempts = 2, logs);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        for (var look = 1; look <= 5; look++)
        {
            await EventuallyAsync(() => ingress.Started.Count == look, $"look {look}");
            if (look == 5)
                break;
            await EventuallyAsync(() => redis.DeliveriesOf(wakeUp) == 0, "the attempt to be given back");
            clock.Advance(TimeSpan.FromSeconds(31));
        }

        Assert.Empty(redis.DeadLetters);
        Assert.Equal([wakeUp], redis.Pending);
        Assert.DoesNotContain(logs.Lines, static line => line.Level >= LogLevel.Error);
        goesOn = false;
        await EventuallyAsync(() => redis.DeliveriesOf(wakeUp) <= 1, "the last look to end");
        clock.Advance(TimeSpan.FromSeconds(31));
        await EventuallyAsync(() => redis.Pending.Count == 0, "the wake-up to be settled once its run has ended");
        Assert.Empty(redis.DeadLetters);
    }

    [Fact]
    public async Task AJobThatWaits_IsOutOfTheCountAfterASecond_AndBackInBeforeItGoesOn()
    {
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        var flow = redis.Append("flow");
        var answer = NewSignal();
        var goesOnWith = NewSignal<int>();
        var ingress = new ScriptedIngress(async (_, _) =>
        {
            await WaitWithoutAPlaceAsync(answer.Task);
            goesOnWith.SetResult(redis.DeliveriesOf(flow));
        });
        var subscriber = Worker(redis, ingress);
        subscriber.Clock = clock;
        var startedAt = clock.GetTimestamp();

        await using var host = await RunningAsync(subscriber);
        await ShortWaitIsOverAsync(clock);
        await EventuallyAsync(() => redis.DeliveriesOf(flow) == 0, "the delivery to be taken out");

        Assert.Equal(TimeSpan.FromSeconds(1), clock.GetElapsedTime(startedAt));
        answer.SetResult();
        Assert.Equal(1, await goesOnWith.Task.WaitAsync(HangGuard));
        await EventuallyAsync(() => redis.Pending.Count == 0, "the job to be settled");
    }

    [Fact]
    public async Task AWaitOfLessThanASecond_CostsNoCommand()
    {
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        redis.Append("flow");
        var answers = new[] { NewSignal(), NewSignal() };
        var waits = 0;
        var ingress = new ScriptedIngress(async (_, _) =>
        {
            foreach (var answer in answers)
            {
                Interlocked.Increment(ref waits);
                await WaitWithoutAPlaceAsync(answer.Task);
            }
        });
        var subscriber = Worker(redis, ingress);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        for (var i = 0; i < answers.Length; i++)
        {
            await EventuallyAsync(() => Volatile.Read(ref waits) == i + 1, "the wait to begin");
            clock.Advance(RedisEntryInHand.ShortWait - TimeSpan.FromMilliseconds(1));
            answers[i].SetResult();
        }

        await EventuallyAsync(() => redis.Pending.Count == 0, "the job to be settled");
        Assert.DoesNotContain(redis.Commands, static command => command.StartsWith("XCLAIM", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ARefreshThatIsStillOnItsWay_CannotTakeTheDeliveryOutAgain()
    {
        // It was sent while the job was waiting, and Redis answers after the job has its place back.
        var written = new ConcurrentQueue<int?>();
        var sent = NewSignal();
        var answered = NewSignal();
        var entry = new RedisEntryInHand(3, async (count, _) =>
        {
            if (count == 2)
            {
                sent.SetResult();
                await answered.Task;
            }

            written.Enqueue(count);
        }, new VirtualTimeProvider());
        var slots = new DeliverySlots(places: 1, waitingLimit: 1);
        var over = NewSignal();
        var goesOnWith = Array.Empty<int?>();
        await slots.RunAsync(async () =>
        {
            var slot = DeliverySlot.Current!;
            await DeliverySlot.TakeTurnAsync();
            await entry.StartsAsync(slot);
            slot.Leave();
            await over.Task;
            await slot.ReturnAsync(CancellationToken.None);
            goesOnWith = [.. written];
        });

        var refresh = entry.RefreshAsync(CancellationToken.None);
        await sent.Task.WaitAsync(HangGuard);
        over.SetResult();
        Assert.Empty(written);
        answered.SetResult();
        await refresh.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);

        Assert.Equal([2, 3], goesOnWith);
    }

    [Fact]
    public async Task AnEntryThatWaitsForItsFirstTurn_UsesUpNoAttemptEither()
    {
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        var slow = redis.Append("slow", "same wait");
        var behind = redis.Append("behind", "same wait");
        var end = NewSignal();
        var startsWith = NewSignal<int>();
        var ingress = new ScriptedIngress(async (payload, _) =>
        {
            if (payload == "slow")
                await end.Task;
            else
                startsWith.SetResult(redis.DeliveriesOf(behind));
        });
        var subscriber = Responses(redis, ingress);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await EventuallyAsync(() => redis.Pending.Count == 2, "both to be taken");
        await ShortWaitIsOverAsync(clock);
        await EventuallyAsync(() => redis.DeliveriesOf(behind) == 0, "the delivery to be taken out");

        Assert.Equal(1, redis.DeliveriesOf(slow));
        end.SetResult();
        Assert.Equal(1, await startsWith.Task.WaitAsync(HangGuard));
    }

    [Fact]
    public async Task AJobThatFailsInTheMiddleOfAWait_HasUsedUpAnAttempt()
    {
        var clock = new VirtualTimeProvider();
        var redis = new StreamModel(clock);
        var flow = redis.Append("flow");
        var lost = NewSignal();
        var ingress = new ScriptedIngress(async (_, _) =>
        {
            DeliverySlot.Current!.Leave();
            await lost.Task;
            throw new InvalidOperationException("its lease is lost");
        });
        var subscriber = Worker(redis, ingress);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await ShortWaitIsOverAsync(clock);
        await EventuallyAsync(() => redis.DeliveriesOf(flow) == 0, "the delivery to be taken out");
        lost.SetResult();

        await EventuallyAsync(() => redis.DeliveriesOf(flow) == 1, "the failure to count");
    }

    [Fact]
    public async Task ARedisThatDoesNotTakeTheCount_StillLeavesTheEntryHere()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock)
        {
            Before = static (command, _, _) => command == "XCLAIM RETRYCOUNT"
                ? Task.FromException(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "ERR syntax error"))
                : Task.CompletedTask
        };
        stream.Append("waits");
        var answer = NewSignal();
        var ingress = new ScriptedIngress((_, _) => WaitWithoutAPlaceAsync(answer.Task));
        var logs = new LeveledLogger<RedisWorkerSubscriber>();
        var subscriber = Worker(stream, ingress, logger: logs);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await ShortWaitIsOverAsync(clock);
        await DriveAsync(clock, () => stream.Commands.Count(static command => command == "XCLAIM JUSTID 1-0") >= 5);

        Assert.InRange(stream.LongestIdle, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(12)); // the clock may be ahead of a busy machine
        Assert.Contains("RETRYCOUNT", Assert.Single(logs.Lines, static line => line.Level is LogLevel.Warning).Message, StringComparison.Ordinal);
        answer.SetResult();
        await EventuallyAsync(() => stream.Pending.Count == 0, "the job to be settled");
    }

    [Fact]
    public async Task TheClaimThatSetsTheCount_IsSentAsRedisWantsIt()
    {
        object[]? sent = null;
        var database = new Mock<IDatabase>();
        database.Setup(d => d.ExecuteAsync("XCLAIM", It.IsAny<object[]>()))
            .Callback<string, object[]>((_, args) => sent = args)
            .ReturnsAsync(RedisResult.Create([(RedisValue)"1-0"]));
        var adapter = new RedisStreamDatabaseAdapter(database.Object, TimeSpan.FromSeconds(10));

        var claimed = await adapter.StreamClaimIdsOnlyAsync("stream", "group", "consumer", 0, ["1-0"], 4, CancellationToken.None);

        Assert.Equal(["1-0"], claimed);
        Assert.IsType<RedisKey>(sent![0]); // what a cluster client finds the node by
        Assert.Equal("stream group consumer 0 1-0 RETRYCOUNT 4 JUSTID", string.Join(' ', sent));
    }

    // ---------------------------------------------------------------- settlements

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OneAcknowledgementThatDoesNotGetThrough_NeitherRepeatsNorBuriesAFinishedJob(bool earlyAck)
    {
        var stream = new StreamModel();
        stream.Append("job");
        stream.Before = FailTheFirst("XACK+XDEL", ConnectionLost());
        var ingress = new ScriptedIngress((_, _) => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(stream, ingress, options =>
        {
            options.MaxDeliveryAttempts = 1; // the next delivery would be one too many
            options.PendingMessageMinIdleTime = TimeSpan.FromSeconds(2);
            if (earlyAck)
                options.UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(5));
        }));

        await EventuallyAsync(() => ingress.Started.Count > 0 && stream.Pending.Count == 0, "the job to be settled");
        Assert.Empty(stream.DeadLetters);
        Assert.Equal(["job"], ingress.Started);
    }

    [Fact]
    public async Task AnAcknowledgementAfterADeadLetterCopy_IsRepeated_AndTheCopyIsNot()
    {
        var stream = new StreamModel();
        stream.Append("poison");
        stream.Before = FailTheFirst("XACK+XDEL", ConnectionLost());
        var ingress = new ScriptedIngress((_, _) => throw new InvalidOperationException("never works"));

        await using var host = await RunningAsync(Worker(stream, ingress, options =>
        {
            options.MaxDeliveryAttempts = 1;
            options.PendingMessageMinIdleTime = TimeSpan.FromSeconds(2);
        }));

        await EventuallyAsync(() => stream.DeadLetters.Count > 0 && stream.Pending.Count == 0, "the entry to be settled");
        Assert.Equal("handler_failed_max_attempts", Assert.Single(stream.DeadLetters)["reason"]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AConsumerThatMayNotRunScripts_SettlesItsJobs(bool earlyAck)
    {
        var stream = new StreamModel();
        stream.Append("first");
        stream.Append("second");
        stream.Before = (command, _, _) => command == "XACK+XDEL"
            ? Task.FromException(NotPermitted("evalsha"))
            : Task.CompletedTask;
        var ingress = new ScriptedIngress((_, _) => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(stream, ingress, options =>
        {
            options.PendingMessageMinIdleTime = TimeSpan.FromSeconds(2);
            if (earlyAck)
                options.UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(5));
        }));

        await EventuallyAsync(() => ingress.Started.Count >= 2 && stream.Pending.Count == 0, "the jobs to be settled without a script");
        Assert.Equal(["first", "second"], ingress.Started);
        await EventuallyAsync(() => stream.Length == 0, "the settled entries to make room");
        Assert.Empty(stream.DeadLetters);
    }

    [Fact]
    public async Task AConsumerThatMayNotDeleteEither_StillSettlesItsJobs_AndSaysWhatThatLeadsTo()
    {
        var stream = new StreamModel();
        stream.Append("job");
        stream.Append("another");
        stream.Before = (command, _, _) => command is "XACK+XDEL" or "XDEL" ? Task.FromException(NotPermitted(command)) : Task.CompletedTask;
        var ingress = new ScriptedIngress((_, _) => Task.CompletedTask);
        var logs = new LeveledLogger<RedisWorkerSubscriber>();
        var subscriber = Worker(stream, ingress, logger: logs);

        await subscriber.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => stream.Commands.Contains("XACK 2-0"), "the jobs to be settled");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard); // waits for whatever the settlement still does

        Assert.Empty(stream.Pending);
        Assert.Equal(2, stream.Length); // they keep their room until a publish trims them
        Assert.Equal(
            ["XACK+XDEL 1-0", "XACK 1-0", "XDEL 1-0", "XACK 2-0"],
            stream.Commands.Where(static command => command.EndsWith("-0", StringComparison.Ordinal)));
        Assert.DoesNotContain(logs.Lines, static line => line.Message.StartsWith("Failed to ACK", StringComparison.Ordinal));
        Assert.Contains("Allow XDEL", Assert.Single(logs.Lines, static line => line.Level is LogLevel.Warning).Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AScriptThatWasRefused_IsLeftOutForAWhile_AndTriedAgainThen()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock)
        {
            Before = static (command, _, _) => command == "XACK+XDEL" ? Task.FromException(NotPermitted(command)) : Task.CompletedTask
        };
        var logs = new LeveledLogger<RedisWorkerSubscriber>();
        await using var dispatcher = Dispatcher(stream, static (_, _) => Task.CompletedTask, new RedisSubscriberOptions(), logs, clock);

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery("2-0"), CancellationToken.None);
        clock.Advance(TimeSpan.FromMinutes(5));
        await dispatcher.HandleAsync(Delivery("3-0"), CancellationToken.None);

        Assert.Equal(["XACK+XDEL 1-0", "XACK 1-0", "XDEL 1-0", "XACK 2-0", "XDEL 2-0", "XACK+XDEL 3-0", "XACK 3-0", "XDEL 3-0"], stream.Commands);
        Assert.Equal(LogLevel.Information, Assert.Single(logs.Lines, static line => line.Message.Contains("refused the script", StringComparison.Ordinal)).Level);
    }

    [Fact]
    public async Task AnAcknowledgementThatNeverGetsThrough_IsGivenUpWhenTheEntryIsFreeForOthers()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock)
        {
            Before = static (command, _, _) => command == "XACK+XDEL" ? Task.FromException(ConnectionLost()) : Task.CompletedTask
        };
        var logs = new LeveledLogger<RedisWorkerSubscriber>();
        await using var dispatcher = Dispatcher(stream, static (_, _) => Task.CompletedTask, new RedisSubscriberOptions(), logs, clock);
        var started = clock.GetTimestamp();

        var handled = dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await DriveAsync(clock, () => handled.IsCompleted);

        Assert.Equal(RedisDispatchOutcome.Processed, await handled);
        Assert.InRange(clock.GetElapsedTime(started), TimeSpan.FromSeconds(28), TimeSpan.FromSeconds(30));
        Assert.Single(logs.Lines, static line => line.Message.StartsWith("Acknowledging Redis message 1-0 on worker has been failing for", StringComparison.Ordinal));
        Assert.Single(logs.Lines, static line => line.Message.StartsWith("Failed to ACK Redis message 1-0 on worker", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false, 5)]
    [InlineData(true, 2)] // a quarter of the drain's eight seconds, which it comes out of
    public async Task AtAStop_AnAcknowledgementWithoutAnAnswer_IsNotWaitedForLong(bool earlyAck, int seconds)
    {
        var clock = new VirtualTimeProvider();
        var asked = NewSignal();
        var stream = new StreamModel(clock)
        {
            Before = (command, _, _) =>
            {
                if (command != "XACK+XDEL")
                    return Task.CompletedTask;
                asked.TrySetResult();
                return new TaskCompletionSource().Task;
            }
        };
        var options = earlyAck ? new RedisSubscriberOptions().UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(8)) : new RedisSubscriberOptions();
        using var stop = new CancellationTokenSource();
        await using var dispatcher = Dispatcher(stream, static (_, _) => Task.CompletedTask, options, clock: clock, stopping: stop.Token);
        var handled = dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        var stoppedAt = clock.GetTimestamp();
        await stop.CancelAsync();
        await DriveAsync(clock, () => handled.IsCompleted);

        Assert.InRange(clock.GetElapsedTime(stoppedAt), TimeSpan.Zero, TimeSpan.FromSeconds(seconds));
        await handled;
    }

    [Fact]
    public async Task WhatAnAcknowledgementTakesAtAStop_ComesOutOfTheDrain()
    {
        // Startup validation counts BackgroundDrainTimeout and nothing beside it.
        var clock = new VirtualTimeProvider();
        var asked = NewSignal();
        var stream = new StreamModel(clock)
        {
            Before = (command, id, token) =>
            {
                if (command != "XACK+XDEL" || id != "2-0")
                    return Task.CompletedTask;
                asked.TrySetResult();
                return Task.Delay(Timeout.InfiniteTimeSpan, token);
            }
        };
        var stuck = NewSignal();
        var options = new RedisSubscriberOptions().UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(20));
        using var stop = new CancellationTokenSource();
        var dispatcher = Dispatcher(stream, (_, _) => stuck.Task, options, clock: clock, stopping: stop.Token);
        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        var second = dispatcher.HandleAsync(Delivery("2-0"), CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        var stoppedAt = clock.GetTimestamp();
        await stop.CancelAsync();
        await DriveAsync(clock, () => second.IsCompleted);
        var disposal = dispatcher.DisposeAsync().AsTask();
        await DriveAsync(clock, () => disposal.IsCompleted);

        Assert.InRange(clock.GetElapsedTime(stoppedAt), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(20));
        stuck.SetResult();
    }

    // ---------------------------------------------------------------- the hold on an entry

    [Fact]
    public async Task AHeartbeatThatFails_IsRepeatedBeforeTheEntryIsFreeForOthers()
    {
        // Redis is away for twenty seconds, and each beat takes the client's five seconds to fail.
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock);
        stream.Append("long job");
        var beats = new ConcurrentQueue<TimeSpan>();
        var readAt = clock.GetTimestamp();
        stream.Before = async (command, _, token) =>
        {
            if (command != "XCLAIM JUSTID")
                return;

            beats.Enqueue(clock.GetElapsedTime(readAt));
            if (beats.Count <= 2)
            {
                await Task.Delay(TimeSpan.FromSeconds(5), clock, token);
                throw new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent);
            }
        };
        var end = NewSignal();
        var ingress = new ScriptedIngress((_, _) => end.Task);
        var subscriber = Worker(stream, ingress); // free for others after 30 s
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await EventuallyAsync(() => ingress.Started.Count == 1, "the job to run");
        await DriveAsync(clock, () => beats.Count >= 3);

        Assert.InRange(beats.ElementAt(2), TimeSpan.Zero, TimeSpan.FromSeconds(29));
        end.SetResult();
    }

    [Fact]
    public async Task OnceTheHoldHasLapsed_TheHeartbeatIsBackAsSoonAsRedisIs()
    {
        // Redis is away for longer than an entry is kept. Whoever is there first afterwards has it.
        var backAfter = TimeSpan.FromSeconds(33);
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock);
        stream.Append("long job");
        var beats = new ConcurrentQueue<TimeSpan>();
        var readAt = clock.GetTimestamp();
        stream.Before = (command, _, _) =>
        {
            if (command != "XCLAIM JUSTID")
                return Task.CompletedTask;

            beats.Enqueue(clock.GetElapsedTime(readAt));
            return beats.Last() < backAfter ? Task.FromException(ConnectionLost()) : Task.CompletedTask;
        };
        var end = NewSignal();
        var ingress = new ScriptedIngress((_, _) => end.Task);
        var subscriber = Worker(stream, ingress);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await EventuallyAsync(() => ingress.Started.Count == 1, "the job to run");
        await DriveAsync(clock, () => !beats.IsEmpty && beats.Last() >= backAfter);

        Assert.InRange(beats.Last(), backAfter, backAfter + TimeSpan.FromSeconds(2));
        end.SetResult();
    }

    [Fact]
    public async Task AnEntryWhoseJobOnlyWaits_IsKeptFromOthersForAsLongAsThatLasts()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock);
        stream.Append("waits");
        var answer = NewSignal();
        var ingress = new ScriptedIngress((_, _) => WaitWithoutAPlaceAsync(answer.Task));
        var subscriber = Worker(stream, ingress); // free for others after 30 s
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await EventuallyAsync(() => ingress.Started.Count == 1, "the job to run");
        await DriveAsync(clock, () => stream.Commands.Count(static command => command == "XCLAIM JUSTID 1-0") >= 30); // five minutes

        Assert.InRange(stream.LongestIdle, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(12)); // the clock may be ahead of a busy machine
        answer.SetResult();
        await EventuallyAsync(() => stream.Pending.Count == 0, "the job to be settled");
    }

    [Fact]
    public async Task AnEntryStillInHand_IsNotTakenAgain_HoweverOldItLooks()
    {
        // The heartbeats do not get through, and the listing of old entries does.
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock);
        stream.Append("waits");
        var readAt = clock.GetTimestamp();
        var listed = 0;
        stream.Before = (command, id, _) =>
        {
            if (command == "XCLAIM JUSTID")
                return Task.FromException(ConnectionLost());
            if (command == "XPENDING" && id is null && clock.GetElapsedTime(readAt) > TimeSpan.FromSeconds(30))
                Interlocked.Increment(ref listed);
            return Task.CompletedTask;
        };
        var answer = NewSignal();
        var ingress = new ScriptedIngress((_, _) => WaitWithoutAPlaceAsync(answer.Task));
        var subscriber = Worker(stream, ingress);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await EventuallyAsync(() => ingress.Started.Count == 1, "the job to run");
        await DriveAsync(clock, () => Volatile.Read(ref listed) >= 3);

        Assert.DoesNotContain("XCLAIM 1-0", stream.Commands);
        Assert.Equal(["waits"], ingress.Started);
        answer.SetResult();
        await EventuallyAsync(() => stream.Pending.Count == 0, "the job to be settled");
    }

    [Fact]
    public async Task AnOutage_IsOneWarning_HoweverManyEntriesAreInHand()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock);
        for (var i = 0; i < 5; i++)
            stream.Append("waits");
        var failed = 0;
        stream.Before = (command, _, _) =>
        {
            if (command != "XCLAIM JUSTID")
                return Task.CompletedTask;
            Interlocked.Increment(ref failed);
            return Task.FromException(ConnectionLost());
        };
        var answer = NewSignal();
        var ingress = new ScriptedIngress((_, _) => WaitWithoutAPlaceAsync(answer.Task));
        var logs = new LeveledLogger<RedisWorkerSubscriber>();
        var subscriber = Worker(stream, ingress, logger: logs);
        subscriber.Clock = clock;

        await using var host = await RunningAsync(subscriber);
        await EventuallyAsync(() => ingress.Started.Count == 5, "all of them to run and wait");
        await DriveAsync(clock, () => Volatile.Read(ref failed) >= 20);

        Assert.Single(logs.Lines, static line => line.Level is LogLevel.Warning && line.Message.StartsWith("Failed to refresh the pending idle time", StringComparison.Ordinal));
        answer.SetResult();
    }

    // ---------------------------------------------------------------- a stop

    [Fact]
    public async Task AnEntryThatHasNotStartedWhenTheHostStops_IsLeftToAPeer()
    {
        var stream = new StreamModel();
        stream.Append("first", "same wait");
        stream.Append("second", "same wait");
        var busy = NewSignal();
        var ingress = new ScriptedIngress((_, _) => busy.Task);
        var subscriber = Responses(stream, ingress);
        await subscriber.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => stream.Pending.Count == 2 && ingress.Started.Count == 1, "the second to wait for its turn");

        var stopping = subscriber.StopAsync(CancellationToken.None);
        busy.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["first"], ingress.Started);
        Assert.Equal(["2-0"], stream.Pending);
    }

    [Fact]
    public async Task AStop_WaitsForTheJobsThatWait_BeforeItGivesItsConsumerUp()
    {
        var stream = new StreamModel();
        stream.Append("waits");
        var answer = NewSignal();
        var ingress = new ScriptedIngress((_, _) => WaitWithoutAPlaceAsync(answer.Task));
        var subscriber = Worker(stream, ingress);
        await subscriber.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => ingress.Started.Count == 1, "the job to run");

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await Task.WhenAny(stopping, Task.Delay(TimeSpan.FromMilliseconds(250))); // that nothing happens can only be sampled
        Assert.False(stopping.IsCompleted);
        Assert.DoesNotContain("XGROUP DELCONSUMER", stream.Commands);
        answer.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Empty(stream.Pending);
        Assert.Equal(["XACK+XDEL 1-0", "XGROUP DELCONSUMER"], stream.Commands.Where(static command => !command.StartsWith("XGROUP CREATE", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task AStopWhileRedisDoesNotAnswer_ReportsEveryJobItLeavesBehind()
    {
        // One job is stuck in the only worker and ten are behind it, all of them acknowledged.
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock) { Before = NoAnswerTo("XADD") };
        var stuck = NewSignal();
        var reported = new ConcurrentQueue<string>();
        var dispatcher = (QueuedRedisMessageDispatcher)Dispatcher(stream, (_, _) => stuck.Task, EarlyAck(reported), clock: clock);
        for (var i = 0; i <= 10; i++)
            await dispatcher.HandleAsync(Delivery($"{i}-0"), CancellationToken.None);
        await EventuallyAsync(() => dispatcher.RunningCount == 1, "the first job to run");

        var started = clock.GetTimestamp();
        var disposal = dispatcher.DisposeAsync().AsTask();
        await RunOutOfTimeForHandlersAsync(clock);
        await EventuallyAsync(() => CopiesTried(stream) == 1, "the stop to try a copy");
        await DriveAsync(clock, () => disposal.IsCompleted);

        await EventuallyAsync(() => reported.Count >= 10, "the reports");
        Assert.Equal(Enumerable.Range(1, 10).Select(static i => $"{i}-0"), reported);
        Assert.Equal(1, CopiesTried(stream)); // one refusal is enough
        Assert.InRange(clock.GetElapsedTime(started), TimeSpan.Zero, TimeSpan.FromSeconds(20));
        stuck.SetResult();
    }

    [Fact]
    public async Task AtAStop_ACopyThatRedisCannotTakeYet_IsRepeated_AndCostsNoOtherJobItsCopy()
    {
        // The first three tries meet a Redis that is still starting.
        var clock = new VirtualTimeProvider();
        var tries = 0;
        var stream = new StreamModel(clock)
        {
            Before = (command, _, _) => command == "XADD" && Interlocked.Increment(ref tries) <= 3
                ? Task.FromException(new RedisServerException(RedisErrorKind.Loading, CommandFlags.None, "LOADING Redis is loading the dataset in memory"))
                : Task.CompletedTask
        };
        var stuck = NewSignal();
        var reported = new ConcurrentQueue<string>();
        var dispatcher = (QueuedRedisMessageDispatcher)Dispatcher(stream, (_, _) => stuck.Task, EarlyAck(reported), clock: clock);
        for (var i = 0; i <= 10; i++)
            await dispatcher.HandleAsync(Delivery($"{i}-0"), CancellationToken.None);
        await EventuallyAsync(() => dispatcher.RunningCount == 1, "the first job to run");

        var disposal = dispatcher.DisposeAsync().AsTask();
        await RunOutOfTimeForHandlersAsync(clock);
        await DriveAsync(clock, () => reported.Count >= 10);

        Assert.Equal(Enumerable.Range(1, 10).Select(static i => $"{i}-0"), stream.DeadLetters.Select(static copy => copy["messageId"]));
        Assert.Equal(Enumerable.Range(1, 10).Select(static i => $"{i}-0"), reported);
        stuck.SetResult();
        await disposal.WaitAsync(HangGuard);
    }

    [Fact]
    public async Task AWorkerThatComesFreeDuringTheStop_ReportsTheJobItTakes_ThoughRedisDoesNotAnswer()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock) { Before = NoAnswerTo("XADD") };
        var busy = NewSignal();
        var reported = new ConcurrentQueue<string>();
        var dispatcher = (QueuedRedisMessageDispatcher)Dispatcher(stream, (_, _) => busy.Task, EarlyAck(reported), clock: clock);
        for (var i = 0; i <= 3; i++)
            await dispatcher.HandleAsync(Delivery($"{i}-0"), CancellationToken.None);
        await EventuallyAsync(() => dispatcher.RunningCount == 1, "the first job to run");

        var disposal = dispatcher.DisposeAsync().AsTask();
        await RunOutOfTimeForHandlersAsync(clock);
        await EventuallyAsync(() => CopiesTried(stream) == 1, "the stop to try a copy of 1-0");
        busy.SetResult();
        await EventuallyAsync(() => CopiesTried(stream) == 2, "the worker to try a copy of 2-0");
        await DriveAsync(clock, () => disposal.IsCompleted);

        await EventuallyAsync(() => reported.Count >= 3, "the reports");
        Assert.Equal(["1-0", "2-0", "3-0"], reported.Order());
    }

    [Fact]
    public async Task AWakeUpThatIsHandedBackAtAStop_IsReported_ThoughRedisDoesNotAnswer()
    {
        var clock = new VirtualTimeProvider();
        var stream = new StreamModel(clock) { Before = NoAnswerTo("XADD") };
        var reported = new ConcurrentQueue<string>();
        var dispatcher = Dispatcher(stream, static (_, _) => throw new DurableFlowInterruptedException("the host is stopping"), EarlyAck(reported), clock: clock);
        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await EventuallyAsync(() => CopiesTried(stream) == 1, "the worker to try a copy");

        var disposal = dispatcher.DisposeAsync().AsTask();
        await DriveAsync(clock, () => disposal.IsCompleted);

        await EventuallyAsync(() => !reported.IsEmpty, "the report");
        Assert.Equal(["1-0"], reported);
    }

    // ---------------------------------------------------------------- helpers

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static TaskCompletionSource<T> NewSignal<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What a durable flow does while a step waits for its answer.</summary>
    private static async Task WaitWithoutAPlaceAsync(Task until)
    {
        var slot = DeliverySlot.Current;
        slot?.Leave();
        await until;
        if (slot is not null)
            await slot.ReturnAsync(CancellationToken.None);
    }

    /// <summary>Waits until a job has begun to wait and the subscriber knows, and moves the clock to where its delivery is taken out.</summary>
    private static async Task ShortWaitIsOverAsync(VirtualTimeProvider clock)
    {
        await EventuallyAsync(() => clock.NextTimerDueAt == clock.GetUtcNow() + RedisEntryInHand.ShortWait, "a job to begin to wait");
        clock.Advance(RedisEntryInHand.ShortWait);
    }

    /// <summary>Completes once the clock has moved on by a minute, which it does here, a second at a time.</summary>
    private static async Task MinutePassesAsync(VirtualTimeProvider clock)
    {
        for (var second = 0; second < 60; second++)
        {
            await Task.Delay(1);
            clock.Advance(TimeSpan.FromSeconds(1));
        }
    }

    /// <summary>
    /// Starts one host after the other over the same stream, each when the entries of the one before are free for
    /// others, until the first dead-letter copy is there. A job ends its host by awaiting what it is given: nothing of that
    /// host reaches Redis any more. Returns how many hosts have died.
    /// </summary>
    private static async Task<int> LiveUntilADeadLetterAsync(StreamModel redis, VirtualTimeProvider clock, Func<string, Func<Task>, Task> handle)
    {
        for (var deaths = 0; deaths < 12; deaths++)
        {
            var connection = new HostConnection(redis);
            var died = NewSignal();
            var subscriber = Worker(connection, new ScriptedIngress((payload, _) => handle(payload, () =>
            {
                connection.Cut();
                died.SetResult();
                return Task.Delay(Timeout.InfiniteTimeSpan);
            })));
            subscriber.Clock = clock;
            await subscriber.StartAsync(CancellationToken.None); // never stopped: a process that dies is not
            await EventuallyAsync(() => died.Task.IsCompleted || redis.DeadLetters.Count > 0, "the host to die, or a job to be buried");
            if (!died.Task.IsCompleted)
                return deaths;

            clock.Advance(TimeSpan.FromSeconds(31));
        }

        Assert.Fail("Twelve hosts have died of the same job, and it is still not buried.");
        return -1;
    }

    private static RedisConnectionException ConnectionLost()
        => new(ConnectionFailureType.SocketFailure, CommandFlags.None, "the connection was lost", null, CommandStatus.WaitingToBeSent);

    private static Func<string, string?, CancellationToken, Task> NoAnswerTo(string command)
        => (name, _, token) => name == command ? Task.Delay(Timeout.InfiniteTimeSpan, token) : Task.CompletedTask;

    /// <summary>One background worker, 20 s for the drain, and the ids of the jobs that are reported.</summary>
    private static RedisSubscriberOptions EarlyAck(ConcurrentQueue<string> reported)
        => new RedisSubscriberOptions
        {
            OnBackgroundFailure = failure =>
            {
                reported.Enqueue(failure.MessageId);
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(1, 16, TimeSpan.FromSeconds(20));

    private static int CopiesTried(StreamModel stream) => stream.Commands.Count(static command => command == "XADD");

    /// <summary>After a stop has begun: lets the time run out that its drain gives the handlers.</summary>
    private static async Task RunOutOfTimeForHandlersAsync(VirtualTimeProvider clock)
    {
        await EventuallyAsync(() => clock.NextTimerDueAt is not null, "the drain to begin");
        clock.AdvanceTo(clock.NextTimerDueAt!.Value);
    }

    private static RedisServerException NotPermitted(string command)
        => new(RedisErrorKind.NoPermission, CommandFlags.None, $"NOPERM this user has no permissions to run '{command}'");

    private static Func<string, string?, CancellationToken, Task> FailTheFirst(string command, Exception failure)
    {
        var failed = 0;
        return (name, _, _) => name == command && Interlocked.Exchange(ref failed, 1) == 0 ? Task.FromException(failure) : Task.CompletedTask;
    }

    private static RedisWorkerSubscriber Worker(
        IRedisStreamDatabase stream,
        ScriptedIngress ingress,
        Action<RedisSubscriberOptions>? configure = null,
        ILogger<RedisWorkerSubscriber>? logger = null,
        IHostApplicationLifetime? hostLifetime = null)
        => new(Configured(options => options.WorkerSubscriber, configure), stream, ingress, logger ?? NullLogger<RedisWorkerSubscriber>.Instance, hostLifetime);

    private static RedisResponseIngressSubscriber Responses(StreamModel stream, ScriptedIngress ingress, Action<RedisSubscriberOptions>? configure = null)
        => new(Configured(options => options.ResponseSubscriber, configure), stream, ingress, NullLogger<RedisResponseIngressSubscriber>.Instance);

    private static IOptions<RedisAsyncResponseTransportOptions> Configured(
        Func<RedisAsyncResponseTransportOptions, RedisSubscriberOptions> role,
        Action<RedisSubscriberOptions>? configure)
    {
        var options = new RedisAsyncResponseTransportOptions
        {
            PayloadField = PayloadField,
            CorrelationIdField = CorrelationField,
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(10),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(100)
        };
        var subscriber = role(options);
        subscriber.EmptyPollDelay = TimeSpan.FromMilliseconds(5);
        subscriber.PendingClaimInterval = TimeSpan.FromMilliseconds(50);
        configure?.Invoke(subscriber);
        return Options.Create(options);
    }

    /// <summary>A worker's dispatcher whose subscriber and host stop at the same moment.</summary>
    private static RedisMessageDispatcher Dispatcher(
        StreamModel stream,
        Func<RedisStreamDelivery, CancellationToken, Task> handler,
        RedisSubscriberOptions options,
        ILogger? logger = null,
        TimeProvider? clock = null,
        CancellationToken stopping = default)
        => RedisMessageDispatcher.Create(
            handler,
            stream,
            new RedisAsyncResponseTransportOptions(),
            options,
            logger ?? NullLogger.Instance,
            "worker",
            "group",
            RedisSubscriberRole.Worker,
            clock,
            stopping,
            stopping);

    private static RedisStreamDelivery Delivery(string id, int attempt = 1)
        => new("worker", "group", id, "job", "corr", attempt, Entry(id, "job", "corr"));

    private static StreamEntry Entry(string id, string payload, string correlationId)
        => new(id, [new NameValueEntry(PayloadField, payload), new NameValueEntry(CorrelationField, correlationId)]);

    private static async Task<IAsyncDisposable> RunningAsync(BackgroundService subscriber)
    {
        await subscriber.StartAsync(CancellationToken.None);
        return new Running(subscriber);
    }

    private sealed class Running(BackgroundService subscriber) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            // Never throws, so that a test that has failed says why.
            using var giveUp = new CancellationTokenSource(HangGuard);
            await subscriber.StopAsync(giveUp.Token);
        }
    }

    private static async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"Waited in vain for {what}.");
            await Task.Delay(5);
        }
    }

    /// <summary>Moves the clock from one timer to the next, whenever one is armed, until <paramref name="done"/>.</summary>
    private static async Task DriveAsync(VirtualTimeProvider clock, Func<bool> done)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!done())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"Nothing more happens. The clock stands at {clock.GetUtcNow():O}, the next timer is due at {clock.NextTimerDueAt:O}.");
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }
    }

    /// <summary>Every line with its level.</summary>
    private sealed class LeveledLogger<T> : ILogger<T>
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _lines = new();

        public IReadOnlyCollection<(LogLevel Level, string Message)> Lines => _lines;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _lines.Enqueue((logLevel, formatter(state, exception)));
    }

    /// <summary>What the subscribers hand their messages to, and the payloads in the order in which they came.</summary>
    private sealed class ScriptedIngress(Func<string, string?, Task> handle) : IAsyncResponseIngress
    {
        private readonly ConcurrentQueue<string> _started = new();

        public IReadOnlyCollection<string> Started => _started;

        public bool IsOverInboundBudget(string messageJson) => false;

        public Task HandleWorkerMessageAsync(string messageJson) => HandleAsync(messageJson, null);

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => HandleAsync(messageJson, correlationId);

        private Task HandleAsync(string payload, string? correlationId)
        {
            _started.Enqueue(payload);
            return handle(payload, correlationId);
        }
    }

    /// <summary>
    /// One stream and its consumer group as Redis keeps them: an entry that is read or claimed is counted and
    /// belongs to the reader until it is settled, and another claim takes it only once it has been idle for long
    /// enough. The dead-letter stream is a list of its own.
    /// </summary>
    private sealed class StreamModel(TimeProvider? timeProvider = null) : IRedisStreamDatabase
    {
        private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;
        private readonly object _gate = new();
        private readonly Queue<StreamEntry> _unread = new();
        private readonly HashSet<string> _entries = new(StringComparer.Ordinal);
        private readonly List<PendingEntry> _pending = [];
        private readonly List<IReadOnlyDictionary<string, string>> _deadLetters = [];
        private readonly List<string> _commands = [];
        private int _ids;

        private sealed class PendingEntry(StreamEntry entry, long idleSince)
        {
            public StreamEntry Entry => entry;
            public string Id { get; } = entry.Id.ToString();
            public int Deliveries { get; set; } = 1;
            public long IdleSince { get; set; } = idleSince;
        }

        /// <summary>Runs before a command takes effect, given its name and entry. It fails the command by throwing.</summary>
        public Func<string, string?, CancellationToken, Task>? Before { get; set; }

        /// <summary>The ids that somebody has read and nobody has settled, in their order.</summary>
        public IReadOnlyList<string> Pending => Locked(() => _pending.ConvertAll(static entry => entry.Id));

        /// <summary>How many entries the stream holds, settled ones that nobody has deleted included.</summary>
        public int Length => Locked(() => _entries.Count);

        /// <summary>The longest that an entry had been idle when its idle clock was started afresh.</summary>
        public TimeSpan LongestIdle { get; private set; }

        /// <summary>How often the pending entry counts as delivered.</summary>
        public int DeliveriesOf(string id) => Locked(() => _pending.Single(entry => entry.Id == id).Deliveries);

        /// <summary>The fields of every dead-letter copy.</summary>
        public IReadOnlyList<IReadOnlyDictionary<string, string>> DeadLetters => Locked(() => _deadLetters.ToArray());

        /// <summary>Every command that names an entry, as "COMMAND id".</summary>
        public IReadOnlyList<string> Commands => Locked(() => _commands.ToArray());

        public string Append(string payload, string correlationId = "corr")
            => Locked(() =>
            {
                var id = $"{++_ids}-0";
                _unread.Enqueue(Entry(id, payload, correlationId));
                _entries.Add(id);
                return id;
            });

        public Task<RedisValue> StreamAddAsync(RedisKey stream, NameValueEntry[] values, long? maxLength, bool useApproximateMaxLength, CancellationToken cancellationToken)
            => RunAsync("XADD", null, cancellationToken, () =>
            {
                _deadLetters.Add(values.ToDictionary(static field => field.Name.ToString(), static field => field.Value.ToString()));
                return (RedisValue)$"{_deadLetters.Count}-0";
            });

        public Task<bool> StreamCreateConsumerGroupAsync(RedisKey stream, RedisValue groupName, RedisValue position, bool createStream, CancellationToken cancellationToken)
            => RunAsync("XGROUP CREATE", null, cancellationToken, static () => true);

        public Task<StreamEntry[]> StreamReadGroupAsync(RedisKey stream, RedisValue groupName, RedisValue consumerName, int count, CancellationToken cancellationToken)
            => RunAsync("XREADGROUP", null, cancellationToken, () =>
            {
                var read = new List<StreamEntry>();
                while (read.Count < count && _unread.TryDequeue(out var entry))
                {
                    _pending.Add(new PendingEntry(entry, _clock.GetTimestamp()));
                    read.Add(entry);
                }

                return read.ToArray();
            });

        public Task<long> StreamAcknowledgeAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
            => RunAsync("XACK", messageId, cancellationToken, () => Settle(messageId));

        public Task<long> StreamAcknowledgeAndDeleteAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
            => RunAsync("XACK+XDEL", messageId, cancellationToken, () =>
            {
                _entries.Remove(messageId.ToString());
                return Settle(messageId);
            });

        public Task<long> StreamDeleteAsync(RedisKey stream, RedisValue messageId, CancellationToken cancellationToken)
            => RunAsync("XDEL", messageId, cancellationToken, () => _entries.Remove(messageId.ToString()) ? 1L : 0L);

        public Task<StreamPendingMessageInfo[]> StreamPendingMessagesAsync(
            RedisKey stream, RedisValue groupName, int count, RedisValue consumerName, RedisValue? minId, RedisValue? maxId, long minIdleTimeInMilliseconds, CancellationToken cancellationToken)
            => RunAsync("XPENDING", minId, cancellationToken, () => _pending
                .Where(entry => RedisStreamModel.IsInRange(entry.Id, minId, maxId) && IdleFor(entry) >= TimeSpan.FromMilliseconds(minIdleTimeInMilliseconds))
                .Take(count)
                .Select(entry => PendingInfo(entry.Id, (long)IdleFor(entry).TotalMilliseconds, entry.Deliveries))
                .ToArray());

        public Task<StreamEntry[]> StreamClaimAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
            => RunAsync("XCLAIM", messageIds[0], cancellationToken, () => _pending
                .Where(entry => messageIds.Contains((RedisValue)entry.Id) && IdleFor(entry) >= TimeSpan.FromMilliseconds(minIdleTimeInMilliseconds))
                .Select(entry =>
                {
                    entry.Deliveries++;
                    entry.IdleSince = _clock.GetTimestamp();
                    return entry.Entry;
                })
                .ToArray());

        public Task<RedisValue[]> StreamClaimIdsOnlyAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
            => RunAsync("XCLAIM JUSTID", string.Join(',', messageIds), cancellationToken, () => _pending
                .Where(entry => messageIds.Contains((RedisValue)entry.Id))
                .Select(entry =>
                {
                    LongestIdle = IdleFor(entry) > LongestIdle ? IdleFor(entry) : LongestIdle;
                    entry.IdleSince = _clock.GetTimestamp();
                    return (RedisValue)entry.Id;
                })
                .ToArray());

        public async Task<RedisValue[]> StreamClaimIdsOnlyAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, int deliveryCount, CancellationToken cancellationToken)
        {
            if (Before is { } before)
                await before("XCLAIM RETRYCOUNT", messageIds[0].ToString(), cancellationToken);
            var claimed = await StreamClaimIdsOnlyAsync(stream, groupName, consumerName, minIdleTimeInMilliseconds, messageIds, cancellationToken);
            Locked(() =>
            {
                foreach (var entry in _pending.Where(entry => claimed.Contains((RedisValue)entry.Id)))
                    entry.Deliveries = deliveryCount;
            });
            return claimed;
        }

        public Task<bool> TryDeleteIdleConsumerAsync(RedisKey stream, RedisValue groupName, RedisValue consumerName, CancellationToken cancellationToken)
            => RunAsync("XGROUP DELCONSUMER", null, cancellationToken, () => _pending.Count == 0);

        private long Settle(RedisValue messageId) => _pending.RemoveAll(entry => entry.Id == messageId.ToString());

        private TimeSpan IdleFor(PendingEntry entry) => _clock.GetElapsedTime(entry.IdleSince);

        private async Task<T> RunAsync<T>(string command, RedisValue? id, CancellationToken cancellationToken, Func<T> takeEffect)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (command is not ("XREADGROUP" or "XPENDING"))
                Locked(() => _commands.Add(id is null ? command : $"{command} {id}"));
            if (Before is { } before)
                await before(command, id?.ToString(), cancellationToken);
            return Locked(takeEffect);
        }

        private T Locked<T>(Func<T> read)
        {
            lock (_gate)
                return read();
        }

        private void Locked(Action change)
        {
            lock (_gate)
                change();
        }

        private static StreamPendingMessageInfo PendingInfo(string id, long idle, int deliveries)
            => (StreamPendingMessageInfo)PendingConstructor.Invoke([(RedisValue)id, (RedisValue)"a consumer", idle, deliveries]);

        private static readonly ConstructorInfo PendingConstructor = typeof(StreamPendingMessageInfo).GetConstructor(
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
            [typeof(RedisValue), typeof(RedisValue), typeof(long), typeof(int)])!;
    }

    /// <summary>One process's way to Redis. After <see cref="Cut"/> nothing gets through any more, as when the process has died.</summary>
    private sealed class HostConnection(StreamModel redis) : IRedisStreamDatabase
    {
        private volatile bool _cut;

        public void Cut() => _cut = true;

        public Task<RedisValue> StreamAddAsync(RedisKey stream, NameValueEntry[] values, long? maxLength, bool useApproximateMaxLength, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamAddAsync(stream, values, maxLength, useApproximateMaxLength, cancellationToken), cancellationToken);

        public Task<bool> StreamCreateConsumerGroupAsync(RedisKey stream, RedisValue groupName, RedisValue position, bool createStream, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamCreateConsumerGroupAsync(stream, groupName, position, createStream, cancellationToken), cancellationToken);

        public Task<StreamEntry[]> StreamReadGroupAsync(RedisKey stream, RedisValue groupName, RedisValue consumerName, int count, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamReadGroupAsync(stream, groupName, consumerName, count, cancellationToken), cancellationToken);

        public Task<long> StreamAcknowledgeAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamAcknowledgeAsync(stream, groupName, messageId, cancellationToken), cancellationToken);

        public Task<long> StreamAcknowledgeAndDeleteAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamAcknowledgeAndDeleteAsync(stream, groupName, messageId, cancellationToken), cancellationToken);

        public Task<StreamPendingMessageInfo[]> StreamPendingMessagesAsync(
            RedisKey stream, RedisValue groupName, int count, RedisValue consumerName, RedisValue? minId, RedisValue? maxId, long minIdleTimeInMilliseconds, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamPendingMessagesAsync(stream, groupName, count, consumerName, minId, maxId, minIdleTimeInMilliseconds, cancellationToken), cancellationToken);

        public Task<StreamEntry[]> StreamClaimAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamClaimAsync(stream, groupName, consumerName, minIdleTimeInMilliseconds, messageIds, cancellationToken), cancellationToken);

        public Task<RedisValue[]> StreamClaimIdsOnlyAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamClaimIdsOnlyAsync(stream, groupName, consumerName, minIdleTimeInMilliseconds, messageIds, cancellationToken), cancellationToken);

        public Task<RedisValue[]> StreamClaimIdsOnlyAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, int deliveryCount, CancellationToken cancellationToken)
            => SendAsync(() => redis.StreamClaimIdsOnlyAsync(stream, groupName, consumerName, minIdleTimeInMilliseconds, messageIds, deliveryCount, cancellationToken), cancellationToken);

        private async Task<T> SendAsync<T>(Func<Task<T>> command, CancellationToken cancellationToken)
        {
            if (_cut)
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            return await command();
        }
    }
}
