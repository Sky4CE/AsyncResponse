using AsyncResponse.Testing;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reflection;
using Xunit;
using static AsyncResponse.Tests.RedisTransportRig;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis Streams transport: the copy of a job that was acknowledged before it failed, how soon and in which order failed
/// jobs run again, a server that refuses commands, and what an operator sees of all that.
/// </summary>
public sealed class Round71RedisTransportTests
{
    // ---------------------------------------------------------------- the only copy of an acknowledged job

    [Theory]
    [InlineData(RedisErrorKind.ReadOnly, "READONLY You can't write against a read only replica.")]
    [InlineData(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory")]
    [InlineData(RedisErrorKind.OutOfMemory, "OOM command not allowed when used memory > 'maxmemory'.")]
    public async Task AnOutageOfSeconds_CostsNoAcknowledgedJobItsCopy_AndTheJobsBehindItWait(RedisErrorKind kind, string reply)
    {
        // The jobs need the same Redis, so each one that runs meanwhile fails.
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var redis = new RedisStreamModel(clock)
        {
            Before = (command, _) => IsAway() && command.StartsWith("XADD", StringComparison.Ordinal) ? Task.FromException(Refusal()) : Task.CompletedTask
        };
        var failed = 0;
        var succeeded = 0;
        var reports = new ConcurrentQueue<RedisBackgroundFailureContext>();
        var dispatcher = Dispatcher(redis, clock, EarlyAck(reports), (_, _) =>
        {
            if (IsAway())
            {
                Interlocked.Increment(ref failed);
                throw Refusal();
            }

            Interlocked.Increment(ref succeeded);
            return Task.CompletedTask;
        });
        await using var disposal = DisposedAtTheEnd(dispatcher, clock);

        for (var i = 1; i <= 20; i++)
            await dispatcher.HandleAsync(Delivery($"{i}-0"), CancellationToken.None);
        await DriveAsync(clock, () => Volatile.Read(ref succeeded) + reports.Count == 20);

        Assert.Equal(failed, redis.DeadLetters.Count);
        Assert.Equal((1, 19), (failed, succeeded));

        bool IsAway() => clock.GetElapsedTime(began) < TimeSpan.FromSeconds(5);
        RedisServerException Refusal() => new(kind, CommandFlags.None, reply);
    }

    [Fact]
    public async Task ACopyThatRedisNeverTakes_IsRepeatedForAsLongAsAnAcknowledgement_AndTheReportHasThePayload()
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock) { Before = RefuseWith(Loading(), "XADD", "XADD ONCE") };
        var logs = new RecordingLogger<RedisWorkerSubscriber>();
        var started = new ConcurrentQueue<string>();
        var reports = new ConcurrentQueue<(RedisBackgroundFailureContext Failure, int Started, long At)>();
        var options = new RedisSubscriberOptions
        {
            OnBackgroundFailure = failure =>
            {
                reports.Enqueue((failure, started.Count, clock.GetTimestamp()));
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(20));
        var began = clock.GetTimestamp();
        var dispatcher = Dispatcher(redis, clock, options, (delivery, _) =>
        {
            started.Enqueue(delivery.Payload);
            throw new InvalidOperationException("never works");
        }, logs);

        await dispatcher.HandleAsync(Delivery("1-0", payload: "first job"), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery("2-0", payload: "second job"), CancellationToken.None);
        await DriveAsync(clock, () => !reports.IsEmpty);

        var (report, startedByThen, at) = reports.First();
        Assert.Equal("1-0", report.MessageId);
        Assert.Equal("first job", report.Payload);
        Assert.Equal(1, startedByThen);
        Assert.InRange(clock.GetElapsedTime(began, at), TimeSpan.FromSeconds(28), TimeSpan.FromSeconds(30));
        Assert.Single(logs.Lines, static line => line.Level is LogLevel.Warning && line.Text.Contains("copy of already-ACKed Redis message 1-0", StringComparison.Ordinal));
        await DisposeAsync(dispatcher, clock);
    }

    [Fact]
    public async Task ACopyWhoseAnswerIsLost_IsWrittenOnce_HoweverLongItIsRepeated()
    {
        // The first try gets through and nobody hears of it. Redis is back after 80 seconds, when the marker of a publish would have expired.
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var tries = 0;
        var redis = new RedisStreamModel(clock)
        {
            Before = (command, _) => command == "XADD ONCE" && Interlocked.Increment(ref tries) > 1 && clock.GetElapsedTime(began) < TimeSpan.FromSeconds(80)
                ? Task.FromException(ConnectionLost())
                : Task.CompletedTask,
            After = (command, _) => command == "XADD ONCE" && Volatile.Read(ref tries) == 1 ? Task.FromException(ConnectionLost()) : Task.CompletedTask
        };
        var reports = new ConcurrentQueue<RedisBackgroundFailureContext>();
        var options = EarlyAck(reports);
        options.PendingMessageMinIdleTime = TimeSpan.FromSeconds(90);
        var dispatcher = Dispatcher(redis, clock, options, static (_, _) => throw new InvalidOperationException("never works"));
        await using var disposal = DisposedAtTheEnd(dispatcher, clock);

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await DriveAsync(clock, () => !reports.IsEmpty);

        Assert.True(clock.GetElapsedTime(began) > RedisTransportRetry.DedupTtl(new RedisAsyncResponseTransportOptions()));
        Assert.Equal(["1-0"], redis.DeadLetters.Select(static copy => copy["messageId"]));
    }

    [Fact]
    public async Task AStop_EndsTheRepetitionOfACopy_WithinTheDrain_AndEveryJobIsReported()
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock) { Before = RefuseWith(Loading(), "XADD", "XADD ONCE") };
        var reports = new ConcurrentQueue<RedisBackgroundFailureContext>();
        var dispatcher = Dispatcher(redis, clock, EarlyAck(reports), static (_, _) => throw new InvalidOperationException("never works"));
        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery("2-0"), CancellationToken.None);
        await DriveAsync(clock, () => redis.Count("XADD ONCE") >= 2);

        var stoppedAt = clock.GetTimestamp();
        await DisposeAsync(dispatcher, clock);

        Assert.InRange(clock.GetElapsedTime(stoppedAt), TimeSpan.Zero, TimeSpan.FromSeconds(20));
        await EventuallyAsync(() => reports.Count == 2, "both to be reported");
        Assert.Equal(["1-0", "2-0"], reports.Select(static report => report.MessageId).Order());
    }

    // ---------------------------------------------------------------- how soon and in which order failed jobs run again

    [Fact]
    public async Task EveryEntryThatIsFreeForItsRetry_IsTakenUp_WithoutAPauseBetweenTheBatches()
    {
        // Nobody moves the clock, so the next scan that the interval brings never comes.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 0; i < 300; i++)
            redis.AddIdle($"job {i}", TimeSpan.FromMinutes(1));
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(redis, clock, ingress));

        await EventuallyAsync(() => ingress.Started.Count == 300 && redis.Pending.Count == 0, () => $"all of them to run ({ingress.Started.Count} have)");
        Assert.Equal(Enumerable.Range(0, 300).Select(static i => $"job {i}"), ingress.Started);
    }

    [Fact]
    public async Task JobsThatFailAgain_AndNewOnes_TakeTurns()
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 0; i < 80; i++)
            redis.AddIdle("failing", TimeSpan.FromMinutes(1));
        for (var i = 0; i < 12; i++)
            redis.Append("healthy");
        var ingress = new ScriptedIngress(payload =>
        {
            clock.Advance(TimeSpan.FromMilliseconds(400)); // sixteen of them take longer than the interval between two scans
            return payload == "failing" ? Task.FromException(new InvalidOperationException("never works")) : Task.CompletedTask;
        });

        await using var host = await RunningAsync(Worker(redis, clock, ingress, options => options.MaxDeliveryAttempts = 0));
        await EventuallyAsync(() => ingress.Started.Count(static payload => payload == "healthy") == 12, "the healthy jobs to run");

        var turnOfTheLast = ingress.Started.Select(static (payload, turn) => (payload, turn)).Last(static start => start.payload == "healthy").turn + 1;
        Assert.InRange(turnOfTheLast, 12, 25);
    }

    [Fact]
    public async Task AnEntryThatHasFailedFourTimes_LetsFourNewOnesGoFirst()
    {
        // One for one, a queue that is healthy but for its poison would get only half of the work done.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 0; i < 10; i++)
            redis.AddIdle("old", TimeSpan.FromMinutes(1), deliveries: 4);
        for (var i = 0; i < 40; i++)
            redis.Append("new");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(redis, clock, ingress));
        await EventuallyAsync(() => ingress.Started.Count == 50, () => $"all of them to run ({ingress.Started.Count} have)");

        Assert.Equal(5, ingress.Started.Take(25).Count(static payload => payload == "old"));
    }

    [Fact]
    public async Task FlowsThatWaitedInAProcessThatHasDied_AreTakenUpTogether_NotOneAfterEachNewJob()
    {
        // Redis counts no delivery of them, because they only waited, and here each waits again at once. A new job takes ten seconds.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 0; i < 40; i++)
            redis.AddIdle("flow", TimeSpan.FromMinutes(1), deliveries: 0);
        for (var i = 0; i < 10; i++)
            redis.Append("new");
        var answer = NewSignal();
        var ingress = new ScriptedIngress(payload =>
        {
            if (payload == "flow")
                return WaitWithoutAPlaceAsync(answer.Task);

            clock.Advance(TimeSpan.FromSeconds(10));
            return Task.CompletedTask;
        });

        await using var host = await RunningAsync(Worker(redis, clock, ingress));
        await EventuallyAsync(() => ingress.Started.Count == 50, () => $"all of them to run ({ingress.Started.Count} have)");

        // One new job after the first sixteen, and one after the second.
        var started = ingress.Started.ToList();
        Assert.Equal(2, started.Take(started.LastIndexOf("flow")).Count(static payload => payload == "new"));
        answer.SetResult();
    }

    [Fact]
    public async Task EntriesThatAreNoRetries_TakeTurnsWithNewOnes_WhenTheirJobsAreLong()
    {
        // What a stop has given back, for example. One of these jobs uses up the turn that such entries share.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 0; i < 6; i++)
            redis.AddIdle("given back", TimeSpan.FromMinutes(1), deliveries: 0);
        for (var i = 0; i < 6; i++)
            redis.Append("new");
        var ingress = new ScriptedIngress(_ =>
        {
            clock.Advance(TimeSpan.FromSeconds(2));
            return Task.CompletedTask;
        });

        await using var host = await RunningAsync(Worker(redis, clock, ingress));
        await EventuallyAsync(() => ingress.Started.Count == 12, () => $"all of them to run ({ingress.Started.Count} have)");

        Assert.Equal(Enumerable.Range(0, 6).SelectMany(static _ => new[] { "given back", "new" }), ingress.Started);
    }

    [Fact]
    public async Task UnderEarlyAck_OldEntriesDoNotTakeEveryPlaceThatBecomesFree()
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 1; i <= 6; i++)
            redis.AddIdle($"old {i}", TimeSpan.FromMinutes(1));
        for (var i = 1; i <= 6; i++)
            redis.Append($"new {i}");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(redis, clock, ingress, static options => options.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5))));
        await EventuallyAsync(() => ingress.Started.Count == 12, () => $"all of them to run ({string.Join(", ", ingress.Started)})");

        Assert.Equal(Enumerable.Range(1, 6).SelectMany(static i => new[] { $"old {i}", $"new {i}" }), ingress.Started);
    }

    [Fact]
    public async Task EntriesInHandThatLookOld_DoNotHideTheFailedJobBehindThem()
    {
        // The heartbeats of the waiting jobs do not get through. More than one page of the pending list is in hand here.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock) { Before = RefuseWith(ConnectionLost(), "XCLAIM JUSTID", "XCLAIM RETRYCOUNT") };
        for (var i = 0; i < 6; i++)
            redis.Append("waits");
        redis.Append("fails");
        var answer = NewSignal();
        var ingress = new ScriptedIngress(payload => payload == "waits" ? WaitWithoutAPlaceAsync(answer.Task) : Task.FromException(new InvalidOperationException("not yet")));

        await using var host = await RunningAsync(Worker(redis, clock, ingress, static options => options.PendingClaimBatchSize = 4));
        await EventuallyAsync(() => ingress.Started.Count == 7, "all of them to have run once");
        await EventuallyAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(5));
                return ingress.Started.Count(static payload => payload == "fails") >= 2;
            },
            "the failed job to run again");

        Assert.Equal(6, ingress.Started.Count(static payload => payload == "waits"));

        // Those six go on looking old. That is no reason to scan the list again and again.
        var scanned = redis.Count("XPENDING");
        var read = redis.Count("XREADGROUP");
        await EventuallyAsync(() => redis.Count("XREADGROUP") >= read + 20, "a few turns of the loop");
        Assert.InRange(redis.Count("XPENDING") - scanned, 0, 2); // the rest of the scan that was under way
        answer.SetResult();
    }

    [Fact]
    public async Task AnEntryWhoseProcessHasJustDied_DoesNotWaitForTheFailedJobsThatCameLater()
    {
        // The wake-up of a flow that has waited for long is the oldest of all. It is free in ten seconds, when many failed jobs still
        // wait for their retry.
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        redis.AddIdle("flow", TimeSpan.FromSeconds(20));
        for (var i = 0; i < 60; i++)
            redis.AddIdle("failed job", TimeSpan.FromMinutes(1));
        var ingress = new ScriptedIngress(_ =>
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            return Task.CompletedTask;
        });

        await using var host = await RunningAsync(Worker(redis, clock, ingress));
        await EventuallyAsync(() => ingress.Started.Contains("flow"), "the flow to go on");

        // Ten seconds, the interval between two scans, and one job more.
        Assert.InRange(ingress.Started.TakeWhile(static payload => payload != "flow").Count(), 10, 16);
    }

    [Fact]
    public async Task AQueueWithoutOldEntries_IsScannedOncePerInterval()
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        for (var i = 0; i < 50; i++)
            redis.Append("job");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(redis, clock, ingress));
        await EventuallyAsync(() => redis.Count("XREADGROUP") >= 60, "the queue to be empty, and a few turns more");
        Assert.Equal(1, redis.Count("XPENDING"));

        clock.Advance(TimeSpan.FromSeconds(5));
        await EventuallyAsync(() => redis.Count("XPENDING") == 2, "the next scan");
    }

    // ---------------------------------------------------------------- a server that refuses commands

    [Theory]
    [InlineData(RedisErrorKind.OutOfMemory, "OOM command not allowed when used memory > 'maxmemory'.")]
    [InlineData(RedisErrorKind.NoPermission, "NOPERM User orders has no permissions to run the 'xgroup|create' command")]
    public async Task ASubscriberThatMayNotCreateItsGroup_WorksWithTheOneThatIsThere(RedisErrorKind kind, string reply)
    {
        // A full Redis refuses the command before it looks whether the group exists. What makes room again are the jobs.
        var redis = new RedisStreamModel { Before = RefuseWith(new RedisServerException(kind, CommandFlags.None, reply), "XGROUP CREATE") };
        for (var i = 0; i < 10; i++)
            redis.Append("job");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(redis, TimeProvider.System, ingress));

        await EventuallyAsync(() => ingress.Started.Count == 10 && redis.Pending.Count == 0, () => $"the queue to be worked off ({ingress.Started.Count} of 10)");
    }

    [Fact]
    public async Task AGroupThatIsMissing_AndThatRedisDoesNotCreate_IsNamedWithTheReason_AndCreatedLater()
    {
        var full = true;
        var redis = new RedisStreamModel
        {
            GroupExists = false,
            Before = (command, _) => Volatile.Read(ref full) && command == "XGROUP CREATE"
                ? Task.FromException(new RedisServerException(RedisErrorKind.OutOfMemory, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'."))
                : Task.CompletedTask
        };
        redis.Append("job");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);
        var logs = new RecordingLogger<RedisWorkerSubscriber>();

        await using var host = await RunningAsync(Worker(redis, TimeProvider.System, ingress, logger: logs));

        await EventuallyAsync(() => logs.Lines.Any(static line => line.Failure is not null), "the failure");
        var failure = logs.Lines.First(static line => line.Failure is not null).Failure!;
        Assert.Contains("asyncresponse-workers", failure.Message, StringComparison.Ordinal);
        Assert.Contains("OOM command not allowed", failure.Message, StringComparison.Ordinal);
        Assert.Empty(ingress.Started);
        Volatile.Write(ref full, false);
        await EventuallyAsync(() => redis.Pending.Count == 0 && ingress.Started.Count == 1, "the job to run once there is room");
    }

    /// <summary>
    /// A primary without enough replicas, or one that cannot write its snapshot, refuses every write until that is over. Redis 6.2 puts the
    /// reason of a script behind a text of its own.
    /// </summary>
    [Theory]
    [InlineData(RedisErrorKind.NoReplicas, "NOREPLICAS Not enough good replicas to write.")]
    [InlineData(RedisErrorKind.Misconfigured, "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.")]
    [InlineData(RedisErrorKind.UnknownError, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:2: @user_script: 2: -NOREPLICAS Not enough good replicas to write.")]
    [InlineData(RedisErrorKind.UnknownError, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:2: @user_script: 2: -MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.")]
    public async Task AFinishedJobWhoseAcknowledgementIsRefusedForAMoment_IsNeitherRepeatedNorBuried(RedisErrorKind kind, string reply)
    {
        var clock = new VirtualTimeProvider();
        long? refusedFrom = null;
        var redis = new RedisStreamModel(clock);
        redis.Before = (command, _) =>
        {
            if (command is not ("XACK+XDEL" or "XACK" or "XDEL"))
                return Task.CompletedTask;

            refusedFrom ??= clock.GetTimestamp();
            return clock.GetElapsedTime(refusedFrom.Value) < TimeSpan.FromSeconds(3)
                ? Task.FromException(new RedisServerException(kind, CommandFlags.None, reply))
                : Task.CompletedTask;
        };
        redis.Append("job");
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);

        await using var host = await RunningAsync(Worker(redis, clock, ingress, static options => options.MaxDeliveryAttempts = 1));
        await EventuallyAsync(() => refusedFrom is not null, "the job to have run");
        for (var second = 0; second < 60 && redis.Pending.Count > 0; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(5);
        }

        await EventuallyAsync(() => redis.Pending.Count == 0, "the entry to be settled");
        Assert.Equal(["job"], ingress.Started);
        Assert.Empty(redis.DeadLetters);
    }

    // ---------------------------------------------------------------- what an operator sees

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task AJobWhoseAttemptsAreUsedUp_IsNamedInTheLogOnce_AsAnError(bool earlyAck, bool deadLetters)
    {
        // It has ended its process each time, so nobody has logged a failure of it.
        var redis = new RedisStreamModel();
        var logs = new RecordingLogger<RedisWorkerSubscriber>();
        var options = earlyAck ? EarlyAck(new ConcurrentQueue<RedisBackgroundFailureContext>()) : new RedisSubscriberOptions();
        await using var dispatcher = Dispatcher(redis, TimeProvider.System, options, static (_, _) => Task.CompletedTask, logs, transport => transport.DeadLetterEnabled = deadLetters);

        await dispatcher.HandleAsync(Delivery("7-0", attempt: 6), CancellationToken.None);

        var line = Assert.Single(logs.Lines, static line => line.Level >= LogLevel.Error);
        var said = $"{line.Text} {line.Failure?.Message}";
        Assert.Contains("7-0", said, StringComparison.Ordinal);
        Assert.Contains("the-stream", said, StringComparison.Ordinal);
        Assert.Contains("attempt 6", said, StringComparison.Ordinal);
        Assert.Equal(deadLetters ? 1 : 0, redis.DeadLetters.Count);
    }

    [Fact]
    public async Task EveryMessageThatIsBuried_IsCounted_InBothModes()
    {
        using var counter = new DeadLetterCounter();
        var redis = new RedisStreamModel();
        var fails = static (RedisStreamDelivery _, CancellationToken _) => Task.FromException(new InvalidOperationException("never works"));
        await using (var inline = Dispatcher(redis, TimeProvider.System, new RedisSubscriberOptions { MaxDeliveryAttempts = 1 }, fails))
        {
            await inline.HandleAsync(Delivery("1-0"), CancellationToken.None);
            await inline.HandleAsync(Delivery("2-0", attempt: 2), CancellationToken.None);
            await inline.DiscardUnprocessableAsync("the-stream", "group", new StreamEntry("3-0", []), new InvalidDataException("no payload"), CancellationToken.None);
        }

        Assert.Equal(["redis/worker", "redis/worker", "redis/worker"], counter.Counted);

        var reports = new ConcurrentQueue<RedisBackgroundFailureContext>();
        await using (var early = Dispatcher(redis, TimeProvider.System, EarlyAck(reports), fails, role: RedisSubscriberRole.ResponseIngress))
        {
            await early.HandleAsync(Delivery("4-0"), CancellationToken.None);
            await early.HandleAsync(Delivery("5-0", attempt: 6), CancellationToken.None);
            await EventuallyAsync(() => reports.Count == 1, "the failure to be reported");
        }

        Assert.Equal(["redis/response", "redis/response"], counter.Counted.Skip(3));
        Assert.Equal(["1-0", "2-0", "3-0", "4-0", "5-0"], redis.DeadLetters.Select(static copy => copy["messageId"]).Order());
    }

    [Fact]
    public async Task AMessageWhoseBurialHasToBeRepeated_CountsOnce_AndOneThatIsDroppedDoesNot()
    {
        using var counter = new DeadLetterCounter();
        var refused = false;
        var redis = new RedisStreamModel
        {
            Before = (command, _) => command == "XACK+XDEL" && !refused && (refused = true)
                ? Task.FromException(new RedisServerException(RedisErrorKind.WrongType, CommandFlags.None, "WRONGTYPE Operation against a key holding the wrong kind of value"))
                : Task.CompletedTask
        };
        await using (var dispatcher = Dispatcher(redis, TimeProvider.System, new RedisSubscriberOptions(), static (_, _) => Task.CompletedTask))
        {
            await dispatcher.HandleAsync(Delivery("1-0", attempt: 6), CancellationToken.None); // its copy is written, and it stays pending
            Assert.Empty(counter.Counted);
            await dispatcher.HandleAsync(Delivery("1-0", attempt: 7), CancellationToken.None);
        }

        Assert.Equal(2, redis.DeadLetters.Count);
        Assert.Equal(["redis/worker"], counter.Counted);

        await using var dropping = Dispatcher(
            redis, TimeProvider.System, new RedisSubscriberOptions(), static (_, _) => Task.CompletedTask, configure: static transport => transport.DeadLetterEnabled = false);
        await dropping.HandleAsync(Delivery("2-0", attempt: 6), CancellationToken.None);
        Assert.Single(counter.Counted);
    }

    [Fact]
    public async Task TheStateOfASubscriber_FollowsWhatRedisAnswersToItsReads()
    {
        // First a replica: it lists what is pending and takes no write.
        var clock = new VirtualTimeProvider();
        var readOnly = true;
        var states = new SubscriberStates(timeProvider: clock);
        var whenReading = new ConcurrentQueue<SubscriberCondition>();
        var redis = new RedisStreamModel(clock)
        {
            Before = (command, _) =>
            {
                if (command == "XREADGROUP")
                    whenReading.Enqueue(Assert.Single(states.All).Condition);
                return Volatile.Read(ref readOnly) && command is "XREADGROUP" or "XCLAIM"
                    ? Task.FromException(new RedisServerException(RedisErrorKind.ReadOnly, CommandFlags.None, "READONLY You can't write against a read only replica."))
                    : Task.CompletedTask;
            }
        };
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        await using var subscriber = await RunningAsync(Worker(redis, clock, new ScriptedIngress(static _ => Task.CompletedTask), hostLifetime: host, states: states));

        await EventuallyAsync(() => whenReading.Count >= 3, "a few attempts");
        Assert.DoesNotContain(SubscriberCondition.Receiving, whenReading);
        Volatile.Write(ref readOnly, false);
        await EventuallyAsync(() => Assert.Single(states.All).Condition is SubscriberCondition.Receiving, "the subscriber to be reported as receiving");
        host.StopApplication();
        await EventuallyAsync(() => Assert.Single(states.All).Condition is SubscriberCondition.Paused, "the subscriber to be reported as paused");
    }

    [Fact]
    public async Task AJobThatIsQueuedBeforeTheApplicationHasStarted_WaitsForTheLastOfItsServices()
    {
        // A host starts its services one after the other, and says so behind the last one.
        var redis = new RedisStreamModel();
        redis.Append("job");
        var events = new ConcurrentQueue<string>();
        var states = new SubscriberStates();
        using var host = new StartingHost();
        var ingress = new ScriptedIngress(payload =>
        {
            events.Enqueue(payload);
            return Task.CompletedTask;
        });

        await using var subscriber = await RunningAsync(Worker(redis, TimeProvider.System, ingress, hostLifetime: host, states: states));
        await EventuallyAsync(() => !events.IsEmpty || states.All is [{ Condition: SubscriberCondition.Paused }], "the subscriber to wait");
        events.Enqueue("the last service has started");
        Assert.Empty(redis.Commands);
        host.Start();

        await EventuallyAsync(() => events.Count == 2, "the job to run");
        Assert.Equal(["the last service has started", "job"], events);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARunThatFails_IsAWarningWhileTheJobRunsAgain_AndAnErrorTheLastTime(bool deadLetters)
    {
        var clock = new VirtualTimeProvider();
        var redis = new RedisStreamModel(clock);
        redis.Append("job");
        var logs = new RecordingLogger<RedisWorkerSubscriber>();
        var failure = new InvalidOperationException("never works");
        var ingress = new ScriptedIngress(_ => Task.FromException(failure));

        await using var host = await RunningAsync(
            Worker(redis, clock, ingress, static options => options.MaxDeliveryAttempts = 3, logs, configureTransport: options => options.DeadLetterEnabled = deadLetters));
        await EventuallyAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(5));
                return redis.Pending.Count == 0 && logs.Lines.Count(line => line.Failure == failure) >= 3;
            },
            "the job to be given up");
        Assert.Equal(3, ingress.Started.Count);

        var lines = logs.Lines.Where(line => line.Failure == failure).ToArray();
        Assert.Equal([LogLevel.Warning, LogLevel.Warning, LogLevel.Error], lines.Select(static line => line.Level));
        Assert.All(lines, static line => Assert.Contains("1-0", line.Text, StringComparison.Ordinal));
        Assert.Contains("attempt 2", lines[1].Text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ASubscriberThatIsStoppedBeforeTheApplicationHasStarted_AsksRedisForNothing()
    {
        // The start has failed, maybe because Redis is away: each command would hold the stop up for its whole time.
        var redis = new RedisStreamModel();
        redis.Append("job");
        var states = new SubscriberStates();
        using var host = new StartingHost();
        var ingress = new ScriptedIngress(static _ => Task.CompletedTask);
        await using (await RunningAsync(Worker(redis, TimeProvider.System, ingress, hostLifetime: host, states: states)))
            await EventuallyAsync(() => states.All is [{ Condition: SubscriberCondition.Paused }], "the subscriber to wait");

        Assert.Empty(redis.Commands);
        Assert.Empty(ingress.Started);
        Assert.Empty(states.All);
    }

    /// <summary>
    /// Every "asyncresponse.transport.dead_lettered" that is counted on the execution context of the test that has created it. The meter
    /// belongs to the process, and other tests run beside this one.
    /// </summary>
    private sealed class DeadLetterCounter : IDisposable
    {
        private static readonly AsyncLocal<DeadLetterCounter?> _current = new();
        private readonly MeterListener _listener = new();
        private readonly ConcurrentQueue<string> _counted = new();

        public DeadLetterCounter()
        {
            _current.Value = this;
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.transport.dead_lettered")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (_current.Value != this)
                    return;

                string? transport = null, role = null;
                foreach (var tag in tags)
                {
                    if (tag.Key == "transport")
                        transport = tag.Value as string;
                    if (tag.Key == "role")
                        role = tag.Value as string;
                }

                for (var i = 0; i < value; i++)
                    _counted.Enqueue($"{transport}/{role}");
            });
            _listener.Start();
        }

        public IReadOnlyCollection<string> Counted => _counted;

        public void Dispose() => _listener.Dispose();
    }

    /// <summary>An application that is still starting.</summary>
    private sealed class StartingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _started = new();

        public CancellationToken ApplicationStarted => _started.Token;

        public CancellationToken ApplicationStopping => CancellationToken.None;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void Start() => _started.Cancel();

        public void StopApplication()
        {
        }

        public void Dispose() => _started.Dispose();
    }
}

/// <summary>What the Redis transport tests of this round share: subscribers over <see cref="RedisStreamModel"/>, and ways to wait.</summary>
internal static class RedisTransportRig
{
    public static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What a durable flow does while a step waits for its answer.</summary>
    public static async Task WaitWithoutAPlaceAsync(Task until)
    {
        var slot = DeliverySlot.Current;
        slot?.Leave();
        await until;
        if (slot is not null)
            await slot.ReturnAsync(CancellationToken.None);
    }

    public static RedisServerException Loading() => new(RedisErrorKind.Loading, CommandFlags.None, "LOADING Redis is loading the dataset in memory");

    public static RedisConnectionException ConnectionLost()
        => new(ConnectionFailureType.SocketFailure, CommandFlags.None, "the connection was lost", null, CommandStatus.WaitingToBeSent);

    /// <summary>For <see cref="RedisStreamModel.Before"/>: these commands fail, every time.</summary>
    public static Func<string, string?, Task> RefuseWith(Exception failure, params string[] commands)
        => (command, _) => commands.Contains(command) ? Task.FromException(failure) : Task.CompletedTask;

    /// <summary>One background worker, 20 s for the drain, and what is reported.</summary>
    public static RedisSubscriberOptions EarlyAck(ConcurrentQueue<RedisBackgroundFailureContext> reports)
        => new RedisSubscriberOptions
        {
            OnBackgroundFailure = failure =>
            {
                reports.Enqueue(failure);
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(1, 32, TimeSpan.FromSeconds(20));

    public static RedisMessageDispatcher Dispatcher(
        IRedisStreamDatabase redis,
        TimeProvider clock,
        RedisSubscriberOptions options,
        Func<RedisStreamDelivery, CancellationToken, Task> handler,
        ILogger? logger = null,
        Action<RedisAsyncResponseTransportOptions>? configure = null,
        RedisSubscriberRole role = RedisSubscriberRole.Worker)
    {
        var transport = new RedisAsyncResponseTransportOptions();
        configure?.Invoke(transport);
        return RedisMessageDispatcher.Create(handler, redis, transport, options, logger ?? NullLogger.Instance, "the-stream", "group", role, clock);
    }

    public static RedisStreamDelivery Delivery(string id, int attempt = 1, string payload = "job")
        => new("the-stream", "group", id, payload, "corr", attempt, RedisStreamModel.Entry(id, payload, "corr"));

    public static RedisWorkerSubscriber Worker(
        IRedisStreamDatabase redis,
        TimeProvider clock,
        IAsyncResponseIngress ingress,
        Action<RedisSubscriberOptions>? configure = null,
        ILogger<RedisWorkerSubscriber>? logger = null,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null,
        Action<RedisAsyncResponseTransportOptions>? configureTransport = null)
        => new(Configured(static options => options.WorkerSubscriber, configure, configureTransport), redis, ingress, logger ?? NullLogger<RedisWorkerSubscriber>.Instance, hostLifetime, states) { Clock = clock };

    public static RedisResponseIngressSubscriber Responses(
        IRedisStreamDatabase redis,
        TimeProvider clock,
        ScriptedIngress ingress,
        Action<RedisSubscriberOptions>? configure = null)
        => new(Configured(static options => options.ResponseSubscriber, configure), redis, ingress, NullLogger<RedisResponseIngressSubscriber>.Instance) { Clock = clock };

    private static IOptions<RedisAsyncResponseTransportOptions> Configured(
        Func<RedisAsyncResponseTransportOptions, RedisSubscriberOptions> role,
        Action<RedisSubscriberOptions>? configure,
        Action<RedisAsyncResponseTransportOptions>? configureTransport = null)
    {
        var options = new RedisAsyncResponseTransportOptions
        {
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(10),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(50)
        };
        var subscriber = role(options);
        subscriber.EmptyPollDelay = TimeSpan.FromMilliseconds(5);
        configure?.Invoke(subscriber);
        configureTransport?.Invoke(options);
        return Options.Create(options);
    }

    public static async Task<IAsyncDisposable> RunningAsync(BackgroundService subscriber)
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

    /// <summary>Disposes a dispatcher whose workers may be waiting for <paramref name="clock"/>.</summary>
    public static async Task DisposeAsync(RedisMessageDispatcher dispatcher, VirtualTimeProvider clock)
    {
        var disposal = dispatcher.DisposeAsync().AsTask();
        await DriveAsync(clock, () => disposal.IsCompleted);
        await disposal;
    }

    /// <summary>The same for an <c>await using</c>, also when the test has failed in the middle.</summary>
    public static IAsyncDisposable DisposedAtTheEnd(RedisMessageDispatcher dispatcher, VirtualTimeProvider clock) => new Disposal(dispatcher, clock);

    private sealed class Disposal(RedisMessageDispatcher dispatcher, VirtualTimeProvider clock) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() => await RedisTransportRig.DisposeAsync(dispatcher, clock);
    }

    public static Task EventuallyAsync(Func<bool> condition, string what) => EventuallyAsync(condition, () => what);

    public static async Task EventuallyAsync(Func<bool> condition, Func<string> what)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"Waited in vain for {what()}.");
            await Task.Delay(5);
        }
    }

    /// <summary>
    /// Moves the clock from one timer to the next, whenever one is armed, until <paramref name="done"/>. Not past
    /// <paramref name="notPast"/>, for what has to be over by then.
    /// </summary>
    public static async Task DriveAsync(VirtualTimeProvider clock, Func<bool> done, DateTimeOffset? notPast = null)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!done())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"Nothing more happens. The clock stands at {clock.GetUtcNow():O}, the next timer is due at {clock.NextTimerDueAt:O}.");
            if (clock.NextTimerDueAt is { } due && (notPast is null || due <= notPast))
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }
    }
}

/// <summary>What the subscribers hand their messages to, and the payloads in the order in which they came.</summary>
internal sealed class ScriptedIngress(Func<string, Task> handle) : IAsyncResponseIngress
{
    private readonly ConcurrentQueue<string> _started = new();

    public IReadOnlyCollection<string> Started => _started;

    public bool IsOverInboundBudget(string messageJson) => false;

    public Task HandleWorkerMessageAsync(string messageJson)
    {
        _started.Enqueue(messageJson);
        return handle(messageJson);
    }

    public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => HandleWorkerMessageAsync(messageJson);
}

/// <summary>Every line with its level and exception.</summary>
internal sealed class RecordingLogger<T> : ILogger<T>
{
    private readonly ConcurrentQueue<(LogLevel Level, string Text, Exception? Failure)> _lines = new();

    public IReadOnlyCollection<(LogLevel Level, string Text, Exception? Failure)> Lines => _lines;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull
        => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        => _lines.Enqueue((logLevel, formatter(state, exception), exception));
}

/// <summary>
/// One stream and its consumer group as Redis keeps them. An entry that is read or claimed is counted and belongs to the
/// reader until it is settled, and another claim takes it only once it has been idle for long enough. A command takes
/// effect also when its caller waits no longer for the reply, as with the real client. The dead-letter stream is a list of
/// its own.
/// </summary>
internal sealed class RedisStreamModel(TimeProvider? timeProvider = null) : IRedisStreamDatabase
{
    private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;
    private readonly object _gate = new();
    private readonly List<Item> _items = [];
    private readonly HashSet<string> _consumers = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _markers = new(StringComparer.Ordinal);
    private readonly List<IReadOnlyDictionary<string, string>> _deadLetters = [];
    private readonly List<string> _commands = [];
    private int _numbers;

    private sealed class Item(int number, string payload, string correlationId)
    {
        public string Id { get; } = $"{number}-0";
        public StreamEntry Entry { get; } = RedisStreamModel.Entry($"{number}-0", payload, correlationId);

        /// <summary>Whose pending list the entry is in; <c>null</c> while nobody has read it.</summary>
        public string? Consumer { get; set; }

        public int Deliveries { get; set; }
        public long DeliveredAt { get; set; }
    }

    /// <summary>Runs before a command takes effect, given its name and the one entry that it names. It fails the command by throwing.</summary>
    public Func<string, string?, Task>? Before { get; set; }

    /// <summary>The same between the effect and the reply.</summary>
    public Func<string, string?, Task>? After { get; set; }

    public bool GroupExists { get; set; } = true;

    /// <summary>The ids that nobody has read, in their order.</summary>
    public IReadOnlyList<string> Unread => Locked(() => _items.Where(static item => item.Consumer is null).Select(static item => item.Id).ToArray());

    /// <summary>The ids that somebody has read and nobody has settled, in their order.</summary>
    public IReadOnlyList<string> Pending => Locked(() => _items.Where(static item => item.Consumer is not null).Select(static item => item.Id).ToArray());

    /// <summary>Those that a claim with <paramref name="minIdle"/> would get.</summary>
    public IReadOnlyList<string> Free(TimeSpan minIdle)
        => Locked(() => _items.Where(item => item.Consumer is not null && IdleFor(item) >= minIdle).Select(static item => item.Id).ToArray());

    /// <summary>How often the pending entry counts as delivered.</summary>
    public int DeliveriesOf(string id) => Locked(() => _items.Single(item => item.Id == id && item.Consumer is not null).Deliveries);

    /// <summary>Whose pending list the entry is in.</summary>
    public string? ConsumerOf(string id) => Locked(() => _items.Single(item => item.Id == id).Consumer);

    /// <summary>The consumers that the group knows.</summary>
    public IReadOnlyList<string> Consumers => Locked(() => _consumers.Order(StringComparer.Ordinal).ToArray());

    /// <summary>The fields of every dead-letter copy.</summary>
    public IReadOnlyList<IReadOnlyDictionary<string, string>> DeadLetters => Locked(() => _deadLetters.ToArray());

    /// <summary>Every command, as "COMMAND" or "COMMAND id".</summary>
    public IReadOnlyList<string> Commands => Locked(() => _commands.ToArray());

    /// <summary>How often the command was sent in exactly that form.</summary>
    public int Count(string command) => Locked(() => _commands.Count(sent => sent == command));

    public static StreamEntry Entry(string id, string payload, string correlationId)
        => new(id, [new NameValueEntry("payload", payload), new NameValueEntry("correlationId", correlationId)]);

    /// <summary>A new entry, which nobody has read.</summary>
    public string Append(string payload, string correlationId = "corr")
        => Locked(() =>
        {
            var item = new Item(++_numbers, payload, correlationId);
            _items.Add(item);
            return item.Id;
        });

    /// <summary>An entry that a consumer has read, and has not settled for as long as <paramref name="idle"/>.</summary>
    public string AddIdle(string payload, TimeSpan idle, int deliveries = 1)
        => Locked(() =>
        {
            var item = new Item(++_numbers, payload, "corr") { Consumer = "a consumer that has gone", Deliveries = deliveries, DeliveredAt = Ago(idle) };
            _items.Add(item);
            return item.Id;
        });

    public Task<RedisValue> StreamAddAsync(RedisKey stream, NameValueEntry[] values, long? maxLength, bool useApproximateMaxLength, CancellationToken cancellationToken)
        => RunAsync("XADD", null, cancellationToken, () => AddDeadLetter(values));

    public Task<RedisValue> StreamAddTrimmedOnceAsync(
        RedisKey stream, RedisKey dedupKey, TimeSpan dedupTtl, NameValueEntry[] values, long? maxLength, bool useApproximateMaxLength, CancellationToken cancellationToken)
        => RunAsync("XADD ONCE", null, cancellationToken, () =>
        {
            var marker = dedupKey.ToString();
            if (_markers.TryGetValue(marker, out var expiresAt) && _clock.GetTimestamp() < expiresAt)
                return RedisValue.Null;

            _markers[marker] = Ago(-dedupTtl);
            return AddDeadLetter(values);
        });

    public Task<bool> StreamCreateConsumerGroupAsync(RedisKey stream, RedisValue groupName, RedisValue position, bool createStream, CancellationToken cancellationToken)
        => RunAsync("XGROUP CREATE", null, cancellationToken, () =>
        {
            if (GroupExists)
                throw new RedisServerException(RedisErrorKind.Unknown, CommandFlags.None, "BUSYGROUP Consumer Group name already exists");

            return GroupExists = true;
        });

    public Task<StreamEntry[]> StreamReadGroupAsync(RedisKey stream, RedisValue groupName, RedisValue consumerName, int count, CancellationToken cancellationToken)
        => RunAsync("XREADGROUP", null, cancellationToken, () =>
        {
            RequireGroup(stream, groupName);
            _consumers.Add(consumerName.ToString());
            var read = _items.Where(static item => item.Consumer is null).Take(count).ToArray();
            foreach (var item in read)
                (item.Consumer, item.Deliveries, item.DeliveredAt) = (consumerName.ToString(), 1, _clock.GetTimestamp());
            return read.Select(static item => item.Entry).ToArray();
        });

    public Task<long> StreamAcknowledgeAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
        => RunAsync("XACK", messageId.ToString(), cancellationToken, () => Settle(messageId));

    public Task<long> StreamAcknowledgeAndDeleteAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
        => RunAsync("XACK+XDEL", messageId.ToString(), cancellationToken, () => Settle(messageId));

    public Task<long> StreamDeleteAsync(RedisKey stream, RedisValue messageId, CancellationToken cancellationToken)
        => RunAsync("XDEL", messageId.ToString(), cancellationToken, static () => 0L);

    public Task<StreamPendingMessageInfo[]> StreamPendingMessagesAsync(
        RedisKey stream, RedisValue groupName, int count, RedisValue consumerName, RedisValue? minId, RedisValue? maxId, long minIdleTimeInMilliseconds, CancellationToken cancellationToken)
        => RunAsync("XPENDING", minId is not null && minId == maxId ? minId.ToString() : null, cancellationToken, () =>
        {
            RequireGroup(stream, groupName);
            return _items
                .Where(item => item.Consumer is not null
                    && IsInRange(item.Id, minId, maxId)
                    && IdleFor(item) >= TimeSpan.FromMilliseconds(minIdleTimeInMilliseconds))
                .Take(count)
                .Select(item => PendingInfo(item.Id, item.Consumer!, (long)IdleFor(item).TotalMilliseconds, item.Deliveries))
                .ToArray();
        });

    public Task<StreamEntry[]> StreamClaimAsync(
        RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
        => RunAsync("XCLAIM", Only(messageIds), cancellationToken, () => Claimed(messageIds, consumerName, TimeSpan.FromMilliseconds(minIdleTimeInMilliseconds), TimeSpan.Zero, static item => item.Deliveries + 1)
            .Select(static item => item.Entry)
            .ToArray());

    public Task<RedisValue[]> StreamClaimIdsOnlyAsync(
        RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
        => RunAsync("XCLAIM JUSTID", Only(messageIds), cancellationToken, () => IdsOf(Claimed(messageIds, consumerName, TimeSpan.Zero, TimeSpan.Zero, static item => item.Deliveries)));

    public Task<RedisValue[]> StreamClaimIdsOnlyAsync(
        RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, int deliveryCount, CancellationToken cancellationToken)
        => RunAsync("XCLAIM RETRYCOUNT", Only(messageIds), cancellationToken, () => IdsOf(Claimed(messageIds, consumerName, TimeSpan.Zero, TimeSpan.Zero, _ => deliveryCount)));

    public Task<RedisValue[]> StreamGiveBackAsync(
        RedisKey stream, RedisValue groupName, RedisValue consumerName, RedisValue[] messageIds, TimeSpan idle, int deliveryCount, CancellationToken cancellationToken)
        => RunAsync("GIVE BACK", Only(messageIds), cancellationToken, () => IdsOf(Claimed(messageIds, consumerName, TimeSpan.Zero, idle, _ => deliveryCount)));

    public Task<bool> TryDeleteIdleConsumerAsync(RedisKey stream, RedisValue groupName, RedisValue consumerName, CancellationToken cancellationToken)
        => RunAsync("XGROUP DELCONSUMER", null, cancellationToken, () => !_items.Exists(item => item.Consumer == consumerName.ToString()) && _consumers.Remove(consumerName.ToString()));

    private Item[] Claimed(RedisValue[] messageIds, RedisValue consumerName, TimeSpan minIdle, TimeSpan idle, Func<Item, int> deliveries)
    {
        var claimed = _items.Where(item => item.Consumer is not null && messageIds.Contains((RedisValue)item.Id) && IdleFor(item) >= minIdle).ToArray();
        foreach (var item in claimed)
        {
            _consumers.Add(consumerName.ToString());
            (item.Consumer, item.Deliveries, item.DeliveredAt) = (consumerName.ToString(), deliveries(item), Ago(idle));
        }

        return claimed;
    }

    private static RedisValue[] IdsOf(Item[] items) => Array.ConvertAll(items, static item => (RedisValue)item.Id);

    private static string? Only(RedisValue[] messageIds) => messageIds.Length == 1 ? messageIds[0].ToString() : null;

    /// <summary>Whether an id of the form "milliseconds-sequence" is in the range, both ends included; <c>null</c> for no end.</summary>
    public static bool IsInRange(RedisValue id, RedisValue? minId, RedisValue? maxId)
    {
        return (minId is not { } first || Parts(id).CompareTo(Parts(first)) >= 0) && (maxId is not { } last || Parts(id).CompareTo(Parts(last)) <= 0);

        static (ulong Milliseconds, ulong Sequence) Parts(RedisValue value)
        {
            var parts = value.ToString().Split('-');
            return (ulong.Parse(parts[0]), ulong.Parse(parts[1]));
        }
    }

    private RedisValue AddDeadLetter(NameValueEntry[] values)
    {
        _deadLetters.Add(values.ToDictionary(static field => field.Name.ToString(), static field => field.Value.ToString()));
        return $"{_deadLetters.Count}-0";
    }

    private long Settle(RedisValue messageId) => _items.RemoveAll(item => item.Consumer is not null && item.Id == messageId.ToString());

    private void RequireGroup(RedisKey stream, RedisValue groupName)
    {
        if (!GroupExists)
            throw new RedisServerException(RedisErrorKind.Unknown, CommandFlags.None, $"NOGROUP No such key '{stream}' or consumer group '{groupName}'");
    }

    private TimeSpan IdleFor(Item item) => _clock.GetElapsedTime(item.DeliveredAt);

    private long Ago(TimeSpan time) => _clock.GetTimestamp() - (long)(time.TotalSeconds * _clock.TimestampFrequency);

    private Task<T> RunAsync<T>(string command, string? id, CancellationToken cancellationToken, Func<T> takeEffect)
    {
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<T>(cancellationToken);

        Locked(() => _commands.Add(id is null ? command : $"{command} {id}"));
        return SendAsync().WaitAsync(cancellationToken);

        async Task<T> SendAsync()
        {
            if (Before is { } before)
                await before(command, id);
            var reply = Locked(takeEffect);
            if (After is { } after)
                await after(command, id);
            return reply;
        }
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

    private static StreamPendingMessageInfo PendingInfo(string id, string consumer, long idle, int deliveries)
        => (StreamPendingMessageInfo)PendingConstructor.Invoke([(RedisValue)id, (RedisValue)consumer, idle, deliveries]);

    private static readonly ConstructorInfo PendingConstructor = typeof(StreamPendingMessageInfo).GetConstructor(
        BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
        [typeof(RedisValue), typeof(RedisValue), typeof(long), typeof(int)])!;
}
