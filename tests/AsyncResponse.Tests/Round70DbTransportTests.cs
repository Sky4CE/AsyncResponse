using AsyncResponse.Conformance;
using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Moq;
using Npgsql;
using System.Collections.Concurrent;
using System.Reflection;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// What the subscribers of the database transports do with several deliveries at once: a job that only waits
/// lets the next one run, responses to different waits are handled side by side, and those to one wait in order.
/// </summary>
public sealed class Round70DbTransportTests
{
    /// <summary>
    /// A flow that waits for an answer holds its delivery, for days if need be. The queue behind it goes on.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AJobThatOnlyWaits_LetsTheNextOneRun(Provider provider)
    {
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = DbQueueRig.Create(provider);
        rig.Handler = async (job, _) =>
        {
            if (job != "waits")
                return;

            // What the flow engine does around a wait.
            DeliverySlot.Current?.Leave();
            await answer.Task;
            await (DeliverySlot.Current?.ReturnAsync(CancellationToken.None) ?? Task.CompletedTask);
        };
        rig.Enqueue("waits");
        rig.Enqueue("runs");

        await rig.StartAsync();
        try
        {
            await rig.EventuallyAsync(() => rig.Settled.Contains("ack runs"), "the second job has run while the first one only waited");
            Assert.DoesNotContain("ack waits", rig.Settled);
            answer.SetResult();
            await rig.EventuallyAsync(() => rig.Settled.Contains("ack waits"), "the first job has gone on after its answer");
        }
        finally
        {
            answer.TrySetResult(); // or the stop waits for it, and hides what went wrong
        }
    }

    /// <summary>The control: jobs that do run, run one at a time.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task JobsThatRun_StillRunOneAtATime(Provider provider)
    {
        const int jobs = 12;
        var running = 0;
        var together = 0;
        await using var rig = DbQueueRig.Create(provider);
        rig.Handler = async (_, _) =>
        {
            if (Interlocked.Increment(ref running) > 1)
                Interlocked.Increment(ref together);
            await Task.Delay(1);
            Interlocked.Decrement(ref running);
        };
        for (var job = 0; job < jobs; job++)
            rig.Enqueue($"job {job}");

        await rig.StartAsync();

        await rig.EventuallyAsync(() => rig.Settled.Length == jobs, "every job has run");
        Assert.Equal(0, together);
        Assert.Equal([.. Enumerable.Range(0, jobs).Select(static job => $"ack job {job}")], rig.Settled);
    }

    /// <summary>
    /// A response is settled once its waiter has confirmed it, which takes a poll interval and more. Sixteen of
    /// them wait for that at the same time.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ResponsesToDifferentWaits_AreHandledSideBySide(Provider provider)
    {
        const int responses = 16;
        var begun = 0;
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = DbQueueRig.Create(provider, new() { Responses = true });
        rig.Handler = (_, _) =>
        {
            if (Interlocked.Increment(ref begun) == responses)
                all.TrySetResult();
            return all.Task;
        };
        for (var response = 0; response < responses; response++)
            rig.Enqueue($"response {response}", correlationId: $"wait {response}");

        await rig.StartAsync();
        try
        {
            await rig.EventuallyAsync(() => rig.Settled.Length == responses, $"{responses} responses are handled at once");
        }
        finally
        {
            all.TrySetResult();
        }
    }

    /// <summary>
    /// The progress messages and the answer of one operation reach its waiter in the order in which they were
    /// taken from the queue. The id that decides about it is read from the message once.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ResponsesToOneWait_KeepTheirOrder_WhileOthersPassThem(Provider provider)
    {
        var order = new ConcurrentQueue<string>();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = DbQueueRig.Create(provider, new() { Responses = true });
        rig.Handler = async (response, correlationId) =>
        {
            order.Enqueue($"{response} begins under {correlationId}");
            if (response == "a1")
                await first.Task;
            order.Enqueue($"{response} ends");
        };
        rig.Enqueue("a1", correlationId: "a");
        rig.Enqueue("a2", correlationId: "a");
        rig.Enqueue("b1", correlationId: "b");

        await rig.StartAsync();
        try
        {
            await rig.EventuallyAsync(() => rig.Settled.Contains("ack b1"), "the response to another wait has passed the one that is held up");
            first.SetResult();
            await rig.EventuallyAsync(() => rig.Settled.Length == 3, "every response is handled");
        }
        finally
        {
            first.TrySetResult();
        }

        // Each begins on a thread of its own, so the two that need not wait may do so in either order.
        Assert.Equal(["a1 begins under a", "a1 ends", "a2 begins under a", "a2 ends"], order.Where(static entry => entry.StartsWith('a')));
        Assert.Equal(["b1 begins under b", "b1 ends"], order.Where(static entry => entry.StartsWith('b')));
        Assert.Equal(3, rig.BudgetQuestions);
    }
}

/// <summary>
/// How long a stop, and the end of a handler, wait for the database driver: no longer than the library's own
/// limits, whatever the driver does with a cancelled call.
/// </summary>
public sealed class Round70DbTransportStopTests
{
    /// <summary>
    /// The server has gone without a word while a claim is on its way. Npgsql ends such a claim only at its own
    /// command timeout, and whoever trips its token may have to wait for a second connection. A stop waits for
    /// neither. Ten minutes stand for the driver's limits here.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    public async Task AStopDuringASilentOutage_DoesNotWaitForTheDriver(Provider provider, bool sessionIsResetFirst)
    {
        await using var rig = DbQueueRig.Create(provider, new() { BehindProxy = true, ResetsSessions = sessionIsResetFirst });
        await rig.StartAsync();
        await rig.EventuallyAsync(() => rig.Claims >= 3, "the subscriber polls");

        await rig.SilenceTheServerAsync();

        // On another thread: the thread that stops the subscriber must not be held either.
        await Task.Run(() => rig.StopAsync()).WaitAsync(DbQueueRig.HangGuard);
    }

    /// <summary>
    /// A renewal whose connection has died is given up after a third of the lease, although the driver goes on
    /// with it, and repeated while the lease still holds.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ARenewalThatTheDriverDoesNotLetGo_IsRepeatedWithinTheLease(Provider provider)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewals = 0;
        await using var rig = new DbDispatcherRig(provider, () => release.Task)
        {
            Renew = _ => Interlocked.Increment(ref renewals) == 1
                ? new ValueTask<bool>(new TaskCompletionSource<bool>().Task)
                : ValueTask.FromResult(true)
        };

        var handling = rig.HandleAsync();
        await rig.WalkAsync(() => Volatile.Read(ref renewals) >= 2, upTo: TimeSpan.FromSeconds(29));

        Assert.True(Volatile.Read(ref renewals) >= 2, $"Only {renewals} renewal(s) after {rig.Elapsed}.");
        release.SetResult();
        await handling.WaitAsync(DbQueueRig.HangGuard);
    }

    /// <summary>
    /// Npgsql may block the thread that cancels a call: it opens a connection there. A finished job is
    /// acknowledged without waiting for that.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AFinishedJob_IsAcknowledged_WhileTheCancellationOfARenewalBlocks(Provider provider)
    {
        using var unblock = new ManualResetEventSlim();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(provider, () => release.Task)
        {
            Renew = token =>
            {
                token.Register(() => unblock.Wait());
                renewing.TrySetResult();
                return new ValueTask<bool>(new TaskCompletionSource<bool>().Task);
            }
        };

        try
        {
            var handling = rig.HandleAsync();
            await rig.WalkAsync(() => renewing.Task.IsCompleted, upTo: TimeSpan.FromSeconds(11));
            Assert.True(renewing.Task.IsCompleted);

            release.SetResult();
            await handling.WaitAsync(DbQueueRig.HangGuard);
            Assert.Equal(1, rig.Acks);
        }
        finally
        {
            unblock.Set();
        }
    }

    /// <summary>
    /// What startup validation counts for a stop has nothing to do with the lease. So an acknowledgement that
    /// does not get through is given up after five seconds then, with a lease of five minutes as well.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task AnAckThatDoesNotGetThrough_AtAStop_GetsNoMoreTimeThanTheStopCounts(Provider provider, bool earlyAck)
    {
        await using var rig = new DbDispatcherRig(provider, static () => Task.CompletedTask, new() { LockTimeout = TimeSpan.FromMinutes(5), EarlyAck = earlyAck })
        {
            Ack = static () => throw new TimeoutException("the round trip was lost")
        };
        rig.StopTheSubscriber();

        var handling = rig.HandleAsync();
        await rig.WalkAsync(() => handling.IsCompleted, upTo: TimeSpan.FromMinutes(5));

        await handling.WaitAsync(DbQueueRig.HangGuard);
        Assert.InRange(rig.Elapsed, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(5));
    }

    /// <summary>The same for the release of a delivery that a stopping host does not start: one try, without an answer.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AReleaseWithoutAnAnswer_AtAStop_GetsNoMoreTimeThanTheStopCounts(Provider provider)
    {
        await using var rig = new DbDispatcherRig(provider, static () => Task.CompletedTask, new() { LockTimeout = TimeSpan.FromMinutes(5) })
        {
            Release = static _ => new ValueTask(new TaskCompletionSource().Task)
        };
        rig.StopTheHost();

        var handling = rig.HandleAsync();
        await rig.WalkAsync(() => handling.IsCompleted, upTo: TimeSpan.FromMinutes(5));

        await handling.WaitAsync(DbQueueRig.HangGuard);
        Assert.Equal(TimeSpan.FromSeconds(5), rig.Elapsed);
    }

    /// <summary>And for the burial of a job that has used up its attempts, in a transaction that gets no answer.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql, 1)]
    [InlineData(Provider.SqlServer, 1)]
    [InlineData(Provider.MongoDb, 1)]
    [InlineData(Provider.PostgreSql, 9)]
    public async Task ABurialWithoutAnAnswer_AtAStop_GetsNoMoreTimeThanTheStopCounts(Provider provider, int attempt)
    {
        await using var rig = new DbDispatcherRig(provider, static () => throw new InvalidOperationException("handler failed"), new() { MaxDeliveryAttempts = 1 })
        {
            Bury = static (_, _, _) => new ValueTask<bool>(new TaskCompletionSource<bool>().Task)
        };
        rig.StopTheSubscriber();

        var handling = rig.HandleAsync(attempt);
        await rig.WalkAsync(() => handling.IsCompleted, upTo: TimeSpan.FromMinutes(5));

        await handling.WaitAsync(DbQueueRig.HangGuard);
        Assert.Equal(TimeSpan.FromSeconds(5), rig.Elapsed);
        Assert.Equal(0, rig.Releases); // the burial may still get through
    }

    /// <summary>
    /// A burial that fails is followed by a release, so that the row comes back soon. At a stop there is no time for
    /// a second settlement: the row comes back when its lease ends.
    /// </summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 0)]
    public async Task ABurialThatFails_IsFollowedByARelease_UnlessTheSubscriberStops(bool stopping, int releases)
    {
        await using var rig = new DbDispatcherRig(Provider.PostgreSql, static () => throw new InvalidOperationException("handler failed"), new() { MaxDeliveryAttempts = 1 })
        {
            Bury = static (_, _, _) => ValueTask.FromResult(false)
        };
        if (stopping)
            rig.StopTheSubscriber();

        await rig.HandleAsync().WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(releases, rig.Releases);
    }
}

/// <summary>
/// What becomes of a delivery that is claimed but has to wait for its turn, how many run at once, and what a
/// stop waits for.
/// </summary>
public sealed class Round70DbTransportTurnTests
{
    /// <summary>
    /// The row of a response that waits behind another one goes to a peer meanwhile. It is that one's then, and is
    /// neither started nor settled here.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task ADeliveryWhoseLeaseEndsWhileItWaits_IsNotStarted(Provider provider, bool renewalsOnlyFail)
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(provider, name => name == "first" ? first.Task : Task.CompletedTask, new() { Responses = true, MaxConcurrency = 2 })
        {
            RenewOf = name => name == "first" ? ValueTask.FromResult(true)
                : renewalsOnlyFail ? throw new TimeoutException("the round trip was lost")
                : ValueTask.FromResult(false)
        };
        await rig.DispatchAsync("first", key: "wait").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 1, "the first delivery is worked on");
        await rig.DispatchAsync("second", key: "wait").WaitAsync(DbQueueRig.HangGuard);

        bool IsDropped() => rig.Log.Messages.Any(static line => line.Contains("lost its lease while it waited for its turn", StringComparison.Ordinal));
        await rig.WalkAsync(IsDropped, upTo: TimeSpan.FromSeconds(90));

        // A renewal that finds the row gone ends the wait at once; one that only fails, no sooner than the lease ends.
        Assert.True(IsDropped(), $"Still waiting after {rig.Elapsed}.");
        Assert.InRange(rig.Elapsed, TimeSpan.FromSeconds(renewalsOnlyFail ? 30 : 10), TimeSpan.FromSeconds(90));
        first.SetResult();
        await rig.StopAsync().WaitAsync(DbQueueRig.HangGuard);
        Assert.Equal(["first"], rig.Started);
        Assert.Equal(["ack first"], rig.Settled);
    }

    /// <summary>A renewal that fails now and then costs a waiting delivery nothing: it starts when its turn comes.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ADeliveryThatWaitsForSeveralLeases_StartsWhenItsTurnComes(Provider provider)
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewals = new ConcurrentDictionary<string, int>(); // counted for each: every third of all could be one message's every time
        await using var rig = new DbDispatcherRig(provider, name => name == "first" ? first.Task : Task.CompletedTask, new() { Responses = true, MaxConcurrency = 2 })
        {
            RenewOf = name => renewals.AddOrUpdate(name, 1, static (_, count) => count + 1) % 3 == 0 ? throw new TimeoutException("the round trip was lost") : ValueTask.FromResult(true)
        };
        await rig.DispatchAsync("first", key: "wait").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 1, "the first delivery is worked on");
        var second = rig.DispatchAsync("second", key: "wait");

        await rig.WalkAsync(() => rig.Elapsed >= TimeSpan.FromSeconds(120), upTo: TimeSpan.FromSeconds(140)); // a beat is up to 10 s
        Assert.True(rig.Elapsed >= TimeSpan.FromSeconds(120), $"Nothing due any more after {rig.Elapsed}.");
        Assert.Equal(["first"], rig.Started);
        first.SetResult();

        await second.WaitAsync(DbQueueRig.HangGuard);
        await rig.StopAsync().WaitAsync(DbQueueRig.HangGuard);
        Assert.Equal(["ack first", "ack second"], rig.Settled);
    }

    /// <summary>
    /// A stop, of the subscriber or of the whole host, does not start what has not begun. The row goes back for a
    /// live replica to take at once. The one that runs already is finished and acknowledged.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task ADeliveryThatWaitsForItsTurnAtAStop_GoesBackAtOnce(Provider provider, bool wholeHost)
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(provider, name => name == "first" ? first.Task : Task.CompletedTask, new() { Responses = true, MaxConcurrency = 2 });
        await rig.DispatchAsync("first", key: "wait").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 1, "the first delivery is worked on");
        var second = rig.DispatchAsync("second", key: "wait");

        if (wholeHost)
            rig.StopTheHost();
        else
            rig.StopTheSubscriber();
        await second.WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Settled.Length == 1, "the waiting delivery is settled");
        first.SetResult();
        await rig.StopAsync().WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(["first"], rig.Started);
        Assert.Equal(["release second after 00:00:00", "ack first"], rig.Settled);
    }

    /// <summary>
    /// The stop of a subscriber waits for a flow that waits, as it does for one that runs: the flow engine ends the
    /// wait, and its delivery is still to be settled.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AStop_WaitsForJobsThatOnlyWait(Provider provider)
    {
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(provider, _ => WaitAsync(answer.Task));
        await rig.DispatchAsync("waits").WaitAsync(DbQueueRig.HangGuard);

        rig.StopTheSubscriber();
        var stopped = rig.StopAsync();
        Assert.False(stopped.IsCompleted);
        Assert.Empty(rig.Settled);
        answer.SetResult();
        await stopped.WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(["ack waits"], rig.Settled);
    }

    /// <summary>
    /// Past the limit the operator hears that more flows wait than were meant to. The queue goes on: what they wait for may
    /// be a job in it. With a limit of zero a wait holds up the queue, as was asked for, and nothing is said.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "PostgreSQL")]
    [InlineData(Provider.SqlServer, "SQL Server")]
    [InlineData(Provider.MongoDb, "MongoDB")]
    public async Task MoreWaitsThanTheLimit_AreReported_AndOnlyALimitOfZeroHoldsUpTheQueue(Provider provider, string name)
    {
        await WaitPastTheLimitAsync(limit: 2, static (rig, name) => Assert.Contains(
            name, Assert.Single(rig.Log.Messages, static message => message.Contains("MaxWaitingJobs", StringComparison.Ordinal)), StringComparison.Ordinal));
        await WaitPastTheLimitAsync(limit: 0, static (rig, _) => Assert.DoesNotContain(
            rig.Log.Messages, static message => message.Contains("MaxWaitingJobs", StringComparison.Ordinal)));

        async Task WaitPastTheLimitAsync(int limit, Action<DbDispatcherRig, string> check)
        {
            var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var waiting = 0;
            await using var rig = new DbDispatcherRig(
                provider,
                _ =>
                {
                    var wait = WaitAsync(answer.Task);
                    Interlocked.Increment(ref waiting);
                    return wait;
                },
                new() { MaxWaitingJobs = limit });
            for (var job = 0; job < limit; job++)
                await rig.DispatchAsync($"job {job}").WaitAsync(DbQueueRig.HangGuard);
            var last = rig.DispatchAsync("last");

            try
            {
                await rig.EventuallyAsync(() => Volatile.Read(ref waiting) == limit + 1, "the last job waits as well");
                if (limit > 0)
                    await last.WaitAsync(DbQueueRig.HangGuard);
                else
                    Assert.False(last.IsCompleted);
                check(rig, name);
            }
            finally
            {
                answer.SetResult();
            }

            await last.WaitAsync(DbQueueRig.HangGuard);
        }
    }

    /// <summary>As many jobs run beside each other as the option says, and no more.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task MaxConcurrency_SaysHowManyJobsRunAtOnce(Provider provider)
    {
        var ends = new ConcurrentDictionary<string, TaskCompletionSource>();
        await using var rig = new DbDispatcherRig(provider, name => End(name).Task, new() { MaxConcurrency = 2 });

        await rig.DispatchAsync("a").WaitAsync(DbQueueRig.HangGuard);
        var next = rig.DispatchAsync("b");
        await rig.EventuallyAsync(() => rig.Started.Length == 2, "both jobs run");
        Assert.Equal(["a", "b"], rig.Started.Order());
        Assert.False(next.IsCompleted); // nothing more is claimed

        End("b").SetResult();
        await next.WaitAsync(DbQueueRig.HangGuard);
        End("a").SetResult();

        TaskCompletionSource End(string name) => ends.GetOrAdd(name, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    /// <summary>
    /// Under early ACK the background workers decide how much runs at once. The claim loop has one row in hand and
    /// pauses while the queue is full, whatever <c>MaxConcurrency</c> says.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task UnderEarlyAck_TheFullQueueStillPausesTheClaimLoop(Provider provider)
    {
        var end = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(provider, _ => end.Task, new() { Responses = true, MaxConcurrency = 16, EarlyAck = true, QueueCapacity = 1 });
        await rig.DispatchAsync("runs", key: "a").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 1, "the background worker has taken the first one");
        await rig.DispatchAsync("queued", key: "b").WaitAsync(DbQueueRig.HangGuard);

        var parked = rig.DispatchAsync("parked", key: "c");

        Assert.False(parked.IsCompleted);
        Assert.Equal(["ack runs", "ack queued"], rig.Settled);
        end.SetResult();
        await parked.WaitAsync(DbQueueRig.HangGuard);
    }

    /// <summary>
    /// In an outage the renewals of all the deliveries in hand fail together, and there can be hundreds. That is one
    /// warning; the others are there at Debug.
    /// </summary>
    [Fact]
    public async Task RenewalsThatFailTogether_AreOneWarning()
    {
        const int jobs = 5;
        var end = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(Provider.PostgreSql, _ => end.Task, new() { MaxConcurrency = jobs + 1 })
        {
            RenewOf = static _ => throw new TimeoutException("the round trip was lost")
        };
        for (var job = 0; job < jobs; job++)
            await rig.DispatchAsync($"job {job}").WaitAsync(DbQueueRig.HangGuard);

        await rig.WalkAsync(() => Count(rig.Log.Messages) >= jobs, upTo: TimeSpan.FromSeconds(20));
        end.SetResult();

        Assert.InRange(Count(rig.Log.Messages), jobs, int.MaxValue);
        Assert.Equal(1, Count(rig.Warnings));

        static int Count(IEnumerable<string> lines) => lines.Count(static line => line.StartsWith("Failed to renew the lease", StringComparison.Ordinal));
    }

    /// <summary>A response whose correlation id cannot be read fails for itself, not for the claim loop.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ACorrelationIdThatCannotBeRead_IsTheDeliverysOwnFailure(Provider provider)
    {
        await using var rig = new DbDispatcherRig(provider, static _ => throw new FormatException("no correlation id in here"), new() { Responses = true })
        {
            KeyOf = static _ => throw new FormatException("no correlation id in here")
        };

        await rig.DispatchAsync("broken").WaitAsync(DbQueueRig.HangGuard);
        await rig.StopAsync().WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(["release broken after 00:00:05"], rig.Settled);
    }

    /// <summary>
    /// The drain of an early-ACK subscriber has lapsed while a copy is still being repeated. That ends then, and the
    /// job is reported before the subscriber has stopped.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ACopyThatIsStillBeingRepeated_EndsWithTheDrain_AndTheJobIsReported(Provider provider)
    {
        var copying = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = new DbDispatcherRig(provider, static _ => throw new InvalidOperationException("handler failed"), new() { EarlyAck = true, DrainTimeout = TimeSpan.FromSeconds(8) })
        {
            Bury = async (_, _, stopping) =>
            {
                copying.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, stopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                return false;
            }
        };
        await rig.DispatchAsync("job").WaitAsync(DbQueueRig.HangGuard);
        await copying.Task.WaitAsync(DbQueueRig.HangGuard);

        rig.StopTheSubscriber();
        await rig.StopAsync().WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(["job"], rig.Reported);
    }

    /// <summary>
    /// The database is away when the drain lapses, so no copy of the jobs that are still queued gets through. They
    /// use up no more than half of the time that is left, and the other half is for the reports: each holds its job,
    /// and takes a moment here, as a call to somewhere else does. So nothing is lost when the stop is over.
    /// </summary>
    [Fact]
    public async Task CopiesThatGetNowhereAtAStop_LeaveTimeToReportEveryJob()
    {
        var end = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // In real time: an eighth of it is for the reports. That is two seconds, for what takes 150 ms on a machine with nothing else to do.
        await using var rig = new DbDispatcherRig(Provider.PostgreSql, _ => end.Task, new() { EarlyAck = true, QueueCapacity = 8, DrainTimeout = TimeSpan.FromSeconds(16) })
        {
            Bury = static (_, _, _) => new ValueTask<bool>(new TaskCompletionSource<bool>().Task),
            Reporting = static () => Task.Delay(50)
        };
        await rig.DispatchAsync("runs").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 1, "the background worker has taken the first one");
        for (var job = 0; job < 3; job++)
            await rig.DispatchAsync($"queued {job}").WaitAsync(DbQueueRig.HangGuard);

        rig.StopTheSubscriber();
        await rig.StopAsync().WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(["queued 0", "queued 1", "queued 2"], rig.Reported);
        Assert.DoesNotContain(rig.Log.Messages, static message => message.Contains("are lost at process exit", StringComparison.Ordinal));
        end.SetResult();
    }

    /// <summary>A job runs alone unless somebody says otherwise; responses do not. Impossible numbers fail at startup.</summary>
    [Fact]
    public void TheNumbersOfPlaces_HaveTheirDefaults_AndAreChecked()
    {
        var postgreSql = new PostgreSqlAsyncResponseTransportOptions();
        var sqlServer = new SqlServerAsyncResponseTransportOptions { ConnectionString = "Server=unused" };
        var mongoDb = new MongoDbAsyncResponseTransportOptions();
        Assert.Equal((1, 256), (postgreSql.WorkerSubscriber.MaxConcurrency, postgreSql.WorkerSubscriber.MaxWaitingJobs));
        Assert.Equal((1, 256), (sqlServer.WorkerSubscriber.MaxConcurrency, sqlServer.WorkerSubscriber.MaxWaitingJobs));
        Assert.Equal((1, 256), (mongoDb.WorkerSubscriber.MaxConcurrency, mongoDb.WorkerSubscriber.MaxWaitingJobs));
        Assert.Equal((16, 16, 16), (postgreSql.ResponseSubscriber.MaxConcurrency, sqlServer.ResponseSubscriber.MaxConcurrency, mongoDb.ResponseSubscriber.MaxConcurrency));

        Refused("MaxConcurrency", () => PostgreSqlTransportOptionsValidator.ValidateSubscriber(postgreSql, new() { MaxConcurrency = 0 }, "Worker"));
        Refused("MaxConcurrency", () => SqlServerTransportOptionsValidator.ValidateSubscriber(sqlServer, new() { MaxConcurrency = 0 }, "Worker"));
        Refused("MaxConcurrency", () => MongoDbTransportOptionsValidator.ValidateSubscriber(mongoDb, new() { MaxConcurrency = 0 }, "Worker"));
        Refused("MaxWaitingJobs", () => PostgreSqlTransportOptionsValidator.ValidateSubscriber(postgreSql, new() { MaxWaitingJobs = -1 }, "Worker"));
        Refused("MaxWaitingJobs", () => SqlServerTransportOptionsValidator.ValidateSubscriber(sqlServer, new() { MaxWaitingJobs = -1 }, "Worker"));
        Refused("MaxWaitingJobs", () => MongoDbTransportOptionsValidator.ValidateSubscriber(mongoDb, new() { MaxWaitingJobs = -1 }, "Worker"));

        PostgreSqlTransportOptionsValidator.ValidateSubscriber(postgreSql, new() { MaxWaitingJobs = 0 }, "Worker");
        SqlServerTransportOptionsValidator.ValidateSubscriber(sqlServer, new() { MaxWaitingJobs = 0 }, "Worker");
        MongoDbTransportOptionsValidator.ValidateSubscriber(mongoDb, new() { MaxWaitingJobs = 0 }, "Worker");

        static void Refused(string option, Action validate)
            => Assert.Contains($"{option} (Worker)", Assert.Throws<InvalidOperationException>(validate).Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A stopping SQL Server subscriber waits for its last settlement before it drains. This transport has no
    /// <c>ShutdownTimeout</c> to cover that, so startup counts the five seconds, or a third of a shorter lease, itself.
    /// </summary>
    [Theory]
    [InlineData(30, 25, 24)]
    [InlineData(9, 23, 22)]
    public void TheHostsBudget_HasToHoldTheLastSettlementOfSqlServer(int lockTimeout, int enough, int tooLittle)
    {
        var subscriber = new SqlServerSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(20));
        var options = new SqlServerAsyncResponseTransportOptions { ConnectionString = "Server=unused", LockTimeout = TimeSpan.FromSeconds(lockTimeout) };

        options.HostShutdownTimeout = TimeSpan.FromSeconds(enough);
        SqlServerTransportOptionsValidator.ValidateSubscriber(options, subscriber, "Worker");
        options.HostShutdownTimeout = TimeSpan.FromSeconds(tooLittle);
        var refused = Assert.Throws<InvalidOperationException>(() => SqlServerTransportOptionsValidator.ValidateSubscriber(options, subscriber, "Worker"));

        Assert.Contains("the last ACK or release", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>What the flow engine does around a wait.</summary>
    private static async Task WaitAsync(Task answer)
    {
        DeliverySlot.Current?.Leave();
        await answer;
        await (DeliverySlot.Current?.ReturnAsync(CancellationToken.None) ?? Task.CompletedTask);
    }
}

/// <summary>
/// The way out after a failover behind an address that moves with the primary: connections to the former
/// primary, a readable standby by now, are given up as soon as it refuses a write or answers for others.
/// </summary>
public sealed class Round70DbTransportFailoverTests
{
    private const string RefusedByPostgreSql = "cannot execute UPDATE in a read-only transaction";
    private const string RefusedBySqlServer = "Failed to update database \"app\" because the database is read-only.";

    /// <summary>The worker subscriber's connections all lead to the former primary, and the address has moved since.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task ASubscriberOnTheFormerPrimary_RunsJobsAgain_OnceTheAddressHasMoved(Provider provider)
    {
        await using var servers = new MovedAddress(provider);
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rig = DbQueueRig.Create(provider, new() { Server = servers });
        rig.Handler = (_, _) =>
        {
            ran.TrySetResult();
            return Task.CompletedTask;
        };
        rig.Enqueue("job");

        await rig.StartAsync();

        await rig.EventuallyAsync(() => ran.Task.IsCompleted, "the job has run on the new primary");
        Assert.InRange(servers.Refused, 1, int.MaxValue);
    }

    /// <summary>A publish is repeated, and gets another connection for that.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task APublishRefusedByTheFormerPrimary_GetsThroughOnItsNextTry(Provider provider)
    {
        await using var servers = new MovedAddress(provider);
        await using var rig = DbQueueRig.Create(provider, new() { Server = servers });
        await rig.OpenAPooledConnectionAsync();

        await rig.PublishAsync();

        Assert.InRange(servers.Refused, 1, 2); // the row, and on PostgreSQL the NOTIFY that goes with it
        Assert.Equal(1, rig.Published);
    }

    /// <summary>So is the settlement of a job whose claim went to the new primary.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task AnAckRefusedByTheFormerPrimary_IsRepeatedOnTheNewOne(Provider provider)
    {
        await using var servers = new MovedAddress(provider);
        await using var rig = DbQueueRig.Create(provider, new() { Server = servers, LockTimeout = TimeSpan.FromSeconds(4) });
        servers.LetsClaimsThrough = true;
        rig.Enqueue("job");

        await rig.ClaimAndHandleAsync(static () => Task.CompletedTask);

        Assert.Equal(["ack job"], rig.Settled);
        Assert.DoesNotContain(rig.Log.Messages, static message => message.StartsWith("Failed to ACK", StringComparison.Ordinal));
    }

    /// <summary>
    /// SQL Server refuses a write only when there is a row to change. A former primary that lags behind does not
    /// know this claim, so it finds none and reports success. That is no answer: the acknowledgement, the release
    /// and the renewal ask again elsewhere, and a burial is not taken for one that came too late.
    /// </summary>
    [Theory]
    [InlineData("ack")]
    [InlineData("release")]
    [InlineData("renew")]
    [InlineData("bury")]
    public async Task ALaggingFormerPrimary_ThatFindsNoRow_IsNotBelieved(string settlement)
    {
        await using var servers = new MovedAddress(Provider.SqlServer) { LagsBehind = true, LetsClaimsThrough = true };
        await using var rig = DbQueueRig.Create(Provider.SqlServer, new() { Server = servers });
        rig.Enqueue("job");
        var delivery = (SqlServerTransportDelivery)(await rig.ClaimAsync())!;

        Func<Task> settle = settlement switch
        {
            "ack" => () => delivery.AckAsync().AsTask(),
            "release" => () => delivery.NakAsync(TimeSpan.Zero).AsTask(),
            "renew" => () => delivery.RenewAsync(CancellationToken.None).AsTask(),
            _ => async () =>
            {
                if (!await delivery.DeadLetterAsync(new InvalidOperationException("handler failed"), true, CancellationToken.None))
                    throw new InvalidOperationException("The burial did not take place.");
            }
        };

        var failure = await Record.ExceptionAsync(settle);
        Assert.NotNull(failure);
        if (settlement != "bury")
            Assert.True(SqlServerTransportRetry.IsTransient(failure), $"Nobody repeats it after {failure.GetType().Name}.");

        // And the connection it came over is not used again.
        await settle();
        Assert.Contains(rig.Settled, settled => settled.EndsWith(" job", StringComparison.Ordinal));
    }

    /// <summary>
    /// Nor is it believed about an empty queue. It has nothing to refuse in a claim that finds no row, so an idle
    /// subscriber would stay with it, take no job any more, and say nothing.
    /// </summary>
    [Fact]
    public async Task ALaggingFormerPrimary_ThatFindsNothingDue_IsNotBelieved()
    {
        await using var servers = new MovedAddress(Provider.SqlServer) { LagsBehind = true };
        await using var rig = DbQueueRig.Create(Provider.SqlServer, new() { Server = servers });
        rig.Enqueue("job");

        var failure = await Record.ExceptionAsync(rig.ClaimAsync);
        Assert.IsType<ReadOnlyServerException>(failure);

        // The connection it came over is not used again.
        Assert.NotNull(await rig.ClaimAsync());
    }

    /// <summary>
    /// An address that led to the former primary when these connections were opened, and leads to the new one
    /// since the first statement was refused.
    /// </summary>
    internal sealed class MovedAddress(Provider provider) : IAsyncDisposable
    {
        private int _connections;
        private int _former = int.MaxValue;
        private int _refused;

        public Provider Provider => provider;

        /// <summary>A claim gets through on any connection: for tests about what follows it.</summary>
        public bool LetsClaimsThrough { get; set; }

        /// <summary>The former primary does not have the newest rows, so there is nothing for it to refuse.</summary>
        public bool LagsBehind { get; init; }

        public int Refused => Volatile.Read(ref _refused);

        public int Opened() => Interlocked.Increment(ref _connections);

        /// <summary>Whether <paramref name="connection"/> leads to the former primary, for a statement that writes.</summary>
        public bool IsFormer(int connection, bool isClaim)
        {
            if (connection > Volatile.Read(ref _former) || (isClaim && LetsClaimsThrough))
                return false;

            Interlocked.CompareExchange(ref _former, Volatile.Read(ref _connections), int.MaxValue);
            Interlocked.Increment(ref _refused);
            return true;
        }

        public PgServer.Reply RefuseByPostgreSql() => PgServer.Reply.Error("25006", RefusedByPostgreSql);

        public TdsServer.Reply RefuseBySqlServer(TdsServer.Statement? claim)
            => !LagsBehind ? TdsServer.Reply.Error(3906, RefusedBySqlServer)
                : claim is not null ? DbClaimReply.SqlServer(claim, null, out _, readOnly: true)
                : new TdsServer.Reply(TdsServer.ReplyKind.Results)
                {
                    Results =
                    [
                        new([], [], 0),
                        new([("rows", TdsServer.Type.Int)], [[0]], 1),
                        new([("read_only", TdsServer.Type.Bit)], [[true]], 1)
                    ]
                };

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

/// <summary>
/// One provider's real store, and its real subscriber if the test starts one, over a scripted server that keeps
/// the queue in memory.
/// </summary>
internal sealed class DbQueueRig : IAsyncDisposable
{
    internal static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly List<Func<ValueTask>> _resources = [];
    private readonly ConcurrentQueue<(Guid Id, string Name, string Payload)> _queue = new();
    private readonly ConcurrentDictionary<Guid, string> _names = new();
    private readonly ConcurrentDictionary<string, string> _byPayload = new();
    private readonly ConcurrentQueue<string> _settled = new();
    private readonly Settings _settings;
    private Func<Task<object?>> _claim = null!;
    private Func<object, Func<Task>, Task> _handle = null!;
    private Func<Task> _publish = null!;
    private Func<BackgroundService> _subscriber = null!;
    private Func<Task> _openAPooledConnection = null!;
    private BackgroundService? _running;
    private FaultProxy? _proxy;
    private TaskCompletionSource? _claimsAreHeld;
    private TaskCompletionSource? _claimIsHeld;
    private int _claims;
    private int _renewals;
    private int _published;
    private int _budgetQuestions;

    internal sealed record Settings
    {
        /// <summary>The subscriber of the response queue instead of the worker's.</summary>
        public bool Responses { get; init; }

        public TimeSpan LockTimeout { get; init; } = TimeSpan.FromSeconds(30);

        /// <summary>The clock of the store and of a dispatcher that <see cref="ClaimAndHandleAsync"/> makes.</summary>
        public TimeProvider? Clock { get; init; }

        public IHostApplicationLifetime? Host { get; init; }

        /// <summary>The store reaches the server through a relay that can go silent, with driver limits of ten minutes.</summary>
        public bool BehindProxy { get; init; }

        /// <summary>Npgsql resets a pooled session before it is used again.</summary>
        public bool ResetsSessions { get; init; }

        public Round70DbTransportFailoverTests.MovedAddress? Server { get; init; }
    }

    private DbQueueRig(Settings settings) => _settings = settings;

    public CollectingLogger Log { get; } = new();

    /// <summary>What a job or response does, given its name and, for a response, the correlation id it came with.</summary>
    public Func<string, string?, Task> Handler { get; set; } = static (_, _) => Task.CompletedTask;

    /// <summary>Runs while the server works on a claim, which is numbered from 1.</summary>
    public Action<int> OnClaim { get; set; } = static _ => { };

    /// <summary>Whether a renewal, numbered from 1, finds the row under its lock id.</summary>
    public Func<int, bool> RenewalFinds { get; set; } = static _ => true;

    /// <summary>What became of the deliveries, in order: "ack name", "release name", "bury name".</summary>
    public string[] Settled => [.. _settled];

    public int Claims => Volatile.Read(ref _claims);

    public int Renewals => Volatile.Read(ref _renewals);

    public int Published => Volatile.Read(ref _published);

    /// <summary>How often the ingress was asked whether a body may be parsed.</summary>
    public int BudgetQuestions => Volatile.Read(ref _budgetQuestions);

    public void Enqueue(string name, string? correlationId = null)
    {
        var id = Guid.NewGuid();
        var payload = $$"""{"CorrelationId":"{{correlationId}}","Name":"{{name}}"}""";
        _names[id] = name;
        _byPayload[payload] = name;
        _queue.Enqueue((id, name, payload));
    }

    public Task<object?> ClaimAsync() => _claim();

    /// <summary>The name of a job that <see cref="ClaimAsync"/> returned.</summary>
    public string? NameOf(object? delivery) => delivery is null ? null : _byPayload[(string)delivery.GetType().GetProperty("Payload")!.GetValue(delivery)!];

    /// <summary>Claims a job and settles it through a dispatcher of its own.</summary>
    public async Task ClaimAndHandleAsync(Func<Task> handler) => await _handle((await _claim())!, handler);

    public Task PublishAsync() => _publish();

    /// <summary>Leaves a connection in the pool, for whoever comes next.</summary>
    public Task OpenAPooledConnectionAsync() => _openAPooledConnection();

    public async Task StartAsync()
    {
        _running = _subscriber();
        await _running.StartAsync(CancellationToken.None);
    }

    /// <summary>Stops the subscriber the way a host does, and waits until it has ended.</summary>
    public async Task StopAsync()
    {
        if (Interlocked.Exchange(ref _running, null) is not { } running)
            return;

        await running.StopAsync(CancellationToken.None);
        await running.ExecuteTask!.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        running.Dispose();
    }

    /// <summary>From now on nothing is answered any more, the claim that is on its way included.</summary>
    public async Task SilenceTheServerAsync()
    {
        if (_settings.ResetsSessions)
        {
            _proxy!.FreezeNext("DISCARD");
            await EventuallyAsync(() => !_proxy.FreezePending, "a claim is on its way, behind the reset of its session");
        }
        else
        {
            _claimIsHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _claimsAreHeld, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            await _claimIsHeld.Task.WaitAsync(HangGuard);
        }

        _proxy!.Freeze();
    }

    public async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            Assert.True(
                DateTime.UtcNow < deadline,
                $"Not in time: {what}. Settled so far: [{string.Join(", ", Settled)}]. Claims: {Claims}, refused by a former primary: {_settings.Server?.Refused ?? 0}. Log: {string.Join(" | ", Log.Messages.TakeLast(2))}");
            await Task.Delay(5);
        }
    }

    public static DbQueueRig Create(Provider provider, Settings? settings = null)
    {
        var rig = new DbQueueRig(settings ?? new Settings());
        switch (provider)
        {
            case Provider.PostgreSql:
                rig.UsePostgreSql();
                break;
            case Provider.SqlServer:
                rig.UseSqlServer();
                break;
            default:
                rig.UseMongoDb();
                break;
        }

        return rig;
    }

    private void UsePostgreSql()
    {
        var server = new PgServer { Respond = AnswerAsync };
        if (_settings.Server is { } moved)
            server.Admit = () => { moved.Opened(); return Task.FromResult(true); };
        var connectionString = new NpgsqlConnectionStringBuilder(server.ConnectionString()) { NoResetOnClose = !_settings.ResetsSessions };
        if (_settings.BehindProxy)
        {
            _proxy = new FaultProxy("127.0.0.1", server.Port);
            (connectionString.Port, connectionString.Timeout, connectionString.CommandTimeout) = (_proxy.Port, 600, 600);
        }

        // One for the LISTEN and one for the claims, so that no third one leads elsewhere by itself.
        if (_settings.Server is not null)
            connectionString.MaxPoolSize = 2;

        var dataSource = NpgsqlDataSource.Create(connectionString.ConnectionString);
        var options = Options.Create(new PostgreSqlAsyncResponseTransportOptions
        {
            LockTimeout = _settings.LockTimeout,
            WorkerSubscriber = { EmptyPollDelay = TimeSpan.FromMilliseconds(10) },
            ResponseSubscriber = { EmptyPollDelay = TimeSpan.FromMilliseconds(10) }
        });
        var store = new PostgreSqlTransportStore(dataSource, options, Log.For<PostgreSqlTransportStore>());
        Prelatch(store);
        if (_settings.Clock is { } clock)
            store.Clock = clock;
        var ingress = new Ingress(this);
        _claim = async () => await store.TryClaimAsync("worker", _settings.LockTimeout, CancellationToken.None);
        _handle = async (delivery, handler) =>
        {
            await using var dispatcher = new PostgreSqlMessageDispatcher((_, _) => handler(), options.Value, options.Value.WorkerSubscriber, Log, PostgreSqlSubscriberRole.Worker, _settings.Clock);
            await dispatcher.HandleAsync((PostgreSqlTransportDelivery)delivery, CancellationToken.None);
        };
        _publish = () => new PostgreSqlWorkerTransport(options, store).PublishAsync(Job());
        _openAPooledConnection = async () => await (await dataSource.OpenConnectionAsync()).DisposeAsync();
        _subscriber = () => _settings.Responses
            ? new PostgreSqlResponseIngressSubscriber(options, store, ingress, Log.For<PostgreSqlResponseIngressSubscriber>())
            : new PostgreSqlWorkerSubscriber(options, store, ingress, Log.For<PostgreSqlWorkerSubscriber>(), _settings.Host);
        _resources.AddRange([server.DisposeAsync, dataSource.DisposeAsync]);

        async Task<PgServer.Reply> AnswerAsync(PgServer.Statement statement)
        {
            var isClaim = statement.Contains("FOR UPDATE SKIP LOCKED") && statement.Contains("RETURNING");
            if (isClaim)
                await CountAClaimAsync();
            if (!statement.Contains("LISTEN") && _settings.Server?.IsFormer(statement.Session, isClaim) == true)
                return _settings.Server.RefuseByPostgreSql();
            if (isClaim)
                return DbClaimReply.PostgreSql(statement, _queue.TryDequeue(out var row) ? new(row.Id, row.Payload) : null);
            if (statement.Contains("INSERT INTO"))
                Interlocked.Increment(ref _published);
            else if (statement.Contains("DELETE FROM") && statement.Contains("lock_id"))
                Settle("ack", statement.Uuid(0));
            else if (statement.Contains("SET available_at"))
                Settle("release", statement.Uuid(2));
            else if (statement.Contains("SET locked_until"))
                return PgServer.Reply.Command("UPDATE") with { Tag = RenewalFinds(Interlocked.Increment(ref _renewals)) ? "UPDATE 1" : "UPDATE 0" };
            return PgServer.Reply.Command(statement.Sql);
        }
    }

    private void UseSqlServer()
    {
        var connection = 0;
        var server = new TdsServer { Respond = AnswerAsync };
        if (_settings.Server is { } moved)
            server.Admit = () => { Volatile.Write(ref connection, moved.Opened()); return Task.FromResult(true); };
        var connectionString = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round70-{Guid.NewGuid():N}" };
        if (_settings.BehindProxy)
        {
            _proxy = new FaultProxy("127.0.0.1", server.Port);
            (connectionString.DataSource, connectionString.ConnectTimeout, connectionString.CommandTimeout) = ($"127.0.0.1,{_proxy.Port}", 600, 600);
        }

        var options = Options.Create(new SqlServerAsyncResponseTransportOptions
        {
            ConnectionString = connectionString.ConnectionString,
            LockTimeout = _settings.LockTimeout,
            WorkerSubscriber = { EmptyPollDelay = TimeSpan.FromMilliseconds(10) },
            ResponseSubscriber = { EmptyPollDelay = TimeSpan.FromMilliseconds(10) }
        });
        var store = new SqlServerTransportStore(options, Log.For<SqlServerTransportStore>());
        Prelatch(store);
        if (_settings.Clock is { } clock)
            store.Clock = clock;
        var ingress = new Ingress(this);
        _claim = async () => await store.TryClaimAsync("worker", _settings.LockTimeout, CancellationToken.None);
        _handle = async (delivery, handler) =>
        {
            await using var dispatcher = new SqlServerMessageDispatcher((_, _) => handler(), options.Value, options.Value.WorkerSubscriber, Log, SqlServerSubscriberRole.Worker, _settings.Clock);
            await dispatcher.HandleAsync((SqlServerTransportDelivery)delivery, CancellationToken.None);
        };
        _publish = () => new SqlServerWorkerTransport(options, store).PublishAsync(Job());
        _openAPooledConnection = async () =>
        {
            await using var opened = new SqlConnection(connectionString.ConnectionString);
            await opened.OpenAsync();
        };
        _subscriber = () => _settings.Responses
            ? new SqlServerResponseIngressSubscriber(options, store, ingress, Log.For<SqlServerResponseIngressSubscriber>())
            : new SqlServerWorkerSubscriber(options, store, ingress, Log.For<SqlServerWorkerSubscriber>(), _settings.Host);
        _resources.AddRange(
        [
            server.DisposeAsync,
            () =>
            {
                ClearPools(connectionString.ConnectionString);
                return ValueTask.CompletedTask;
            }
        ]);

        async Task<TdsServer.Reply> AnswerAsync(TdsServer.Statement statement)
        {
            var isClaim = statement.Contains("WITH next AS");
            if (isClaim)
                await CountAClaimAsync();
            if (_settings.Server?.IsFormer(Volatile.Read(ref connection), isClaim) == true)
                return _settings.Server.RefuseBySqlServer(isClaim ? statement : null);
            if (isClaim)
                return DbClaimReply.SqlServer(statement, _queue.TryDequeue(out var row) ? new(row.Id, row.Payload) : null);
            if (statement.Contains("@source_id") || statement.Contains("SET queue ="))
            {
                Settle("bury", (Guid)(statement["source_id"] ?? statement["id"])!);
                return Rows(1);
            }

            if (statement.Contains("INSERT INTO"))
                Interlocked.Increment(ref _published);
            else if (statement.Contains("DELETE FROM") && statement.Contains("lock_id"))
                Settle("ack", (Guid)statement["id"]!);
            else if (statement.Contains("SET available_at"))
                Settle("release", (Guid)statement["id"]!);
            else if (statement.Contains("SET locked_until"))
            {
                var found = RenewalFinds(Interlocked.Increment(ref _renewals));
                if (found)
                    Settle("renew", (Guid)statement["id"]!);
                return Rows(found ? 1 : 0);
            }

            return Rows(1);
        }

        // The rows it changed, that number as a result set, and that the database takes writes.
        static TdsServer.Reply Rows(int count) => new(TdsServer.ReplyKind.Results)
        {
            Results =
            [
                new([], [], count),
                new([("rows", TdsServer.Type.Int)], [[count]], 1),
                new([("read_only", TdsServer.Type.Bit)], [[false]], 1)
            ]
        };
    }

    private void UseMongoDb()
    {
        var arguments = new RenderArgs<MongoTransportMessageDocument>(BsonSerializer.LookupSerializer<MongoTransportMessageDocument>(), BsonSerializer.SerializerRegistry);
        var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
        messages
            .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((FilterDefinition<MongoTransportMessageDocument> filter, CancellationToken _) =>
            {
                Settle("ack", filter.Render(arguments)["_id"].AsGuid);
                return new DeleteResult.Acknowledged(1);
            });
        messages
            .Setup(collection => collection.UpdateOneAsync(
                It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                It.IsAny<UpdateOptions>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, UpdateOptions _, CancellationToken _) =>
            {
                if (!update.Render(arguments).ToString()!.Contains("lock_id", StringComparison.Ordinal))
                    return new UpdateResult.Acknowledged(RenewalFinds(Interlocked.Increment(ref _renewals)) ? 1 : 0, 0, BsonNull.Value);

                Settle(update.Render(arguments).ToString()!.Contains("dead_letter_reason", StringComparison.Ordinal) ? "bury" : "release", filter.Render(arguments)["_id"].AsGuid);
                return new UpdateResult.Acknowledged(1, 1, BsonNull.Value);
            });
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        database
            .Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(messages.Object);
        database.WithRawTransportMessages().AnswersClaims(async (_, _) =>
        {
            await CountAClaimAsync();
            return _queue.TryDequeue(out var row)
                ? new MongoTransportMessageDocument { Id = row.Id, Queue = "worker", Payload = row.Payload, Attempts = 1 }.ToBson()
                : null;
        });

        var options = Options.Create(new MongoDbAsyncResponseTransportOptions
        {
            AutoCreateIndexes = false,
            UseChangeStreamWake = false,
            LockTimeout = _settings.LockTimeout,
            WorkerSubscriber = { EmptyPollDelay = TimeSpan.FromMilliseconds(10) },
            ResponseSubscriber = { EmptyPollDelay = TimeSpan.FromMilliseconds(10) }
        });
        var store = new MongoDbTransportStore(database.Object, options, logger: Log.For<MongoDbTransportStore>());
        Prelatch(store);
        if (_settings.Clock is { } clock)
            store.Clock = clock;
        var ingress = new Ingress(this);
        _claim = async () => await store.TryClaimAsync("worker", _settings.LockTimeout, CancellationToken.None);
        _handle = async (delivery, handler) =>
        {
            await using var dispatcher = new MongoDbMessageDispatcher((_, _) => handler(), options.Value, options.Value.WorkerSubscriber, Log, MongoDbSubscriberRole.Worker, _settings.Clock);
            await dispatcher.HandleAsync((MongoDbTransportDelivery)delivery, CancellationToken.None);
        };
        _subscriber = () => _settings.Responses
            ? new MongoDbResponseIngressSubscriber(options, store, ingress, Log.For<MongoDbResponseIngressSubscriber>())
            : new MongoDbWorkerSubscriber(options, store, ingress, Log.For<MongoDbWorkerSubscriber>(), _settings.Host);
        _resources.Add(() =>
        {
            store.Dispose();
            return ValueTask.CompletedTask;
        });
    }

    private async Task CountAClaimAsync()
    {
        OnClaim(Interlocked.Increment(ref _claims));
        if (Volatile.Read(ref _claimsAreHeld) is { } held)
        {
            _claimIsHeld!.TrySetResult();
            await held.Task;
        }
    }

    private void Settle(string how, Guid id) => _settled.Enqueue($"{how} {_names.GetValueOrDefault(id, "?")}");

    /// <summary>
    /// Closes the idle connections of a connection string, and of the pools that the store keeps for itself: SqlClient tells
    /// pools apart by the text.
    /// </summary>
    internal static void ClearPools(string connectionString)
    {
        foreach (var text in SqlServerTransportStore.PoolsOf(connectionString).Append(connectionString))
        {
            using var anyOfThePool = new SqlConnection(text);
            SqlConnection.ClearPool(anyOfThePool);
        }
    }

    internal static void Prelatch(object store)
        => store.GetType().GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);

    internal static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "IOrders", MethodName = "Ship", Params = [] }
    };

    public async ValueTask DisposeAsync()
    {
        // The relay first: it resets every connection, so whatever still waits for the server learns of its end.
        if (_proxy is not null)
            await _proxy.DisposeAsync();
        _claimsAreHeld?.TrySetResult();
        await Task.Run(StopAsync).WaitAsync(TimeSpan.FromSeconds(30));
        foreach (var dispose in _resources)
            await dispose();
    }

    private sealed class Ingress(DbQueueRig rig) : IAsyncResponseIngress
    {
        public Task HandleWorkerMessageAsync(string messageJson) => rig.Handler(rig._byPayload[messageJson], null);

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => rig.Handler(rig._byPayload[messageJson], correlationId);

        public bool IsOverInboundBudget(string messageJson)
        {
            Interlocked.Increment(ref rig._budgetQuestions);
            return false;
        }
    }
}

/// <summary>
/// One provider's dispatcher with a delivery whose settlements the test supplies, on a virtual clock. The
/// dispatcher is compiled into each of the three packages.
/// </summary>
internal sealed class DbDispatcherRig : IAsyncDisposable
{
    private readonly CancellationTokenSource _subscriberStop = new();
    private readonly CancellationTokenSource _hostStop = new();
    private readonly DateTimeOffset _started;
    private readonly IAsyncDisposable _dispatcher;
    private readonly Func<string, int, CancellationToken, Task> _handle;
    private readonly Func<string, string?, CancellationToken, Task> _dispatch;
    private readonly ConcurrentQueue<string> _names = new();
    private readonly ConcurrentQueue<string> _settled = new();
    private readonly ConcurrentQueue<string> _reported = new();
    private readonly ConcurrentQueue<string> _warnings = new();
    private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _stopped;

    internal sealed record Settings
    {
        public TimeSpan LockTimeout { get; init; } = TimeSpan.FromSeconds(30);
        public int MaxDeliveryAttempts { get; init; }
        public bool EarlyAck { get; init; }
        public int QueueCapacity { get; init; } = 8;
        public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(20);
        public bool Responses { get; init; }
        public int MaxConcurrency { get; init; } = 1;
        public int MaxWaitingJobs { get; init; } = 256;

        /// <summary>What the header of every delivery says.</summary>
        public string? CorrelationId { get; init; }
    }

    public DbDispatcherRig(Provider provider, Func<Task> handler, Settings? settings = null)
        : this(provider, _ => handler(), settings)
    {
    }

    /// <param name="provider">Whose dispatcher.</param>
    /// <param name="handler">Gets the name of the delivery.</param>
    /// <param name="settings">What the subscriber is configured with.</param>
    public DbDispatcherRig(Provider provider, Func<string, Task> handler, Settings? settings = null)
    {
        settings ??= new Settings();
        _started = Clock.GetUtcNow();
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (settings.CorrelationId is { } correlationId)
            headers["AR-Correlation-Id"] = correlationId;
        Task Handle(string name)
        {
            _names.Enqueue(name);
            // The handlers of a test that has failed end with it, or the rig would wait for them for ever.
            return Task.WhenAny(handler(name), _over.Task).Unwrap();
        }

        switch (provider)
        {
            case Provider.PostgreSql:
            {
                var subscriber = new PostgreSqlSubscriberOptions
                {
                    MaxDeliveryAttempts = settings.MaxDeliveryAttempts,
                    MaxConcurrency = settings.MaxConcurrency,
                    MaxWaitingJobs = settings.MaxWaitingJobs,
                    OnBackgroundFailure = report => ReportAsync(report.Payload)
                };
                if (settings.EarlyAck)
                    subscriber.UseAckAfterEnqueue(1, settings.QueueCapacity, settings.DrainTimeout);
                var dispatcher = new PostgreSqlMessageDispatcher(
                    (delivery, _) => Handle(delivery.Payload),
                    new() { LockTimeout = settings.LockTimeout },
                    subscriber,
                    new LevelLogger(Log, _warnings),
                    settings.Responses ? PostgreSqlSubscriberRole.ResponseIngress : PostgreSqlSubscriberRole.Worker,
                    Clock,
                    _hostStop.Token);
                _dispatcher = dispatcher;
                _handle = (name, attempt, token) => dispatcher.HandleAsync(Delivery(MessageId, name, attempt), token);
                _dispatch = (name, key, token) => dispatcher.DispatchAsync(Delivery(Guid.NewGuid(), name, 1), _ => KeyOf(key), token);
                break;

                PostgreSqlTransportDelivery Delivery(Guid id, string name, int attempt)
                    => new(id, "worker", name, headers, attempt, () => AckAsync(name), delay => ReleaseAsync(name, delay), BuryAsync, token => RenewAsync(name, token)) { TooLarge = IsTooLarge(name) ? new(100_000_000, 2) : null };
            }

            case Provider.SqlServer:
            {
                var subscriber = new SqlServerSubscriberOptions
                {
                    MaxDeliveryAttempts = settings.MaxDeliveryAttempts,
                    MaxConcurrency = settings.MaxConcurrency,
                    MaxWaitingJobs = settings.MaxWaitingJobs,
                    OnBackgroundFailure = report => ReportAsync(report.Payload)
                };
                if (settings.EarlyAck)
                    subscriber.UseAckAfterEnqueue(1, settings.QueueCapacity, settings.DrainTimeout);
                var dispatcher = new SqlServerMessageDispatcher(
                    (delivery, _) => Handle(delivery.Payload),
                    new() { ConnectionString = "Server=unused", LockTimeout = settings.LockTimeout },
                    subscriber,
                    new LevelLogger(Log, _warnings),
                    settings.Responses ? SqlServerSubscriberRole.ResponseIngress : SqlServerSubscriberRole.Worker,
                    Clock,
                    _hostStop.Token);
                _dispatcher = dispatcher;
                _handle = (name, attempt, token) => dispatcher.HandleAsync(Delivery(MessageId, name, attempt), token);
                _dispatch = (name, key, token) => dispatcher.DispatchAsync(Delivery(Guid.NewGuid(), name, 1), _ => KeyOf(key), token);
                break;

                SqlServerTransportDelivery Delivery(Guid id, string name, int attempt)
                    => new(id, "worker", name, headers, attempt, () => AckAsync(name), delay => ReleaseAsync(name, delay), BuryAsync, token => RenewAsync(name, token)) { TooLarge = IsTooLarge(name) ? new(100_000_000, 2) : null };
            }

            default:
            {
                var subscriber = new MongoDbSubscriberOptions
                {
                    MaxDeliveryAttempts = settings.MaxDeliveryAttempts,
                    MaxConcurrency = settings.MaxConcurrency,
                    MaxWaitingJobs = settings.MaxWaitingJobs,
                    OnBackgroundFailure = report => ReportAsync(report.Payload)
                };
                if (settings.EarlyAck)
                    subscriber.UseAckAfterEnqueue(1, settings.QueueCapacity, settings.DrainTimeout);
                var dispatcher = new MongoDbMessageDispatcher(
                    (delivery, _) => Handle(delivery.Payload),
                    new() { LockTimeout = settings.LockTimeout },
                    subscriber,
                    new LevelLogger(Log, _warnings),
                    settings.Responses ? MongoDbSubscriberRole.ResponseIngress : MongoDbSubscriberRole.Worker,
                    Clock,
                    _hostStop.Token);
                _dispatcher = dispatcher;
                _handle = (name, attempt, token) => dispatcher.HandleAsync(Delivery(MessageId, name, attempt), token);
                _dispatch = (name, key, token) => dispatcher.DispatchAsync(Delivery(Guid.NewGuid(), name, 1), _ => KeyOf(key), token);
                break;

                MongoDbTransportDelivery Delivery(Guid id, string name, int attempt)
                    => new(id, "worker", name, headers, attempt, () => AckAsync(name), delay => ReleaseAsync(name, delay), BuryAsync, token => RenewAsync(name, token));
            }
        }
    }

    public VirtualTimeProvider Clock { get; } = new();

    public CollectingLogger Log { get; } = new();

    /// <summary>The id of the message that <see cref="HandleAsync"/> hands over.</summary>
    public Guid MessageId { get; } = Guid.NewGuid();

    /// <summary>The lines of <see cref="Log"/> that somebody is meant to see.</summary>
    public string[] Warnings => [.. _warnings];

    public Func<ValueTask> Ack { get; set; } = static () => ValueTask.CompletedTask;

    public Func<TimeSpan, ValueTask> Release { get; set; } = static _ => ValueTask.CompletedTask;

    public Func<Exception, bool, CancellationToken, ValueTask<bool>> Bury { get; set; } = static (_, _, _) => ValueTask.FromResult(true);

    public Func<CancellationToken, ValueTask<bool>> Renew { get; set; } = static _ => ValueTask.FromResult(true);

    /// <summary>A renewal by the name of its delivery; instead of <see cref="Renew"/>.</summary>
    public Func<string, ValueTask<bool>>? RenewOf { get; set; }

    /// <summary>PostgreSQL and SQL Server: whether a delivery has come without its payload, since that is too large to be taken in.</summary>
    public Func<string, bool> IsTooLarge { get; set; } = static _ => false;

    /// <summary>What the subscriber finds out about the key it is given.</summary>
    public Func<string?, string?> KeyOf { get; set; } = static key => key;

    /// <summary>The deliveries whose handler has started, in order.</summary>
    public string[] Started => [.. _names];

    /// <summary>What has been tried for each delivery, in order: "ack x", "release x after 00:00:05".</summary>
    public string[] Settled => [.. _settled];

    /// <summary>What <c>OnBackgroundFailure</c> does before it is done with a report.</summary>
    public Func<Task> Reporting { get; set; } = static () => Task.CompletedTask;

    /// <summary>The deliveries that <c>OnBackgroundFailure</c> is done with, in order.</summary>
    public string[] Reported => [.. _reported];

    public int Acks => Settled.Count(static entry => entry.StartsWith("ack", StringComparison.Ordinal));

    public int Releases => Settled.Count(static entry => entry.StartsWith("release", StringComparison.Ordinal));

    /// <summary>The virtual time that has passed.</summary>
    public TimeSpan Elapsed => Clock.GetUtcNow() - _started;

    public Task HandleAsync(int attempt = 1) => _handle("job", attempt, _subscriberStop.Token);

    /// <summary>Hands a delivery over as the claim loop does: completes when the next one may be claimed.</summary>
    public Task DispatchAsync(string name, string? key = null) => _dispatch(name, key, _subscriberStop.Token);

    public async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + DbQueueRig.HangGuard;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"Not in time: {what}. Started: [{string.Join(", ", Started)}]. Settled: [{string.Join(", ", Settled)}].");
            await Task.Delay(5);
        }
    }

    public void StopTheSubscriber() => _subscriberStop.Cancel();

    public void StopTheHost() => _hostStop.Cancel();

    /// <summary>Moves the clock from timer to timer, no further than <paramref name="upTo"/>, until <paramref name="done"/>.</summary>
    public async Task WalkAsync(Func<bool> done, TimeSpan upTo)
    {
        var end = _started + upTo;
        for (var idle = 0; !done(); idle++)
        {
            if (Clock.NextTimerDueAt is { } due && due <= end)
            {
                Clock.AdvanceTo(due);
                idle = 0;
            }
            else if (idle > 400)
            {
                return; // Nothing is due any more; the caller says what is missing.
            }

            await Task.Delay(5);
        }
    }

    /// <summary>Ends the dispatcher the way its service does, which waits for the handlers that still run.</summary>
    public Task StopAsync() => _stopped ??= _dispatcher.DisposeAsync().AsTask();

    public async ValueTask DisposeAsync()
    {
        _over.TrySetResult();
        await StopAsync().WaitAsync(DbQueueRig.HangGuard);
        _subscriberStop.Dispose();
        _hostStop.Dispose();
    }

    private ValueTask AckAsync(string name)
    {
        _settled.Enqueue($"ack {name}");
        return Ack();
    }

    private ValueTask ReleaseAsync(string name, TimeSpan delay)
    {
        _settled.Enqueue($"release {name} after {delay}");
        return Release(delay);
    }

    private async ValueTask ReportAsync(string name)
    {
        await Reporting();
        _reported.Enqueue(name);
    }

    private ValueTask<bool> BuryAsync(Exception exception, bool deleteOriginal, CancellationToken cancellationToken) => Bury(exception, deleteOriginal, cancellationToken);

    private ValueTask<bool> RenewAsync(string name, CancellationToken cancellationToken) => RenewOf?.Invoke(name) ?? Renew(cancellationToken);

    private sealed class LevelLogger(CollectingLogger all, ConcurrentQueue<string> warnings) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => all.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
                warnings.Enqueue(formatter(state, exception));
            all.Log(logLevel, eventId, state, exception, formatter);
        }
    }
}
