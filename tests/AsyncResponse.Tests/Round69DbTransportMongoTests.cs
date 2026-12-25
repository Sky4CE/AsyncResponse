using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Moq;
using System.Globalization;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 (dbtransport): the MongoDB transport on a connection that dies without a word, as behind a
/// firewall that forgot it. The driver waits for a reply without a limit, so the transport sets one for every
/// call, and what waits for that call goes on: the claim loop, an ACK, the change stream. The limits run on a
/// virtual clock here; a real server behind a silent proxy is in <c>Round69DbTransportIntegrationTests</c>.
/// </summary>
public sealed class Round69DbTransportMongoTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Every operation, with the driver call in it that is never answered and the limit of that call. A claim
    /// may take as long as its lease, a write 30 s and the time the server may need to replicate it; both are
    /// waited for 5 s longer, since the server ends them itself and its answer says what became of them. A
    /// settlement gets less, so that it can be repeated within the lease. The change stream answers once a
    /// second even when nothing happens. Red before: the operation never ends.
    /// </summary>
    [Theory]
    [InlineData("claim", "claim", 35, "fails")]
    [InlineData("claim an unreadable document", "write", 45, "fails")]
    [InlineData("claim an unreadable document", "raw delete", 7.5, "fails")]
    [InlineData("ack", "delete", 7.5, "fails")]
    [InlineData("release", "release", 7.5, "fails")]
    [InlineData("bury", "bury", 7.5, "reports that it did not")]
    [InlineData("publish", "write", 45, "fails")]
    [InlineData("publish", "find expired", 30, "succeeds")]
    [InlineData("publish", "delete expired", 30, "succeeds")]
    [InlineData("watch", "open the stream", 30, "fails")]
    [InlineData("watch", "next batch", 10, "fails")]
    public async Task ACallThatIsNeverAnswered_EndsAtItsLimit(string operation, string silent, double limitSeconds, string outcome)
    {
        using var mongo = new SilentMongo(leaseSeconds: 30) { NeverAnswered = (call, _) => call == silent };

        var work = mongo.RunAsync(operation);

        mongo.Clock.Advance(TimeSpan.FromSeconds(limitSeconds) - TimeSpan.FromMilliseconds(1));
        Assert.False(work.IsCompleted);
        mongo.Clock.Advance(TimeSpan.FromMilliseconds(1));
        var (result, failure) = await EndOfAsync(work);
        if (outcome == "fails")
            AssertLapsed(limitSeconds, failure);
        else
            Assert.Null(failure);
        Assert.Equal(outcome == "succeeds", result);

        // The driver drops a connection whose call is cancelled, so the next call is not given the dead one.
        await mongo.Cancelled.WaitAsync(HangGuard);
    }

    /// <summary>
    /// A claim's limit follows the lease it asks for, within reason: a lease of a second says nothing about how
    /// long a busy server may take, and with one of an hour nobody wants to wait that long. The server is told
    /// the limit too. MongoDB carries a write through after its client has hung up, so one that is slow rather
    /// than gone would go on taking the claims given up here, each at the cost of a delivery attempt, until it
    /// buried jobs that never ran. Red before: no limit on either side.
    /// </summary>
    [Theory]
    [InlineData(30, 30)]
    [InlineData(1, 5)]
    [InlineData(120, 120)]
    [InlineData(3600, 300)]
    public async Task AClaimsLimit_FollowsItsLease_AndTheServerIsToldIt(int leaseSeconds, int limitSeconds)
    {
        using var mongo = new SilentMongo(leaseSeconds) { NeverAnswered = static (call, _) => call == "claim" };

        var claim = mongo.RunAsync("claim");

        Assert.Equal(TimeSpan.FromSeconds(limitSeconds), mongo.LastClaimMaxTime);
        await AssertEndsAtAsync(mongo, claim, limitSeconds + 5);
    }

    /// <summary>The ACK's limit: a quarter of the lease, but at least 5 s and at most 30 s.</summary>
    [Theory]
    [InlineData(60, 15)]
    [InlineData(1, 5)]
    [InlineData(600, 30)]
    public async Task AnAcksLimit_FollowsTheLeaseAsWell(int leaseSeconds, int limitSeconds)
    {
        using var mongo = new SilentMongo(leaseSeconds) { NeverAnswered = static (call, _) => call == "delete" };

        await AssertEndsAtAsync(mongo, mongo.RunAsync("ack"), limitSeconds);
    }

    /// <summary>
    /// A write that is given up here must not be carried out there: a publish that the server got round to after
    /// its retry had been claimed, run and acknowledged would create the finished job anew. So the server is told
    /// a limit too, and it is the shorter one. It leaves room for the operator's own <c>wtimeoutMS</c>, since a
    /// write whose replication wait has lapsed is done and must be reported as such. Red before: no limit there.
    /// </summary>
    [Theory]
    [InlineData(null, 40)]
    [InlineData(60, 90)]
    public async Task AWritesLimit_LeavesTheServerItsReplicationWait_AndTheServerIsToldIt(int? wTimeoutSeconds, int serverLimitSeconds)
    {
        using var mongo = new SilentMongo(leaseSeconds: 30, inheritedWTimeout: wTimeoutSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null)
        {
            NeverAnswered = static (call, _) => call == "write"
        };

        var publish = mongo.RunAsync("publish");

        Assert.Equal(TimeSpan.FromSeconds(serverLimitSeconds), Assert.Single(mongo.Writes).MaxTime);
        await AssertEndsAtAsync(mongo, publish, serverLimitSeconds + 5);
    }

    /// <summary>
    /// The server's limit begins when a command arrives, and one may arrive late: the network holds it back, or the
    /// driver sends it again by itself. So all attempts of a publish run in one session. The driver numbers the
    /// writes of a session, and the server refuses one with a lower number once a later one has begun
    /// (<c>TransactionTooOld</c>; shown on a real server by <c>Round69DbTransportIntegrationTests</c>). Red before:
    /// each attempt in a session of its own.
    /// </summary>
    [Fact]
    public async Task TheAttemptsOfAPublish_RunInOneSession_UnderOneId()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30) { NeverAnswered = static (call, number) => call == "write" && number <= 2 };
        var transport = new MongoDbWorkerTransport(mongo.Options, mongo.Store);

        await mongo.LetTimePassAsync(transport.PublishAsync(Job()));

        var writes = mongo.Writes;
        Assert.Equal(3, writes.Length);
        Assert.Single(writes.Select(static write => write.Id).Distinct());
        var session = Assert.Single(writes.Select(static write => write.Session).Distinct());
        Assert.NotNull(session);
        Mock.Get(session).Verify(static handle => handle.Dispose(), Times.Once);
    }

    /// <summary>
    /// The server's limit can also end the wait for the majority, when the write itself was slow. The reply looks
    /// like that of a lapsed <c>wtimeout</c>, with another code, and means the same: the job is in the queue and
    /// will run. Reported as a failure it would be published again, under a new id. Red before: the publish fails.
    /// </summary>
    [Fact]
    public async Task APublishWhoseReplicationWaitIsCutShort_CountsAsWritten()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30)
        {
            Fails = static (call, _) => call == "write" ? MongoReplicationTimeouts.Command(code: 50, wtimeout: false) : null
        };

        await new MongoDbWorkerTransport(mongo.Options, mongo.Store).PublishAsync(Job()).WaitAsync(HangGuard);

        Assert.Equal(1, mongo.Count("write"));
        Assert.Single(mongo.Log.Messages, static message => message.Contains("its majority acknowledgement timed out", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- the first use

    /// <summary>
    /// The first use of a store claims its collection in the ownership ledger, then lists or creates the indexes.
    /// Everybody who comes meanwhile waits for it, so on a silent connection nothing was published or claimed any
    /// more. Now the claim of the collection has the limit of a write; those who waited for it fail together
    /// instead of making an attempt each, one after another, and the next call starts afresh. Without the list of
    /// the indexes the store goes on, as it does when it may not read it. Red before: none of them ever ends.
    /// </summary>
    [Theory]
    [InlineData("claim the collection", 45, false)]
    [InlineData("list the indexes", 30, true)]
    public async Task AFirstUseThatIsNeverAnswered_HoldsTheOthersUpOnlyOnce(string silent, int limitSeconds, bool goesOn)
    {
        using var mongo = new SilentMongo(leaseSeconds: 30, firstUse: silent) { NeverAnswered = (call, number) => call == silent && number == 1 };

        var publishes = Enumerable.Range(0, 3).Select(_ => mongo.RunAsync("publish")).ToArray();
        mongo.Clock.Advance(TimeSpan.FromSeconds(limitSeconds) - TimeSpan.FromMilliseconds(1));
        Assert.All(publishes, static publish => Assert.False(publish.IsCompleted));
        mongo.Clock.Advance(TimeSpan.FromMilliseconds(1));

        foreach (var publish in publishes)
        {
            var (_, failure) = await EndOfAsync(publish);
            if (goesOn)
                Assert.Null(failure);
            else
                AssertLapsed(limitSeconds, failure);
        }

        Assert.Equal(1, mongo.Count(silent));
        Assert.True(await mongo.RunAsync("publish").WaitAsync(HangGuard));
        Assert.Equal(goesOn ? 4 : 1, mongo.Count("write"));
    }

    /// <summary>
    /// An index on a large collection takes as long as it takes, and nobody needs it for a publish; a claim only
    /// gets slower without it. So the store waits half a minute for it and goes on, and says so. When the build
    /// fails after all, that is reported too, and the next use makes another attempt. Red before: every publish and
    /// claim waits for the build, or for a connection that has died, for good.
    /// </summary>
    [Fact]
    public async Task AnIndexBuildThatTakesLong_DoesNotHoldUpTheStore()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30, firstUse: "create an index")
        {
            AnsweredAfter = static (call, number) => call == "create an index" && number == 1 ? TimeSpan.FromMinutes(10) : null,
            Fails = static (call, number) => call == "create an index" && number == 1 ? new MongoConnectionException(MongoReplicationTimeouts.Connection, "the primary stepped down") : null
        };

        var publish = mongo.RunAsync("publish");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30) - TimeSpan.FromMilliseconds(1));
        Assert.False(publish.IsCompleted);
        mongo.Clock.Advance(TimeSpan.FromMilliseconds(1));

        Assert.True(await publish.WaitAsync(HangGuard));
        Assert.True(await mongo.RunAsync("claim").WaitAsync(HangGuard));
        Assert.Equal(1, mongo.Count("create an index"));
        Assert.Single(mongo.Log.Messages, static message => message.Contains("indexes", StringComparison.Ordinal) && message.Contains("go on", StringComparison.Ordinal));

        mongo.Clock.Advance(TimeSpan.FromMinutes(10));
        await mongo.EventuallyAsync(
            () => mongo.Log.Entries.Any(static entry => entry.Exception is MongoConnectionException && entry.Message.Contains("indexes", StringComparison.Ordinal)),
            "the failed build is reported");
        Assert.True(await mongo.RunAsync("publish").WaitAsync(HangGuard));
        Assert.Equal(3, mongo.Count("create an index"));
    }

    /// <summary>The same build when it does come to its end: the log says so, and nobody starts it again.</summary>
    [Fact]
    public async Task AnIndexBuildThatTakesLong_IsNotStartedOver()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30, firstUse: "create an index")
        {
            AnsweredAfter = static (call, number) => call == "create an index" && number == 1 ? TimeSpan.FromMinutes(10) : null
        };

        // The caller who came first leaves; the build is the store's and goes on.
        using var leaves = new CancellationTokenSource();
        var first = mongo.Store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, leaves.Token);
        mongo.Clock.Advance(TimeSpan.FromSeconds(5));
        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(HangGuard));
        var second = mongo.RunAsync("publish");
        // The first one's wait had 25 s left, so this is the second one's, and the first one's is gone.
        await mongo.EventuallyAsync(() => mongo.Clock.NextTimerDueAt - mongo.Clock.GetUtcNow() == TimeSpan.FromSeconds(30), "the second one waits");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));
        Assert.True(await second.WaitAsync(HangGuard));
        Assert.Equal(1, mongo.Count("create an index"));

        mongo.Clock.Advance(TimeSpan.FromMinutes(10));
        await mongo.EventuallyAsync(() => mongo.Log.Messages.Any(static message => message.EndsWith("are ready.", StringComparison.Ordinal)), "the end of the build is reported");
        Assert.True(await mongo.RunAsync("publish").WaitAsync(HangGuard));
        Assert.Equal(2, mongo.Count("create an index"));
    }

    /// <summary>
    /// The build can also fail in the moment its wait ends: a driver that finds no server gives up after the same
    /// 30 s. Here it does while the store is still writing that it goes on. That failure must count like a later one,
    /// or nobody creates the indexes until the next start. Red before: the next publish does not try again.
    /// </summary>
    [Fact]
    public async Task AnIndexBuildThatFailsAsItsWaitEnds_IsTriedAgain()
    {
        var noServer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mongo = new SilentMongo(leaseSeconds: 30, firstUse: "create an index")
        {
            HeldUntil = (call, number) => call == "create an index" && number == 1 ? noServer.Task : null
        };
        var failedMeanwhile = false;
        mongo.Log.OnMessage = message =>
        {
            if (!message.Contains("are still being built", StringComparison.Ordinal))
                return;
            noServer.SetException(new TimeoutException("no server was found"));
            failedMeanwhile = mongo.WaitForTheIndexWork();
        };

        var publish = mongo.RunAsync("publish");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));

        Assert.True(await publish.WaitAsync(HangGuard));
        Assert.True(failedMeanwhile);
        Assert.True(await mongo.RunAsync("publish").WaitAsync(HangGuard));
        Assert.Equal(3, mongo.Count("create an index")); // the one that failed, and both at the next attempt
    }

    // ---------------------------------------------------------------- a queue that is slow to search

    /// <summary>
    /// Without an index that serves it a claim reads the whole collection. Once that took longer than the lease,
    /// the server ended every claim before it had found anything, and the queue stood still. The next claim gets
    /// twice the time now, without starting the subscriber over, and the log names the index that is missing. When
    /// claims are quick again the limit is back to the lease. Red before: the claim fails, each time.
    /// </summary>
    [Fact]
    public async Task AClaimThatNeedsLongerThanItsLease_GetsMoreTime()
    {
        var search = TimeSpan.FromSeconds(12);
        using var mongo = new SilentMongo(leaseSeconds: 5) { Documents = 2 };
        mongo.AnsweredAfter = (call, _) => call != "claim" ? null : mongo.LastClaimMaxTime is { } limit && limit < search ? limit : search;
        mongo.Fails = (call, _) => call == "claim" && mongo.LastClaimMaxTime < search
            ? new MongoExecutionTimeoutException(MongoReplicationTimeouts.Connection, "Operation exceeded time limit.")
            : null;

        var claim = mongo.ClaimAsync();
        await mongo.LetTimePassAsync(claim);

        Assert.NotNull(await claim);
        Assert.Equal([5, 10, 20], mongo.ClaimMaxTimes.Select(static limit => limit!.Value.TotalSeconds));
        var warnings = mongo.Log.Messages.Where(static message => message.Contains("available_at", StringComparison.Ordinal)).ToArray();
        Assert.Equal(2, warnings.Length);
        Assert.Contains("for 00:00:05 ", warnings[0], StringComparison.Ordinal);
        Assert.Contains("gets 00:00:10.", warnings[0], StringComparison.Ordinal);

        mongo.AnsweredAfter = static (_, _) => null;
        mongo.Fails = static (_, _) => null;
        await mongo.ClaimAsync();
        await mongo.ClaimAsync();
        Assert.Equal(5, mongo.LastClaimMaxTime!.Value.TotalSeconds);
    }

    /// <summary>
    /// A server that refuses at once has not searched at all. That is for the subscriber's own retry, which waits
    /// longer each time; repeated here it would go round without a pause.
    /// </summary>
    [Fact]
    public async Task AClaimThatIsRefusedAtOnce_IsLeftToTheSubscribersBackoff()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30)
        {
            Fails = static (_, _) => new MongoExecutionTimeoutException(MongoReplicationTimeouts.Connection, "execution terminated")
        };

        await Assert.ThrowsAsync<MongoExecutionTimeoutException>(() => mongo.ClaimAsync().WaitAsync(HangGuard));

        Assert.Equal(1, mongo.Count("claim"));
    }

    /// <summary>
    /// The lease begins when the server starts to look, so an answer that took long brings a document whose lease
    /// is partly over, or altogether, and then a peer may have it. The claim is confirmed before the job starts: a
    /// renewal that finds the document still under this <c>lock_id</c> gives it a full lease, and one that does not
    /// leaves it to the peer and claims the next. Red before: the job starts either way.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AClaimThatTookLong_IsConfirmedBeforeItsJobStarts(bool stillHeld)
    {
        using var mongo = new SilentMongo(leaseSeconds: 30)
        {
            Documents = 2,
            AnsweredAfter = static (call, number) => call == "claim" && number == 1 ? TimeSpan.FromSeconds(12) : null,
            RenewalsFind = number => stillHeld || number > 1
        };

        var claim = mongo.ClaimAsync();
        mongo.Clock.Advance(TimeSpan.FromSeconds(12));
        var delivery = await claim.WaitAsync(HangGuard);

        Assert.NotNull(delivery);
        Assert.Equal(1, mongo.Count("renew"));
        Assert.Equal(stillHeld ? 1 : 2, mongo.Count("claim"));
        Assert.Equal(stillHeld ? mongo.ClaimedIds[0] : mongo.ClaimedIds[1], delivery.Id);
    }

    // ---------------------------------------------------------------- servers that are not there

    /// <summary>
    /// For servers that cannot be reached at all the driver has a timeout of its own, 30 s by default, and its
    /// message is the one that names the reason: refused, no such host, TLS. Most of these limits come first,
    /// so what the driver knows of the servers is part of their message as well. With the real driver, at a
    /// port where nobody listens.
    /// </summary>
    [Fact]
    public async Task ACallThatLapses_SaysWhatTheDriverKnowsOfTheServers()
    {
        var clock = new VirtualTimeProvider();
        using var client = new MongoClient("mongodb://127.0.0.1:1/?directConnection=true&serverSelectionTimeoutMS=600000");
        using var store = new MongoDbTransportStore(
            client.GetDatabase("unreachable"),
            Options.Create(new MongoDbAsyncResponseTransportOptions { AutoCreateIndexes = false, UseOwnershipLedger = false }))
        {
            Clock = clock
        };
        // Past the first use, which would ask for the indexes.
        typeof(MongoDbTransportStore).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);

        var claim = store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None);
        clock.Advance(TimeSpan.FromSeconds(35));

        var failure = await Assert.ThrowsAsync<TimeoutException>(() => claim.EndsAsync());
        Assert.Contains("did not finish within 35s", failure.Message, StringComparison.Ordinal);
        Assert.Contains("127.0.0.1:1", failure.Message, StringComparison.Ordinal);
        Assert.Contains("Disconnected", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A settlement that was given up is sent again while the claim still holds. The document carries the
    /// claim's <c>lock_id</c>, so a second one is harmless; without it the finished job ran again once its lease
    /// had lapsed. The same for the release of a failed job, and for the ACK that goes ahead of an early-ACKed
    /// one. Red before: the first one never ends.
    /// </summary>
    [Theory]
    [InlineData("delete", false, false)]
    [InlineData("release", true, false)]
    [InlineData("delete", false, true)]
    public async Task ASettlementThatIsNeverAnswered_IsSentAgain_WhileTheClaimStillHolds(string silent, bool handlerFails, bool earlyAck)
    {
        using var mongo = new SilentMongo(leaseSeconds: 30) { NeverAnswered = (call, number) => call == silent && number == 1 };
        var runs = 0;
        await using var dispatcher = mongo.Dispatcher(
            () =>
            {
                Interlocked.Increment(ref runs);
                return handlerFails ? throw new InvalidOperationException("handler failed") : Task.CompletedTask;
            },
            earlyAck);
        var delivery = await mongo.ClaimAsync();

        await mongo.LetTimePassAsync(dispatcher.HandleAsync(delivery, CancellationToken.None));

        Assert.Equal(2, mongo.Count(silent));
        // What a healthy heartbeat leaves of the lease when a handler ends.
        Assert.True(mongo.Elapsed < TimeSpan.FromSeconds(20), $"It took {mongo.Elapsed} of a lease of 30 s.");
        Assert.DoesNotContain(mongo.Log.Messages, static message => message.StartsWith("Failed to", StringComparison.Ordinal));
        await mongo.EventuallyAsync(() => Volatile.Read(ref runs) == 1, "the handler ran once");
    }

    /// <summary>
    /// A primary that dies takes the ACK of a finished job with it until there is a new one, and that can take
    /// longer than the usual 12 s. The driver holds the call back meanwhile. The lease still runs, so the ACK must
    /// not be given up before it does: the job would run again, and with an early ACK beside itself. Red before:
    /// two tries of a quarter of the lease each, and "Failed to ACK" after half of it.
    /// </summary>
    [Theory]
    [InlineData(30, 18, false)]
    [InlineData(20, 12, false)]
    [InlineData(30, 18, true)]
    public async Task AnAck_DuringALongFailover_LandsWhileTheLeaseHolds(int leaseSeconds, int failoverSeconds, bool earlyAck)
    {
        using var mongo = new SilentMongo(leaseSeconds) { PrimaryIsBackAt = ("delete", TimeSpan.FromSeconds(failoverSeconds)) };
        await using var dispatcher = mongo.Dispatcher(static () => Task.CompletedTask, earlyAck);
        var delivery = await mongo.ClaimAsync();

        await mongo.LetTimePassAsync(dispatcher.HandleAsync(delivery, CancellationToken.None));

        Assert.Equal(TimeSpan.FromSeconds(failoverSeconds), mongo.Elapsed);
        Assert.Equal(1, mongo.Answered("delete"));
        Assert.DoesNotContain(mongo.Log.Messages, static message => message.StartsWith("Failed to", StringComparison.Ordinal));
    }

    /// <summary>
    /// With no answer at all the dispatcher goes on until the lease must be over, says that it failed, and the loop
    /// continues. The first try is short, to get away from a dead connection; the ones after it get twice the time.
    /// </summary>
    [Fact]
    public async Task ASettlementNobodyAnswers_IsRepeatedUntilTheLeaseIsOver()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30) { NeverAnswered = static (call, _) => call == "delete" };
        await using var dispatcher = mongo.Dispatcher(static () => Task.CompletedTask, earlyAck: false);
        var delivery = await mongo.ClaimAsync();

        await mongo.LetTimePassAsync(dispatcher.HandleAsync(delivery, CancellationToken.None));

        Assert.Equal(3, mongo.Count("delete")); // 7.5 s, 15 s and 15 s
        Assert.InRange(mongo.Elapsed, TimeSpan.FromSeconds(37.5), TimeSpan.FromSeconds(39));
        var (_, failure) = Assert.Single(mongo.Log.Entries, static entry => entry.Message.StartsWith("Failed to ACK MongoDB message", StringComparison.Ordinal));
        Assert.IsType<TimeoutException>(failure);
    }

    /// <summary>
    /// A subscriber has one claim loop. A claim that was never answered ended it without a line in the log, until
    /// the operating system gave up on the connection, about a quarter of an hour on Linux. Red before: no second
    /// claim.
    /// </summary>
    [Fact]
    public async Task ASubscriberWhoseClaimIsNeverAnswered_SaysSo_AndGoesOnClaiming()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30) { NeverAnswered = static (call, number) => call == "claim" && number == 1 };
        var handled = 0;

        await mongo.WithSubscriberAsync(() => Interlocked.Increment(ref handled), async () =>
        {
            await mongo.EventuallyAsync(() => mongo.Count("claim") == 1 && mongo.Clock.NextTimerDueAt is not null, "the first claim has a limit");
            mongo.Clock.Advance(TimeSpan.FromSeconds(35));
            await mongo.EventuallyAsync(() => Volatile.Read(ref handled) == 1, "the job has run");
        });

        var (_, failure) = Assert.Single(mongo.Log.Entries, static entry => entry.Message.StartsWith("MongoDB subscriber failed for queue worker", StringComparison.Ordinal));
        Assert.IsType<TimeoutException>(failure);
    }

    /// <summary>
    /// A change stream whose connection dies reports nothing any more and never ends, so the subscriber went on
    /// waiting for its wake while only its poll found work. It is opened again now, by the loop that already
    /// does so for a stream that fails, and that opening asks for one claim. Red before: one stream.
    /// </summary>
    [Fact]
    public async Task AChangeStreamThatGoesSilent_IsOpenedAgain()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30, useChangeStream: true) { NeverAnswered = static (call, number) => call == "next batch" && number == 1, Documents = 0 };

        await mongo.WithSubscriberAsync(static () => { }, async () =>
        {
            await mongo.EventuallyAsync(() => mongo.Count("next batch") == 1 && mongo.Clock.NextTimerDueAt is not null, "the silent stream has a limit");
            var claims = mongo.Count("claim");
            mongo.Clock.Advance(TimeSpan.FromSeconds(10));
            await mongo.EventuallyAsync(() => mongo.Count("open the stream") == 2, "the stream is opened again");
            await mongo.EventuallyAsync(() => mongo.Count("claim") > claims, "the new stream asks for a claim");
        });

        var (_, failure) = Assert.Single(mongo.Log.Entries, static entry => entry.Message.StartsWith("MongoDB change-stream wake for queue worker failed", StringComparison.Ordinal));
        Assert.IsType<TimeoutException>(failure);
    }

    /// <summary>
    /// The limit is on one answer, not on the stream: the server answers a quiet one about once a second, with an
    /// empty batch. That keeps it open, without a wake and without a line in the log, for three times the limit here.
    /// </summary>
    [Fact]
    public async Task AQuietChangeStream_StaysOpen()
    {
        using var mongo = new SilentMongo(leaseSeconds: 30);
        using var stop = new CancellationTokenSource();
        var wakes = 0;
        var watch = mongo.Store.WatchQueueAsync(
            "worker",
            () =>
            {
                Interlocked.Increment(ref wakes);
                return Task.CompletedTask;
            },
            stop.Token);

        for (var second = 1; second <= 30; second++)
        {
            await mongo.EventuallyAsync(() => mongo.Count("next batch") == second, $"batch {second} is asked for");
            mongo.Clock.Advance(TimeSpan.FromSeconds(1));
        }

        await mongo.EventuallyAsync(() => mongo.Count("next batch") == 31, "the stream is still read");
        Assert.False(watch.IsCompleted);
        Assert.Equal(1, mongo.Count("open the stream"));
        Assert.Equal(0, Volatile.Read(ref wakes));
        Assert.Empty(mongo.Log.Messages);

        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => watch.WaitAsync(HangGuard));
    }

    // ---------------------------------------------------------------- helpers

    private static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "IOrders", MethodName = "Ship", Params = [] }
    };

    private static async Task AssertEndsAtAsync(SilentMongo mongo, Task<bool> work, int limitSeconds)
    {
        mongo.Clock.Advance(TimeSpan.FromSeconds(limitSeconds) - TimeSpan.FromMilliseconds(1));
        Assert.False(work.IsCompleted);
        mongo.Clock.Advance(TimeSpan.FromMilliseconds(1));
        var (_, failure) = await EndOfAsync(work);
        AssertLapsed(limitSeconds, failure);
    }

    private static void AssertLapsed(double limitSeconds, Exception? failure)
        => Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $"did not finish within {limitSeconds}s"),
            Assert.IsType<TimeoutException>(failure).Message,
            StringComparison.Ordinal);

    private static async Task<(bool Result, Exception? Failure)> EndOfAsync(Task<bool> work)
    {
        if (await Task.WhenAny(work, Task.Delay(HangGuard)) != work)
            Assert.Fail("The operation is still waiting for the server, long after its limit.");
        try
        {
            return (await work, null);
        }
        catch (Exception failure)
        {
            return (false, failure);
        }
    }

    /// <summary>
    /// The transport's store over a mocked driver that records its calls by name and leaves the ones that
    /// <see cref="NeverAnswered"/> picks without an answer, or answers them late. The time limits of the store run
    /// on <see cref="Clock"/>.
    /// </summary>
    private sealed class SilentMongo : IDisposable
    {
        private readonly TimeSpan _lease;
        private readonly DateTimeOffset _started;
        private readonly List<string> _calls = [];
        private readonly List<string> _answered = [];
        private readonly List<(Guid Id, IClientSessionHandle? Session, TimeSpan? MaxTime)> _writes = [];
        private readonly List<TimeSpan?> _claimMaxTimes = [];
        private readonly List<Guid> _claimedIds = [];
        private readonly TaskCompletionSource _cancelled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _unreadable;

        /// <param name="leaseSeconds">The transport's <c>LockTimeout</c>.</param>
        /// <param name="inheritedWTimeout">The <c>wtimeout</c> of the application's own write concern.</param>
        /// <param name="useChangeStream">Whether a subscriber watches the queue.</param>
        /// <param name="firstUse">The call of the first use that this is about; without one the first use is over.</param>
        public SilentMongo(int leaseSeconds, TimeSpan? inheritedWTimeout = null, bool useChangeStream = false, string? firstUse = null)
        {
            _lease = TimeSpan.FromSeconds(leaseSeconds);
            _started = Clock.GetUtcNow();
            Options = Microsoft.Extensions.Options.Options.Create(new MongoDbAsyncResponseTransportOptions
            {
                AutoCreateIndexes = firstUse == "create an index",
                UseOwnershipLedger = firstUse == "claim the collection",
                UseChangeStreamWake = useChangeStream,
                LockTimeout = _lease,
                DeadLetterRetention = TimeSpan.FromDays(1),
                PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                PublishRetryMaxDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(1),
                WorkerSubscriber = { EmptyPollDelay = TimeSpan.FromMinutes(10) }
            });

            var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
            if (inheritedWTimeout is { } wTimeout)
                database.SetupGet(db => db.Settings).Returns(new MongoDatabaseSettings { WriteConcern = WriteConcern.W1.With(wTimeout: wTimeout) });
            database
                .Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
                .Returns(Messages().Object);
            database
                .Setup(db => db.GetCollection<BsonDocument>(Options.Value.MessageCollection, It.IsAny<MongoCollectionSettings>()))
                .Returns(RawMessages().Object);
            database
                .Setup(db => db.GetCollection<BsonDocument>("asyncresponse_ownership", It.IsAny<MongoCollectionSettings>()))
                .Returns(Ledger().Object);
            Mock.Get(database.Object.Client)
                .Setup(client => client.StartSession(It.IsAny<ClientSessionOptions>(), It.IsAny<CancellationToken>()))
                .Returns(static () => Mock.Of<IClientSessionHandle>());
            Store = new MongoDbTransportStore(database.Object, Options, logger: Log.For<MongoDbTransportStore>());
            if (firstUse is null)
                typeof(MongoDbTransportStore).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(Store, true);
            Store.Clock = Clock;
        }

        public VirtualTimeProvider Clock { get; } = new();

        public CollectingLogger Log { get; } = new();

        public IOptions<MongoDbAsyncResponseTransportOptions> Options { get; }

        public MongoDbTransportStore Store { get; }

        /// <summary>Picks the calls that are never answered, by name and number (from 1 for each name).</summary>
        public Func<string, int, bool> NeverAnswered { get; set; } = static (_, _) => false;

        /// <summary>The error a call ends with, by name and number.</summary>
        public Func<string, int, Exception?> Fails { get; set; } = static (_, _) => null;

        /// <summary>How long the server takes for a call, by name and number; at once when it says nothing.</summary>
        public Func<string, int, TimeSpan?> AnsweredAfter { get; set; } = static (_, _) => null;

        /// <summary>What a call waits for before it is answered, by name and number; it fails when that fails.</summary>
        public Func<string, int, Task?> HeldUntil { get; set; } = static (_, _) => null;

        /// <summary>When there is a primary for the calls of this name; the driver holds them back until then.</summary>
        public (string Call, TimeSpan At)? PrimaryIsBackAt { get; set; }

        /// <summary>Whether a renewal, numbered from 1, finds the document under its <c>lock_id</c>.</summary>
        public Func<int, bool> RenewalsFind { get; set; } = static _ => true;

        /// <summary>How many claims find a document; the ones after that find the queue empty.</summary>
        public int Documents { get; set; } = 1;

        /// <summary>Completes when the token of a call that was never answered is cancelled.</summary>
        public Task Cancelled => _cancelled.Task;

        public TimeSpan? LastClaimMaxTime => ClaimMaxTimes.LastOrDefault();

        /// <summary>The limits the server was told for the claims, in order.</summary>
        public TimeSpan?[] ClaimMaxTimes
        {
            get { lock (_calls) return [.. _claimMaxTimes]; }
        }

        /// <summary>The ids of the documents the claims were answered with, in order.</summary>
        public Guid[] ClaimedIds
        {
            get { lock (_calls) return [.. _claimedIds]; }
        }

        /// <summary>The virtual time that has passed.</summary>
        public TimeSpan Elapsed => Clock.GetUtcNow() - _started;

        /// <summary>The documents written, in order: under which id, in which session, and with which limit for the server.</summary>
        public (Guid Id, IClientSessionHandle? Session, TimeSpan? MaxTime)[] Writes
        {
            get { lock (_calls) return [.. _writes]; }
        }

        public int Count(string call)
        {
            lock (_calls)
                return _calls.Count(made => made == call);
        }

        /// <summary>How many calls of this name the server has answered without an error.</summary>
        public int Answered(string call)
        {
            lock (_calls)
                return _answered.Count(made => made == call);
        }

        /// <summary>Blocks until the store's index work has ended, for a logger that must not return before.</summary>
        public bool WaitForTheIndexWork()
        {
            var work = (IAsyncResult)typeof(MongoDbTransportStore).GetField("_indexWork", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Store)!;
            return work.AsyncWaitHandle.WaitOne(HangGuard);
        }

        public async Task<MongoDbTransportDelivery> ClaimAsync() => (await Store.TryClaimAsync("worker", _lease, CancellationToken.None))!;

        /// <summary>Starts an operation of the store; <c>false</c> is a burial that did not take place.</summary>
        public async Task<bool> RunAsync(string operation)
        {
            switch (operation)
            {
                case "claim an unreadable document":
                    _unreadable = true;
                    goto case "claim";
                case "claim":
                    await Store.TryClaimAsync("worker", _lease, CancellationToken.None);
                    return true;
                case "ack":
                    await (await ClaimAsync()).AckAsync();
                    return true;
                case "release":
                    await (await ClaimAsync()).NakAsync(TimeSpan.FromSeconds(5));
                    return true;
                case "bury":
                    return await (await ClaimAsync()).DeadLetterAsync(new InvalidOperationException("handler failed"), true, CancellationToken.None);
                case "publish":
                    await Store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
                    return true;
                case "watch":
                    await Store.WatchQueueAsync("worker", static () => Task.CompletedTask, CancellationToken.None);
                    return true;
                default:
                    throw new ArgumentOutOfRangeException(nameof(operation), operation, null);
            }
        }

        public MongoDbMessageDispatcher Dispatcher(Func<Task> handler, bool earlyAck)
        {
            var subscriber = new MongoDbSubscriberOptions();
            if (earlyAck)
                subscriber.UseAckAfterEnqueue(1, 8, HangGuard);
            Options.Value.HostShutdownTimeout = null;
            return new MongoDbMessageDispatcher((_, _) => handler(), Options.Value, subscriber, Log, MongoDbSubscriberRole.Worker, Clock);
        }

        /// <summary>Runs <paramref name="body"/> while a worker subscriber consumes the queue.</summary>
        public async Task WithSubscriberAsync(Action handler, Func<Task> body)
        {
            var ingress = new Mock<IAsyncResponseIngress>();
            ingress.Setup(instance => instance.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(() =>
            {
                handler();
                return Task.CompletedTask;
            });
            using var subscriber = new MongoDbWorkerSubscriber(Options, Store, ingress.Object, Log.For<MongoDbWorkerSubscriber>());
            using var stopping = new CancellationTokenSource();
            await subscriber.StartAsync(CancellationToken.None);
            try
            {
                await body();
            }
            finally
            {
                // Within bounds: one that waits for a server that never answers would not stop either.
                stopping.CancelAfter(HangGuard);
                await subscriber.StopAsync(stopping.Token);
            }

            Assert.False(stopping.IsCancellationRequested, "The subscriber did not stop.");
        }

        /// <summary>Moves the clock from timer to timer until <paramref name="work"/> has ended.</summary>
        public async Task LetTimePassAsync(Task work)
        {
            await EventuallyAsync(
                () =>
                {
                    if (!work.IsCompleted && Clock.NextTimerDueAt is { } due)
                        Clock.AdvanceTo(due);
                    return work.IsCompleted;
                },
                "the delivery is settled");
            await work;
        }

        public async Task EventuallyAsync(Func<bool> condition, string what)
        {
            var deadline = DateTime.UtcNow + HangGuard;
            while (!condition())
            {
                if (DateTime.UtcNow > deadline)
                {
                    lock (_calls)
                        Assert.Fail($"Not in time: {what}. Calls so far: {string.Join(", ", _calls)}.");
                }

                await Task.Delay(5);
            }
        }

        public void Dispose() => Store.Dispose();

        private async Task<T> Answer<T>(string call, Func<T> result, CancellationToken cancellationToken)
        {
            var number = Record(call);
            if (NeverAnswered(call, number))
                return await Silence<T>(cancellationToken);

            var wait = AnsweredAfter(call, number) ?? (PrimaryIsBackAt is { } outage && outage.Call == call ? outage.At - Elapsed : TimeSpan.Zero);
            if (wait > TimeSpan.Zero)
                await Task.Delay(wait, Clock, cancellationToken);
            // Not back to the test's own context, which may be blocked in a logger (see WaitForTheIndexWork).
            if (HeldUntil(call, number) is { } held)
                await held.ConfigureAwait(false);
            if (Fails(call, number) is { } failure)
                throw failure;

            lock (_calls)
                _answered.Add(call);
            return result();
        }

        private int Record(string call)
        {
            lock (_calls)
            {
                _calls.Add(call);
                return _calls.Count(made => made == call);
            }
        }

        // Like the driver on a dead connection, except that it does not even end when it is cancelled.
        private Task<T> Silence<T>(CancellationToken cancellationToken)
        {
            cancellationToken.Register(() => _cancelled.TrySetResult());
            return new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously).Task;
        }

        private Mock<IMongoCollection<MongoTransportMessageDocument>> Messages()
        {
            var arguments = new RenderArgs<MongoTransportMessageDocument>(BsonSerializer.LookupSerializer<MongoTransportMessageDocument>(), BsonSerializer.SerializerRegistry);
            var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
            messages
                .Setup(collection => collection.UpdateOneAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, UpdateOptions? options, CancellationToken token) =>
                {
                    if (options is { IsUpsert: true })
                        return Write<UpdateResult>(filter, null, null, static () => new UpdateResult.Acknowledged(1, 1, BsonNull.Value), token);

                    var changes = update.Render(arguments).ToString()!;
                    if (changes.Contains("dead_letter_reason", StringComparison.Ordinal))
                        return Answer<UpdateResult>("bury", static () => new UpdateResult.Acknowledged(1, 1, BsonNull.Value), token);

                    return changes.Contains("available_at", StringComparison.Ordinal)
                        ? Answer<UpdateResult>("release", static () => new UpdateResult.Acknowledged(1, 1, BsonNull.Value), token)
                        : Answer<UpdateResult>("renew", () => new UpdateResult.Acknowledged(RenewalsFind(Count("renew")) ? 1 : 0, 0, BsonNull.Value), token);
                });
            messages
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> _, FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument> options, CancellationToken token)
                    => Write<BsonDocument>(filter, null, options.MaxTime, static () => null!, token));
            messages
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<IClientSessionHandle>(),
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((IClientSessionHandle session, FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> _, FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument> options, CancellationToken token)
                    => Write<BsonDocument>(filter, session, options.MaxTime, static () => null!, token));
            var indexes = new Mock<IMongoIndexManager<MongoTransportMessageDocument>>();
            indexes
                .Setup(manager => manager.ListAsync(It.IsAny<CancellationToken>()))
                .Returns((CancellationToken token) => Answer<IAsyncCursor<BsonDocument>>("list the indexes", static () => new MongoListCursor<BsonDocument>([]), token));
            indexes
                .Setup(manager => manager.CreateOneAsync(It.IsAny<CreateIndexModel<MongoTransportMessageDocument>>(), It.IsAny<CreateOneIndexOptions>(), It.IsAny<CancellationToken>()))
                .Returns((CreateIndexModel<MongoTransportMessageDocument> _, CreateOneIndexOptions _, CancellationToken token) => Answer("create an index", static () => "created", token));
            messages.SetupGet(collection => collection.Indexes).Returns(indexes.Object);
            messages
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(), It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoTransportMessageDocument> _, CancellationToken token) => Answer<DeleteResult>("delete", static () => new DeleteResult.Acknowledged(1), token));
            messages
                .Setup(collection => collection.FindAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<FindOptions<MongoTransportMessageDocument, Guid>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoTransportMessageDocument> _, FindOptions<MongoTransportMessageDocument, Guid> _, CancellationToken token)
                    => Answer<IAsyncCursor<Guid>>("find expired", static () => new MongoListCursor<Guid>([Guid.NewGuid()]), token));
            messages
                .Setup(collection => collection.DeleteManyAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<DeleteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoTransportMessageDocument> _, DeleteOptions _, CancellationToken token)
                    => Answer<DeleteResult>("delete expired", static () => new DeleteResult.Acknowledged(1), token));
            messages
                .Setup(collection => collection.WatchAsync(
                    It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                    It.IsAny<ChangeStreamOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>> _, ChangeStreamOptions _, CancellationToken token)
                    => Answer<IChangeStreamCursor<ChangeStreamDocument<MongoTransportMessageDocument>>>("open the stream", () => new QuietStream(this), token));
            return messages;

            Task<T> Write<T>(FilterDefinition<MongoTransportMessageDocument> filter, IClientSessionHandle? session, TimeSpan? maxTime, Func<T> result, CancellationToken token)
            {
                lock (_calls)
                    _writes.Add((filter.Render(arguments)["_id"].AsGuid, session, maxTime));
                return Answer("write", result, token);
            }
        }

        private Mock<IMongoCollection<BsonDocument>> Ledger()
        {
            var ledger = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning();
            ledger
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<BsonDocument> _, UpdateDefinition<BsonDocument> _, FindOneAndUpdateOptions<BsonDocument, BsonDocument> _, CancellationToken token)
                    => Answer<BsonDocument>("claim the collection", static () => null!, token));
            return ledger;
        }

        private Mock<IMongoCollection<BsonDocument>> RawMessages()
        {
            var raw = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning();
            raw
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, RawBsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<BsonDocument> _, UpdateDefinition<BsonDocument> _, FindOneAndUpdateOptions<BsonDocument, RawBsonDocument> options, CancellationToken token) =>
                {
                    lock (_calls)
                        _claimMaxTimes.Add(options.MaxTime);
                    return Answer("claim", NextDocument, token);
                });
            raw
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<BsonDocument>>(), It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<BsonDocument> _, CancellationToken token) => Answer<DeleteResult>("raw delete", static () => new DeleteResult.Acknowledged(1), token));
            return raw;
        }

        // The driver's signature says non-null, and a null document is how it reports an empty queue.
        private RawBsonDocument NextDocument()
        {
            if (Documents == 0)
                return null!;

            Documents--;
            if (_unreadable)
                return new RawBsonDocument(new BsonDocument { ["_id"] = ObjectId.GenerateNewId(), ["queue"] = "worker", ["payload"] = "{}" }.ToBson());

            var document = new MongoTransportMessageDocument { Id = Guid.NewGuid(), Queue = "worker", Payload = "{}", Attempts = 1 };
            lock (_calls)
                _claimedIds.Add(document.Id);
            return new RawBsonDocument(document.ToBson());
        }

        /// <summary>A change stream on which nothing happens: the server answers after a second, with an empty batch.</summary>
        private sealed class QuietStream(SilentMongo mongo) : IChangeStreamCursor<ChangeStreamDocument<MongoTransportMessageDocument>>
        {
            public IEnumerable<ChangeStreamDocument<MongoTransportMessageDocument>> Current => [];

            public async Task<bool> MoveNextAsync(CancellationToken cancellationToken = default)
            {
                // Armed before the call is counted, so whoever sees the count can move the clock.
                var second = mongo.NeverAnswered("next batch", mongo.Count("next batch") + 1)
                    ? mongo.Silence<bool>(cancellationToken)
                    : Task.Delay(TimeSpan.FromSeconds(1), mongo.Clock, cancellationToken);
                mongo.Record("next batch");
                await second;
                return true;
            }

            public bool MoveNext(CancellationToken cancellationToken = default) => throw new NotSupportedException();

            public BsonDocument GetResumeToken() => new();

            public void Dispose()
            {
            }
        }
    }
}
