using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Testing;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, what a database channel makes of its store going away
/// (<c>AsyncResponse.Channels.StoreOutageWatch</c>, compiled into all three packages): how long after an
/// outage a subscriber count of zero proves nothing, and that this ends. On the default options a row
/// lives for 30 s and is renewed every 10 s, so a live waiter always has 20 s left.
/// </summary>
public sealed class Round69DbChannelOutageTests
{
    public static TheoryData<Type> Channels =>
    [
        typeof(PostgreSqlAsyncResponseChannel),
        typeof(SqlServerAsyncResponseChannel),
        typeof(MongoDbAsyncResponseChannel)
    ];

    /// <summary>A live waiter has that long to renew its row once the store is back.</summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public void AfterAnOutageLongerThanARowLasts_AZeroProvesNothing_UntilEveryWaiterCouldRenewItsRow(Type channel)
    {
        var store = new WatchedStore(channel);
        store.Answers();
        store.IsAwayFor(35);
        store.Answers();

        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(19.5);
        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(0.5);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// A process that seldom publishes: its calls fail when the outage begins, and the next one is answered
    /// long after. The store may have come back only just now, so the waiters' time starts with that answer.
    /// Counted from the last failure, it was over before the store was back.
    /// </summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public void TheWaitersTime_StartsWithTheFirstAnswer_NotWithTheLastFailure(Type channel)
    {
        var store = new WatchedStore(channel);
        store.Answers();
        store.IsAwayFor(2);
        store.Passes(43); // Nothing is published meanwhile.
        store.Answers();

        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(19.5);
        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(0.5);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>The same when the call that ran into the outage was an insert, and what is answered first is a count.</summary>
    [Fact]
    public void AnOutageOnlyWritesRanInto_CountsFromTheFirstAnswerToo()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.Passes(1);
        store.Fails(write: true);
        store.Passes(1);
        store.Fails(write: true);
        store.Passes(43);
        store.Answers();

        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(20);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>Two failed deliveries of one response, a minute apart, with nothing answered between them.</summary>
    [Fact]
    public void FailuresFarApart_AreOneOutage_WhenNothingWasAnsweredBetweenThem()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.Passes(1);
        store.Fails();
        store.Passes(60);
        store.Fails();
        store.Passes(0.25);
        store.Answers();

        Assert.True(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// The store has answered for an hour when something is written again for the first time. That it is
    /// back is no news, so the waiters' time does not start over.
    /// </summary>
    [Fact]
    public void TheFirstWriteLongAfterTheOutage_DoesNotStartTheWaitersTimeAgain()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers(write: true);
        store.IsAwayFor(35);
        store.Answers();
        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(20);
        Assert.False(store.RowsMayHaveLapsed);

        store.Passes(3600);
        store.Answers(write: true);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>Inserts that fail for a second, in a store that was away no longer than that.</summary>
    [Fact]
    public void AShortFailureOfWrites_IsNoOutage_HoweverLateItIsLookedAt()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers(write: true);
        store.Passes(1);
        store.Fails(write: true);
        store.Passes(1);
        store.Fails(write: true);
        store.Passes(0.5);
        store.Answers();
        Assert.False(store.RowsMayHaveLapsed);

        store.Passes(12);
        store.Answers();
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// What the wake listener hears counts as an answer while nothing else has failed: a process that has not
    /// published for an hour then knows that the store was there until just before a short restart.
    /// </summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public void AListenerThatIsAnswered_VouchesForTheStore_WhileNothingFails(Type channel)
    {
        var store = new WatchedStore(channel);
        store.Answers();
        store.Passes(3600);
        Assert.True(store.AnswersTheListener());
        store.IsAwayFor(2);
        store.Answers();

        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// The listener's own connection still works, and no other call gets through for 35 s. The listener is told
    /// each time that this says nothing, and the outage counts as one.
    /// </summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public void AListenerThatIsAnswered_DoesNotEndTheFailuresOfOtherCalls(Type channel)
    {
        var store = new WatchedStore(channel);
        store.Answers();
        for (var i = 0; i < 7; i++)
        {
            store.IsAwayFor(5);
            Assert.False(store.AnswersTheListener());
        }

        store.Answers();
        Assert.True(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// The last thing written failed, and a read has been answered since. The listener does not have to ask
    /// again and again until something is written, which may be never.
    /// </summary>
    [Fact]
    public void AFailedWriteOfThePast_DoesNotKeepTheListenerAsking()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers(write: true);
        store.Passes(1);
        store.Fails(write: true);
        Assert.False(store.AnswersTheListener());

        store.Answers();
        Assert.True(store.AnswersTheListener());
    }

    /// <summary>A restart of a few seconds costs no live waiter its row, so no callback has to wait for it.</summary>
    [Fact]
    public void AnOutageTooShortToCostAWaiterItsRow_ChangesNothing()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.IsAwayFor(9);
        store.Answers();

        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// A deadlock, or a pooled connection a firewall closed in a quiet hour: the call fails, and the next one
    /// gets through. Nothing says that the store was away.
    /// </summary>
    [Fact]
    public void AFailureWhoseRepetitionGetsThrough_IsNoOutage_HoweverQuietItWasBefore()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.Passes(3600);
        store.Fails();
        store.Passes(0.25);
        store.Answers();

        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>The callback of a waiter that is gone would otherwise never run on a flaky connection.</summary>
    [Fact]
    public void AFailedCallEveryTwentySeconds_NeverMakesAZeroUnknown()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        for (var i = 0; i < 50; i++)
        {
            store.Passes(20);
            store.Fails();
            store.Passes(0.25);
            store.Answers();
            Assert.False(store.RowsMayHaveLapsed);
        }
    }

    /// <summary>
    /// A host that was restarted by the outage has no answer to look back on. It cannot tell how long the
    /// store has been away, so the first failure is enough, and a start without one changes nothing.
    /// </summary>
    [Fact]
    public void AProcessThatHasHadNoAnswerYet_TakesTheFirstFailureForAnOutage()
    {
        var started = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        started.Answers();
        Assert.False(started.RowsMayHaveLapsed);

        var startedMeanwhile = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        startedMeanwhile.Fails();
        startedMeanwhile.Passes(0.1);
        startedMeanwhile.Answers();
        Assert.True(startedMeanwhile.RowsMayHaveLapsed);
        startedMeanwhile.Passes(20);
        Assert.False(startedMeanwhile.RowsMayHaveLapsed);
    }

    /// <summary>One call that hung for the whole outage is as good as many that failed.</summary>
    [Fact]
    public void ACallThatHungThroughTheOutage_CountsFromItsStart()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.Passes(1);
        store.HangsFor(30);
        store.Passes(0.25);
        store.Answers();

        Assert.True(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// The call waits for a locked table, and the wake listener, on a connection of its own, is answered every
    /// second meanwhile. That says nothing about the call, nor about a waiter whose heartbeat waits with it.
    /// </summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public void ACallThatHungWhileTheListenerWasAnswered_CountsFromItsStart(Type channel)
    {
        var store = new WatchedStore(channel);
        store.Answers();
        var hanging = store.Now;
        for (var i = 0; i < 30; i++)
        {
            store.Passes(1);
            Assert.True(store.AnswersTheListener()); // Nothing has failed yet.
        }

        store.FailsSince(hanging);
        store.Passes(5);
        store.Answers();

        Assert.True(store.RowsMayHaveLapsed);
    }

    /// <summary>The same call while others are answered: a dead connection, not a store that is away.</summary>
    [Fact]
    public void ACallThatHungWhileOthersWereAnswered_IsNoOutage()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        var hanging = store.Now;
        for (var i = 0; i < 30; i++)
        {
            store.Passes(1);
            store.Answers();
        }

        store.FailsSince(hanging);
        store.Answers();

        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>A second outage soon after the first leaves the waiters what is left of their time.</summary>
    [Fact]
    public void ASecondOutageRightAfterTheFirst_StillLeavesTheWaitersTheirTime()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.IsAwayFor(35);
        store.Answers(write: true);
        store.Passes(5);
        store.IsAwayFor(40);
        store.Answers(write: true);

        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(13);
        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(2);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// A store that is away for 15 s of every 30 s, for an hour. The zeros must count for a good part of the
    /// time it answers, or the callback of a waiter that is gone would never run.
    /// </summary>
    [Fact]
    public void AStoreThatKeepsGoingAway_DoesNotPutTheCallbacksOffForEver()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        var answering = 0;
        var conclusive = 0;
        for (var i = 0; i < 120; i++)
        {
            store.IsAwayFor(15);
            for (var second = 0; second < 15; second++)
            {
                store.Answers(write: true);
                answering++;
                if (!store.RowsMayHaveLapsed)
                    conclusive++;
                store.Passes(1);
            }
        }

        Assert.True(conclusive * 3 >= answering, $"A zero counted in {conclusive} of the {answering} seconds the store answered.");
    }

    /// <summary>
    /// A database that has turned read-only, or whose disk is full: every count is answered, and no waiter in
    /// any process can renew its row.
    /// </summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public void WritesThatFailWhileReadsAreAnswered_MakeAZeroUnknown(Type channel)
    {
        var store = new WatchedStore(channel);
        store.Answers(write: true);
        void WritesFailFor(int seconds)
        {
            for (var i = 0; i < seconds; i++)
            {
                store.Passes(0.5);
                store.Fails(write: true);
                store.Passes(0.5);
                store.Answers();
            }
        }

        WritesFailFor(5);
        Assert.False(store.RowsMayHaveLapsed); // Every live row has more left than that.
        WritesFailFor(300);
        Assert.True(store.RowsMayHaveLapsed);

        store.Answers(write: true);
        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(20);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>The last waiter of the process ended while writes failed: nothing writes any more, and that must not count for ever.</summary>
    [Fact]
    public void FailedWritesNobodyRepeats_AreForgotten()
    {
        var store = new WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers(write: true);
        for (var i = 0; i < 40; i++)
        {
            store.Passes(1);
            store.Fails(write: true);
        }

        store.Answers();
        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(20);
        store.Answers();
        Assert.False(store.RowsMayHaveLapsed);

        store.Passes(60);
        store.Fails(write: true); // Hours or a minute later, a first one again.
        store.Passes(0.1);
        store.Answers();
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>One package's watch, on a clock of the test's own.</summary>
    internal sealed class WatchedStore
    {
        private readonly VirtualTimeProvider _clock = new();

        public WatchedStore(Type channel, TimeSpan? heartbeatInterval = null, TimeSpan? heartbeatTimeout = null)
        {
            object options = channel == typeof(PostgreSqlAsyncResponseChannel) ? new PostgreSqlAsyncResponseChannelOptions()
                : channel == typeof(SqlServerAsyncResponseChannel) ? new SqlServerAsyncResponseChannelOptions()
                : new MongoDbAsyncResponseChannelOptions();
            if (heartbeatInterval is not null)
                options.GetType().GetProperty("SubscriberHeartbeatInterval")!.SetValue(options, heartbeatInterval);
            if (heartbeatTimeout is not null)
                options.GetType().GetProperty("SubscriberHeartbeatTimeout")!.SetValue(options, heartbeatTimeout);
            Watch = Activator.CreateInstance(
                channel.Assembly.GetType("AsyncResponse.Channels.StoreOutageWatch", throwOnError: true)!,
                options,
                _clock)!;
        }

        /// <summary>The watch itself, to be put into a channel of the same package.</summary>
        public object Watch { get; }

        public long Now => _clock.GetTimestamp();

        public bool RowsMayHaveLapsed => (bool)Call("RowsMayHaveLapsed")!;

        /// <summary>Whether somebody waits for time to pass here: a publish that a count of zero does not satisfy yet.</summary>
        public bool IsWaitedOn => _clock.NextTimerDueAt is not null;

        public void Passes(double seconds) => _clock.Advance(TimeSpan.FromSeconds(seconds));

        public void Answers(bool write = false) => Call("Answered", write);

        /// <summary>Whether the wake listener's answer was taken for the store's.</summary>
        public bool AnswersTheListener() => (bool)Call("ListenerAnswered")!;

        public void Fails(bool write = false) => Call("Failed", Now, write);

        public void FailsSince(long startedAt) => Call("Failed", startedAt, false);

        public void HangsFor(double seconds)
        {
            var startedAt = Now;
            Passes(seconds);
            FailsSince(startedAt);
        }

        /// <summary>A second of silence, then a failure a second, reads and writes, until the store is back.</summary>
        public void IsAwayFor(int seconds)
        {
            for (var i = 0; i < seconds; i++)
            {
                Passes(1);
                Fails();
                Fails(write: true);
            }
        }

        private object? Call(string name, params object[] arguments)
            => Watch.GetType().GetMethod(name, BindingFlags.Instance | BindingFlags.Public)!.Invoke(Watch, arguments);
    }
}
