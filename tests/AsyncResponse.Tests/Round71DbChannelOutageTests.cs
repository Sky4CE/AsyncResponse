using AsyncResponse.Channels.PostgreSQL;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 71, what a database channel makes of its store going away (<c>AsyncResponse.Channels.StoreOutageWatch</c>):
/// every outage leaves the live waiters their whole time, however soon it follows the last one, and a store that keeps
/// going away still lets a subscriber count of zero prove something for a good part of the time.
/// </summary>
public sealed class Round71DbChannelOutageTests
{
    /// <summary>
    /// A failover and the failback, or a rolling restart of the nodes: away for 35 s, back for a while, away for 35 s
    /// again. Every live waiter has lost its row again and needs up to 20 s to renew it.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    [InlineData(15)]
    [InlineData(20)]
    [InlineData(25)]
    [InlineData(39)]
    [InlineData(41)]
    [InlineData(120)]
    public void EveryOutage_LeavesTheWaitersTheirWholeTime_HoweverSoonItFollowsTheLast(int secondsBetween)
    {
        var store = new Round69DbChannelOutageTests.WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers(write: true);
        store.IsAwayFor(35);
        store.Answers(write: true);
        for (var second = 0; second < secondsBetween; second++)
        {
            store.Passes(1);
            store.Answers(write: true);
        }

        store.IsAwayFor(35);
        store.Answers(write: true);

        Assert.True(store.RowsMayHaveLapsed, "The callbacks of live waiters run at once.");
        store.Passes(19.5);
        Assert.True(store.RowsMayHaveLapsed, "The waiters did not get their whole time.");
        store.Passes(0.5);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// A store that is up for some seconds at a time, for an hour, and away for long enough in between to cost the
    /// waiters their rows. Zeros must count for at least a third of the time it answers, whatever the pattern: the
    /// callback of a waiter that is really gone would never run otherwise.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(5)]
    [InlineData(10)]
    [InlineData(15)]
    [InlineData(20)]
    [InlineData(25)]
    public void AStoreThatKeepsGoingAway_StillLetsZerosCount(int secondsUp)
    {
        var store = new Round69DbChannelOutageTests.WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        var answering = 0;
        var conclusive = 0;
        while (answering < 1800)
        {
            store.IsAwayFor(15);
            for (var second = 0; second < secondsUp; second++)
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
    /// Two calls sit out a standstill of 25 s, and the insert is answered a millisecond before the count. That was the end
    /// of an outage, whichever of them came first.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AnAnswerAfterALongSilence_EndsAnOutage_WhicheverCallGetsIt(bool insertFirst)
    {
        var store = new Round69DbChannelOutageTests.WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        store.Passes(3600); // Nobody has asked for an hour, which is no silence.
        using var insert = store.Begins();
        store.Passes(0.5);
        using var count = store.Begins();
        store.Passes(25);

        (insertFirst ? insert : count).Answers(write: insertFirst);
        store.Passes(0.001);
        (insertFirst ? count : insert).Answers(write: !insertFirst);

        Assert.True(store.RowsMayHaveLapsed);
        store.Passes(20);
        Assert.False(store.RowsMayHaveLapsed);
    }

    /// <summary>A caller gives up on a call that has had no answer for 25 s. The next call is answered at once: the store has been away all the same.</summary>
    [Fact]
    public void ACallThatWasGivenUpAfterALongSilence_CountsAsOneThatFailed()
    {
        var store = new Round69DbChannelOutageTests.WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        var givenUp = store.Begins();
        store.Passes(25);
        givenUp.Dispose();
        store.Passes(1);

        using var next = store.Begins();
        next.Answers();

        Assert.True(store.RowsMayHaveLapsed);
    }

    /// <summary>Silence is what the calls make together: one takes over from the other, and none is long.</summary>
    [Fact]
    public void CallsThatTakeTurnsWithoutAnAnswer_AreOneSilence()
    {
        var store = new Round69DbChannelOutageTests.WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        var hanging = store.Begins();
        for (var i = 0; i < 4; i++)
        {
            store.Passes(3);
            var next = store.Begins();
            store.Passes(0.5);
            hanging.Dispose();
            hanging = next;
        }

        hanging.Answers();
        hanging.Dispose();

        Assert.True(store.RowsMayHaveLapsed);
    }

    /// <summary>
    /// A healthy store: calls one after the other and side by side, each answered within seconds, with quiet hours between
    /// them, and one on a dead connection that hangs while the others are answered. None of that is an outage.
    /// </summary>
    [Fact]
    public void CallsThatAreAnswered_AreNoOutage_HoweverLongOneOfThemHangs()
    {
        var store = new Round69DbChannelOutageTests.WatchedStore(typeof(PostgreSqlAsyncResponseChannel));
        store.Answers();
        var hanging = store.Begins();
        for (var i = 0; i < 20; i++)
        {
            using var call = store.Begins();
            store.Passes(5);
            call.Answers(write: true);
            Assert.False(store.RowsMayHaveLapsed);
        }

        hanging.Fails();
        hanging.Dispose();
        store.Passes(3600);
        using (var call = store.Begins())
        {
            store.Passes(5);
            call.Answers();
        }

        Assert.False(store.RowsMayHaveLapsed);
    }
}
