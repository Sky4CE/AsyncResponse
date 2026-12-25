using StackExchange.Redis;
using System.Net;

namespace AsyncResponse.Channels.Redis;

/// <summary>
/// What this process has seen of each Redis endpoint's connection, so that the liveness probe can
/// tell a zero that proves no waiter is live from one an outage explains: the same outage dropped
/// the waiters' connections, and their clients may still be on the way back to their subscriptions.
/// <para>
/// One rule decides which nodes count: those that may be carrying subscriptions. A node gets that
/// mark when it is seen up as a primary, or when a probe sees a subscriber on it. The role alone does
/// not tell, because a subscription stays on a node that is demoted in place, and moves to a replica
/// while the primary is out of reach. The outage of a marked node starts a grace, and a probe that a
/// marked node leaves without an answer cannot conclude that nobody is there.
/// </para>
/// <para>
/// An outage takes the mark away, so that a demoted node that keeps restarting does not hold the
/// grace open. The node gets it back once it has stayed up for a full grace: perhaps only this
/// process's connection broke, and everybody else's subscriptions never left the node. Its return
/// starts the grace over only when it is a primary now, since only then may the waiters' clients have
/// been waiting for this very node. One that is back as a replica keeps the time of its outage.
/// </para>
/// <para>
/// The multiplexer's events only prompt a look; they prove nothing. StackExchange.Redis raises no
/// <c>ConnectionFailed</c> for a connection its heartbeat finds dead, so a node that answers again
/// at the same address raises <c>ConnectionRestored</c> alone, and one that accepts connections but
/// never replies raises nothing at all. It raises <c>ConnectionRestored</c> for the first connection
/// too, and hands out the two events on separate work items that can swap. Every look therefore
/// reads the endpoint as it is now and compares it with the look before, under one lock. A
/// connection replaced in between shows in the socket count, which grows by one with every
/// connection attempt.
/// </para>
/// <para>
/// The count also tells of an outage from before the first look: the channel can be younger than the client,
/// and the process can have started while Redis was away. A connection that stands since the first attempt has
/// had none. After more attempts the node was out of reach, and as nobody can say how long ago, that counts as if
/// it were now.
/// </para>
/// </summary>
internal sealed class RedisEndPointOutages(TimeProvider _timeProvider)
{
    // Only endpoints this process has been connected to.
    private readonly Dictionary<EndPoint, EndPointState> _endPoints = new();

    /// <summary>What one look at an endpoint found.</summary>
    /// <param name="IsConnected">Whether the endpoint was connected.</param>
    /// <param name="InGrace">Whether an outage of the endpoint still keeps a zero unknown.</param>
    /// <param name="MayCarrySubscriptions">Whether a zero needs the endpoint's own answer.</param>
    internal readonly record struct Observation(bool IsConnected, bool InGrace, bool MayCarrySubscriptions);

    /// <summary>
    /// Looks at one endpoint: records what changed since the look before and returns where it
    /// stands. <paramref name="server"/> is <c>null</c> for an endpoint the multiplexer no longer
    /// defines; <paramref name="failureReported"/> says that a <c>ConnectionFailed</c> prompted the
    /// look, and <paramref name="channelBegins"/> that the channel is only being created.
    /// </summary>
    public Observation Observe(EndPoint endPoint, IServer? server, long now, bool failureReported = false, bool channelBegins = false)
    {
        lock (_endPoints)
        {
            // The count is read first: a connection replaced between the two reads then leaves the
            // older count behind, and the next look notices.
            var counters = server?.GetCounters()?.Interactive;
            var sockets = counters?.SocketCount;
            var connected = server is { IsConnected: true };
            var primary = server is { IsReplica: false };

            if (!_endPoints.TryGetValue(endPoint, out var state))
            {
                // Nobody else is coming back to a node that this process has reached at its first attempt, and
                // one that it has never reached is no failover in progress: no command was ever written to it. When
                // the channel begins, a replica's outage counts as well, since it may have been a primary then. Later
                // it does not: the waiters' clients had another primary to go to all the while.
                var hadAnOutage = sockets > 1 && (channelBegins ? connected || counters!.OperationCount > 0 : connected && primary);
                if (connected || hadAnOutage)
                {
                    _endPoints[endPoint] = state = new EndPointState { MayCarrySubscriptions = connected && primary, Sockets = sockets };
                    if (hadAnOutage)
                        state.BeginInGrace(connected, now);
                }

                return new Observation(connected, hadAnOutage, MayCarrySubscriptions: connected && primary);
            }

            // Up now as at the look before, but on another connection: it went down and came back
            // unnoticed. Without a count to compare, a failure event for an endpoint that is up says
            // the same. With one, an unchanged count means that event is stale: a failed attempt
            // from before the first connection, or an outage that is already recorded.
            var replaced = connected
                && state.DownSince is null
                && (sockets is not null && state.Sockets is not null ? sockets != state.Sockets : failureReported);
            Record(state, connected, replaced, primary, now);
            if (connected)
            {
                state.MayCarrySubscriptions |= primary;
                state.Sockets = sockets;
            }

            return new Observation(connected, InGrace(state, now), state.MayCarrySubscriptions);
        }
    }

    /// <summary>Notes that the endpoint has just reported a subscriber.</summary>
    public void SubscriberSeen(EndPoint endPoint)
    {
        lock (_endPoints)
        {
            if (_endPoints.TryGetValue(endPoint, out var state))
                state.SeeSubscriber();
        }
    }

    /// <summary>
    /// Settles the endpoints the multiplexer no longer lists. One whose grace still runs is kept, and
    /// returned: the multiplexer can drop a dead primary within a second, as soon as the topology
    /// stops naming it, while the waiters' clients take as long as after any other failover. The rest
    /// are forgotten.
    /// </summary>
    public EndPoint? SettleUnlisted(EndPoint[] listed, Func<EndPoint, IServer?> findServer, long now)
    {
        lock (_endPoints)
        {
            var unlisted = _endPoints.Count;
            foreach (var endPoint in listed)
            {
                if (_endPoints.ContainsKey(endPoint))
                    unlisted--;
            }

            if (unlisted == 0)
                return null;

            EndPoint? withinGrace = null;
            foreach (var (endPoint, state) in _endPoints)
            {
                if (Array.IndexOf(listed, endPoint) >= 0)
                    continue;

                // Still connected: the multiplexer lists the same node under another address now.
                var server = findServer(endPoint);
                Record(
                    state,
                    connected: server is { IsConnected: true },
                    replaced: false,
                    primary: server is { IsConnected: true, IsReplica: false },
                    now);

                if (InGrace(state, now))
                    withinGrace ??= endPoint;
                else
                    _endPoints.Remove(endPoint);
            }

            return withinGrace;
        }
    }

    /// <summary>Moves an endpoint to up or down as a look found it; one that was replaced did both.</summary>
    private void Record(EndPointState state, bool connected, bool replaced, bool primary, long now)
    {
        // First: when this look finds the endpoint down, the time it had stayed up until now still counts.
        if (state.UpSince is { } upSince
            && _timeProvider.GetElapsedTime(upSince, now) >= RedisAsyncResponseChannel.RestoredEndPointGrace)
        {
            state.StayedUp();
        }

        if (replaced || !connected)
            state.GoDown(primary, now);
        if (connected)
            state.ComeBack(primary, now);
    }

    private bool InGrace(EndPointState state, long now)
        => state.GraceFrom is { } graceFrom
            && _timeProvider.GetElapsedTime(graceFrom, now) < (state.DownSince is null
                ? RedisAsyncResponseChannel.RestoredEndPointGrace
                : RedisAsyncResponseChannel.DisconnectedEndPointGrace);

    private sealed class EndPointState
    {
        /// <summary>When it was first seen down (timestamp on the channel's clock); <c>null</c> while it is up.</summary>
        public long? DownSince { get; private set; }

        /// <summary>When it was last seen back from an outage; <c>null</c> while it is down, and before its first outage.</summary>
        public long? UpSince { get; private set; }

        /// <summary>When its last grace started; <c>null</c> until an outage has started one.</summary>
        public long? GraceFrom { get; private set; }

        /// <summary>Whether it may be carrying subscriptions: the mark of the class summary.</summary>
        public bool MayCarrySubscriptions { get; set; }

        // Whether an outage took the mark, and the node has not stayed up long enough since to get it
        // back. Kept through further outages: this process's connection may break more than once.
        private bool _markTaken;

        /// <summary>Its socket count when it was last seen up; <c>null</c> when none is reported.</summary>
        public long? Sockets { get; set; }

        /// <summary>
        /// Records an outage from before the first look, which has ended or still goes on. It gives no mark: nobody
        /// knows whether the node carried subscriptions.
        /// </summary>
        public void BeginInGrace(bool connected, long now)
        {
            GraceFrom = now;
            if (connected)
                UpSince = now;
            else
                DownSince = now;
        }

        /// <summary>
        /// Records that the endpoint is down, once per outage. Its role now counts too: it may have
        /// been promoted since it was last looked at.
        /// </summary>
        public void GoDown(bool primary, long now)
        {
            if (DownSince is not null)
                return;

            DownSince = now;
            UpSince = null;
            if (primary || MayCarrySubscriptions)
            {
                GraceFrom = now;
                _markTaken = true;
            }

            MayCarrySubscriptions = false;
        }

        /// <summary>Records that the endpoint is up again; does nothing for one that was not down.</summary>
        public void ComeBack(bool primary, long now)
        {
            if (DownSince is null)
                return;

            DownSince = null;
            UpSince = now;
            if (primary)
                GraceFrom = now;
        }

        /// <summary>Records that the endpoint has stayed up for a full grace since its last outage.</summary>
        public void StayedUp()
        {
            MayCarrySubscriptions |= _markTaken;
            _markTaken = false;
        }

        /// <summary>
        /// Records that the endpoint reported a subscriber. If it has gone down since it answered,
        /// that outage took the subscriber with it, and counts after all.
        /// </summary>
        public void SeeSubscriber()
        {
            if (DownSince is { } downSince)
            {
                GraceFrom = downSince;
                _markTaken = true;
            }
            else
            {
                MayCarrySubscriptions = true;
            }
        }
    }
}
