using Microsoft.Extensions.Options;

namespace AsyncResponse;

/// <summary>
/// How the subscribers of one host are doing. Every transport reports here whether each of its subscribers receives, and
/// the health check and the gauges read it: a subscriber that is refused by its broker goes on trying for as long as the
/// process lives, and to everything outside the process that looks like a quiet queue.
/// </summary>
internal sealed class SubscriberStates(IOptions<AsyncResponseOptions>? options = null, TimeProvider? timeProvider = null)
{
    private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;
    private readonly List<SubscriberState> _all = [];

    /// <summary>See <see cref="AsyncResponseOptions.TakeJobsBeforeHostStarted"/>.</summary>
    public bool TakesJobsBeforeHostStarted => options?.Value.TakeJobsBeforeHostStarted ?? false;

    /// <summary>
    /// Adds a subscriber that has been started. The caller disposes what it gets once the subscriber has ended.
    /// </summary>
    /// <param name="transport">The transport as in its other instruments: <c>nats</c>, <c>sqs</c>.</param>
    /// <param name="role"><c>worker</c> or <c>response</c>.</param>
    /// <param name="source">What it reads: the queue, topic, stream or subject.</param>
    public SubscriberState Add(string transport, string role, string source)
    {
        var state = new SubscriberState(this, transport, role, source, _clock);
        lock (_all)
            _all.Add(state);
        AsyncResponseDiagnostics.Track(state);
        return state;
    }

    /// <summary>The subscribers that have been started and have not ended.</summary>
    public SubscriberState[] All
    {
        get
        {
            lock (_all)
                return [.. _all];
        }
    }

    internal void Remove(SubscriberState state)
    {
        lock (_all)
            _all.Remove(state);
        AsyncResponseDiagnostics.Untrack(state);
    }
}

/// <summary>What one subscriber does right now (see <see cref="SubscriberStates"/>).</summary>
internal enum SubscriberCondition
{
    /// <summary>Started, and its broker has not answered it yet.</summary>
    Starting,

    /// <summary>
    /// Takes nothing on purpose: the application has not started, it is stopping, or every place is taken since the last
    /// attempt failed (see <see cref="SubscriberState.WaitForRoomAsync"/>).
    /// </summary>
    Paused,

    /// <summary>Its broker has answered the last receive, with or without a message.</summary>
    Receiving,

    /// <summary>The last attempt has failed, and it tries again.</summary>
    Failing,

    /// <summary>It will not receive again before the process is restarted.</summary>
    GivenUp
}

/// <summary>One subscriber's entry in <see cref="SubscriberStates"/>. Its members never throw.</summary>
internal sealed class SubscriberState(SubscriberStates owner, string transport, string role, string source, TimeProvider clock) : IDisposable
{
    private readonly object _gate = new();
    private volatile SubscriberCondition _condition;
    private long _since = clock.GetTimestamp();

    public string Transport { get; } = transport;

    public string Role { get; } = role;

    public string Source { get; } = source;

    /// <summary>How many durable flows wait in this subscriber; <c>null</c> where none can.</summary>
    public Func<int>? CountWaitingFlows { get; set; }

    /// <summary>
    /// How many flows may wait before it counts as too many. <c>null</c> or zero for no such number: with a limit of zero
    /// every wait is meant to hold up the queue. Where the broker hands out only so many messages at once, it is one less
    /// than that, because nothing more arrives while as many wait.
    /// </summary>
    public int? WaitingLimit { get; set; }

    public SubscriberCondition Condition => _condition;

    /// <summary>For how long the condition has been what it is. A subscriber that fails again and again has failed since the first time.</summary>
    public TimeSpan InThisConditionFor
    {
        get
        {
            lock (_gate)
                return clock.GetElapsedTime(_since);
        }
    }

    /// <summary>
    /// The broker has answered a receive, also with nothing. To be called after each one: it costs a read of a field
    /// while nothing changes.
    /// </summary>
    public void Receiving()
    {
        if (_condition is not SubscriberCondition.Receiving)
            Change(SubscriberCondition.Receiving);
    }

    /// <summary>The subscriber has failed and will try again. <see cref="SubscriberStates"/>' supervisor says so.</summary>
    public void Failed()
    {
        if (_condition is not SubscriberCondition.Failing)
            Change(SubscriberCondition.Failing);
    }

    /// <summary>It takes nothing for now, and that is as it should be.</summary>
    public void Paused() => Change(SubscriberCondition.Paused);

    /// <summary>
    /// What it has paused for is over, and its broker owes it an answer from here on. Some clients wait in silence for a
    /// broker that is out of reach, and nobody would miss a subscriber that still counted as paused.
    /// </summary>
    public void Starting() => Change(SubscriberCondition.Starting);

    /// <summary>Only a restart of the process helps.</summary>
    public void GaveUp() => Change(SubscriberCondition.GivenUp);

    /// <summary>
    /// Completes with <paramref name="room"/>, which a subscriber awaits before it asks its broker for more. With every
    /// place taken it asks for nothing, so a failure from before says nothing about the broker by now: it counts as paused
    /// until there is room, and only then its broker owes it an answer again. One that receives counts as receiving all along.
    /// </summary>
    public static async Task WaitForRoomAsync(SubscriberState? state, Task room)
    {
        var pauses = !room.IsCompleted && state is { Condition: SubscriberCondition.Starting or SubscriberCondition.Failing };
        if (pauses)
            state!.Paused();

        try
        {
            await room.ConfigureAwait(false);
        }
        finally
        {
            if (pauses)
                state!.Starting();
        }
    }

    /// <inheritdoc />
    public void Dispose() => owner.Remove(this);

    private void Change(SubscriberCondition condition)
    {
        lock (_gate)
        {
            // What has been given up stays so: later failures only repeat it.
            if (_condition == condition || _condition is SubscriberCondition.GivenUp)
                return;

            _since = clock.GetTimestamp();
            _condition = condition;
        }
    }
}
