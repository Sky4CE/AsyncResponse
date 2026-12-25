using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;

namespace AsyncResponse;

/// <summary>
/// The places a subscriber has for the deliveries it works on, and the answer to when it may take the
/// next one. With one place, jobs run one at a time, in the order in which they were taken.
/// <para>
/// A durable flow that only waits (for the answer to a step, for a timer, for the lease of its run) gives
/// its place to the next delivery meanwhile, and takes one back before flow code goes on
/// (<see cref="DeliverySlot"/>). It goes ahead of what is still in the queue, and in turn with a delivery that
/// has been taken already and waits for its first place. So jobs still never run side by side, and a wait of days does not stop the
/// queue behind it. The delivery itself stays open for the whole wait: it is what wakes the run up again when
/// this process dies. That costs a renewal of its hold every few seconds, hence the limit on how many may
/// wait at once. Past it a wait keeps its place while another place is at work. Where waits have every place, one of them
/// gives its own away a second later (<see cref="PausePastTheLimit"/>): what they wait for may be a job of this very queue,
/// so the queue always goes on. But a subscriber does not take in a whole backlog, whatever it is that all of it waits for.
/// </para>
/// <para>
/// With several places, deliveries that name the same key still run one after the other, in the order in
/// which they were taken. One that waits for an earlier one of its key takes no place meanwhile, or a key with
/// many deliveries and a slow one in front would hold up all others; at most four times as many as there are
/// places wait like that. One that only waits still keeps the next one of its key behind it, unless it says that this may be
/// what it waits for (<see cref="DeliverySlot.LetNextOfKeyRun"/>).
/// </para>
/// <para>
/// One instance lives as long as its subscriber, across the subscriber's reconnects: deliveries that wait
/// go on while the consume loop is rebuilt.
/// </para>
/// </summary>
internal sealed class DeliverySlots
{
    private readonly object _gate = new();
    private readonly int _places;
    private readonly int _waitingLimit;
    private readonly Action<int>? _onManyWait;
    private readonly TimeProvider _clock;

    // Who wants a place: those who come back from a wait first, but one of them at a time while somebody new
    // waits. Many flows that come back would otherwise hold up a job that no other replica can take any more.
    private readonly LinkedList<DeliverySlot> _returning = new();
    private readonly LinkedList<DeliverySlot> _entering = new();
    private bool _newOneIsNext;

    // Who waits in its place, because _waitingLimit others have given theirs away, and another place is at work or the pause
    // is not over.
    private readonly LinkedList<DeliverySlot> _idle = new();

    private Dictionary<string, Task>? _lastOfKey;
    private TaskCompletionSource? _room;
    private TaskCompletionSource? _allEnded;
    private ExceptionDispatchInfo? _fault;
    private int _reportAt;
    private long? _pauseBegan; // see LastPlaceMayGo
    private ITimer? _pauseEnds;
    private bool _pausesNoMore;
    private int _running;
    private int _waiting;
    private int _behind;
    private int _taken;
    private int _open;

    /// <param name="places">How many deliveries may run at once.</param>
    /// <param name="waitingLimit">
    /// How many may wait without a second thought. More of them give their places away only when every place is kept by a
    /// wait, and one a second at most. With zero each one keeps its place, whatever comes of it.
    /// </param>
    /// <param name="onManyWait">
    /// Told how many deliveries wait when they are more than the limit, again each time their number has doubled, and
    /// anew once half of the limit has been reached from above. With a limit of zero, once, at the first wait. For the
    /// operator (see <see cref="WarnThatManyWait"/>).
    /// </param>
    /// <param name="clock">Measures <see cref="PausePastTheLimit"/>; the system clock when omitted.</param>
    public DeliverySlots(int places, int waitingLimit, Action<int>? onManyWait = null, TimeProvider? clock = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(places, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(waitingLimit);
        _places = places;
        _waitingLimit = waitingLimit;
        _onManyWait = onManyWait;
        _clock = clock ?? TimeProvider.System;
        _reportAt = FirstReport;
    }

    /// <summary>
    /// How long waits past the limit keep every place before one of them lets the next delivery in: long enough that a
    /// replica does not take in all there is, and short enough for whoever waits for a job further back.
    /// </summary>
    internal static readonly TimeSpan PausePastTheLimit = TimeSpan.FromSeconds(1);

    /// <summary>From how many waits on the operator hears of them first.</summary>
    private int FirstReport => _waitingLimit == int.MaxValue ? int.MaxValue : _waitingLimit + 1;

    /// <summary>How many deliveries only wait right now, with or without a place.</summary>
    public int Waiting
    {
        get
        {
            lock (_gate)
                return _waiting + _idle.Count;
        }
    }

    /// <summary>What an operator reads when more deliveries wait in a process than its subscriber was set up for.</summary>
    /// <param name="logger">The subscriber's.</param>
    /// <param name="queue">What it reads, in the words of its transport: "the SQS queue orders".</param>
    /// <param name="option">The option that sets the limit, by its full name.</param>
    /// <param name="limit">Its value.</param>
    /// <param name="waiting">How many wait.</param>
    public static void WarnThatManyWait(ILogger logger, string queue, string option, int limit, int waiting)
        => SafeLog.Try((logger, queue, option, limit, waiting), static s => s.logger.LogWarning(
            "{Waiting} messages from {Queue} only wait in this process, more than {Option} ({Limit}) allows for: durable flows for an answer, a timer or their turn, and on a response queue recovery callbacks for another response. What is behind them still runs, but one at a time, and each further one that only waits holds it up for a second. Every one that waits has the hold on its message renewed. Add replicas, or raise the option.",
            s.waiting, s.queue, s.option, s.limit));

    /// <summary>How many more deliveries may be taken right now: what a batched receive should ask for at most.</summary>
    public int Room
    {
        get
        {
            lock (_gate)
                return Math.Max(0, _places - _taken);
        }
    }

    /// <summary>
    /// Works on one delivery and completes when the next one may be taken: once this one has ended or only
    /// waits, or at once while there are places left. Also completes when <paramref name="stopping"/> trips,
    /// for a loop that takes nothing more; the delivery goes on (see <see cref="WhenAllEndedAsync"/>).
    /// <para>
    /// <paramref name="handle"/> runs from the start, so that it can keep the hold on its delivery alive; with
    /// several places on a thread of its own. Before it runs user code it has to await <see cref="DeliverySlot.TakeTurnAsync"/>, which waits for the
    /// place.
    /// </para>
    /// </summary>
    /// <param name="handle">Handles and settles the delivery.</param>
    /// <param name="key">Deliveries with the same key run one after the other; <c>null</c> for no such order.</param>
    /// <param name="stopping">The loop's own stop.</param>
    /// <exception cref="Exception">
    /// What this delivery, or an earlier one that nobody was waiting for any more, ended with: a subscriber's
    /// loop restarts over it, as it does over any other failure.
    /// </exception>
    public async Task RunAsync(Func<Task> handle, string? key = null, CancellationToken stopping = default)
    {
        var slot = new DeliverySlot(this);
        lock (_gate)
        {
            _open++;
            if (key is not null)
            {
                _lastOfKey ??= new Dictionary<string, Task>(StringComparer.Ordinal);
                slot.Key = key;
                slot.Turn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                slot.Previous = _lastOfKey.GetValueOrDefault(key);
                _lastOfKey[key] = slot.Turn.Task;
            }

            if (slot.Previous is { IsCompleted: false } && _behind < 4 * _places)
            {
                slot.State = DeliverySlotState.Behind;
                _behind++;
            }
            else
            {
                _taken++;
            }
        }

        _ = DriveAsync(slot, handle);
        await WaitForRoomAsync(stopping).ConfigureAwait(false);
    }

    /// <summary>
    /// Completes when a delivery may be taken, or when <paramref name="stopping"/> trips. For a loop that wants
    /// to know before it asks its broker for one. Throws like <see cref="RunAsync"/>.
    /// </summary>
    public async Task WaitForRoomAsync(CancellationToken stopping)
    {
        while (true)
        {
            Task room;
            lock (_gate)
            {
                if (_fault is { } fault)
                {
                    _fault = null;
                    fault.Throw();
                }

                if (_taken < _places || stopping.IsCancellationRequested)
                    return;

                room = (_room ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            }

            await room.WaitAsync(stopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    /// <summary>Whether a delivery that was started has not ended yet.</summary>
    public bool HasOpen
    {
        get
        {
            lock (_gate)
                return _open > 0;
        }
    }

    /// <summary>
    /// For the subscriber's stop: from here on nothing waits for <see cref="PausePastTheLimit"/>. What has been taken by then
    /// is to end, and a delivery that waits for its first place finds out only there that its host is stopping.
    /// </summary>
    public void PauseNoMore()
    {
        lock (_gate)
        {
            _pausesNoMore = true;
            Settle(wakeLoop: false);
        }
    }

    /// <summary>
    /// Completes when every delivery that was started has ended, those that wait included. For the
    /// subscriber's stop, after its loop has ended (<see cref="PauseNoMore"/>). Never throws: each delivery has settled for itself.
    /// </summary>
    public Task WhenAllEndedAsync()
    {
        lock (_gate)
        {
            PauseNoMore();
            if (_open == 0)
                return Task.CompletedTask;

            return (_allEnded ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
        }
    }

    private async Task DriveAsync(DeliverySlot slot, Func<Task> handle)
    {
        ExceptionDispatchInfo? fault = null;
        try
        {
            // With several places the loop takes the next delivery at once, also when this handler works for
            // long before it awaits anything.
            if (_places > 1)
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

            // In this frame, the one that awaits the handler: an AsyncLocal set in a callee does not come back.
            DeliverySlot.SetCurrent(slot);
            await handle().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            fault = ExceptionDispatchInfo.Capture(ex);
        }

        lock (_gate)
        {
            _fault ??= fault;
            Release(slot);
            LetNextOfKeyRun(slot);
            if (--_open == 0)
            {
                _allEnded?.TrySetResult();
                _allEnded = null;
            }

            // A fault is news for the loop also while every place is taken.
            Settle(wakeLoop: fault is not null);
        }
    }

    /// <summary>For <see cref="DeliverySlot.LetNextOfKeyRun"/>.</summary>
    internal void EndOrder(DeliverySlot slot)
    {
        lock (_gate)
            LetNextOfKeyRun(slot);
    }

    /// <summary>The next delivery with the key of <paramref name="slot"/> need not wait for it any longer.</summary>
    private void LetNextOfKeyRun(DeliverySlot slot)
    {
        if (slot is not { Turn: { } turn, Key: { } key } || _lastOfKey is not { } last)
            return;

        slot.Turn = null;
        if (last.GetValueOrDefault(key) == turn.Task)
            last.Remove(key);
        turn.TrySetResult();
    }

    /// <summary>Asks for a place. The task completes once <paramref name="slot"/> has it.</summary>
    internal Task EnterAsync(DeliverySlot slot, CancellationToken giveUp)
    {
        Task granted;
        lock (_gate)
        {
            if (slot.State is DeliverySlotState.Behind)
            {
                slot.State = DeliverySlotState.New;
                _behind--;
                _taken++;
            }

            // The usual case costs no more than the lock: nobody else wants the place.
            var free = _running < _places && _returning.Count == 0;
            switch (slot.State)
            {
                case DeliverySlotState.New when free && _entering.Count == 0:
                    slot.State = DeliverySlotState.Running;
                    _running++;
                    _pauseBegan = null;
                    return Task.CompletedTask;
                case DeliverySlotState.New:
                    slot.State = DeliverySlotState.Entering;
                    slot.Node = _entering.AddLast(slot);
                    break;
                case DeliverySlotState.Away:
                    slot.State = DeliverySlotState.Returning;
                    slot.Node = _returning.AddLast(slot);
                    _taken++;
                    break;
                case DeliverySlotState.Idle:
                    _idle.Remove(slot.Node!);
                    slot.Node = null;
                    slot.State = DeliverySlotState.Running;
                    return Task.CompletedTask;
                default:
                    return Task.CompletedTask;
            }

            slot.Granted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            granted = slot.Granted.Task;
            Settle(wakeLoop: false);
        }

        return granted.IsCompleted || !giveUp.CanBeCanceled ? granted : WaitOrGoWithoutAsync(slot, granted, giveUp);
    }

    private async Task WaitOrGoWithoutAsync(DeliverySlot slot, Task granted, CancellationToken giveUp)
    {
        await granted.WaitAsync(giveUp).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (granted.IsCompleted)
            return;

        lock (_gate)
        {
            // Granted in between: it has its place after all.
            if (slot.State is not (DeliverySlotState.Entering or DeliverySlotState.Returning))
                return;

            Release(slot);
            slot.State = DeliverySlotState.Without;
            Settle(wakeLoop: false);
        }
    }

    /// <summary>
    /// <paramref name="slot"/> only waits from here on: its place goes to the next one. Where as many as may wait do so
    /// already, it keeps the place while another one is at work, and for <see cref="PausePastTheLimit"/> where none is.
    /// </summary>
    internal void Leave(DeliverySlot slot)
    {
        var tell = 0;
        lock (_gate)
        {
            if (slot.State is DeliverySlotState.Without)
            {
                // It went on without a place. Now it waits like any other, and asks for one again afterwards.
                slot.State = DeliverySlotState.Away;
                _waiting++;
            }
            else if (slot.State is DeliverySlotState.Running)
            {
                slot.State = DeliverySlotState.Idle;
                slot.Node = _idle.AddLast(slot);
                Settle(wakeLoop: false);
            }
            else
            {
                return;
            }

            var waiting = _waiting + _idle.Count;
            if (waiting >= _reportAt)
            {
                tell = waiting;
                _reportAt = _waitingLimit == 0 || waiting > int.MaxValue / 2 ? int.MaxValue : 2 * waiting;
            }
        }

        // A flow's wait begins here: a logger that throws must not end it.
        if (tell > 0 && _onManyWait is { } report)
            SafeLog.Try((report, tell), static s => s.report(s.tell));
    }

    /// <summary>Takes <paramref name="slot"/> out of whatever it was counted in.</summary>
    private void Release(DeliverySlot slot)
    {
        switch (slot.State)
        {
            case DeliverySlotState.Behind:
                _behind--;
                break;
            case DeliverySlotState.New:
                _taken--;
                break;
            case DeliverySlotState.Entering:
                _entering.Remove(slot.Node!);
                _taken--;
                break;
            case DeliverySlotState.Running:
                _running--;
                _taken--;
                break;
            case DeliverySlotState.Idle:
                _idle.Remove(slot.Node!);
                _running--;
                _taken--;
                break;
            case DeliverySlotState.Away:
                _waiting--;
                break;
            case DeliverySlotState.Returning:
                _returning.Remove(slot.Node!);
                _waiting--;
                _taken--;
                break;
        }

        slot.Node = null;
        slot.State = DeliverySlotState.Ended;
    }

    /// <summary>Hands out what has become free, until nothing changes any more, and tells the loop when there is room.</summary>
    private void Settle(bool wakeLoop)
    {
        while (true)
        {
            if (_running < _places && (_newOneIsNext ? _entering.First ?? _returning.First : _returning.First ?? _entering.First) is { } next)
            {
                var slot = next.Value;
                next.List!.Remove(next);
                if (slot.State is DeliverySlotState.Returning)
                    _waiting--;
                else
                    _pauseBegan = null;
                _newOneIsNext = slot.State is DeliverySlotState.Returning && _entering.First is not null;
                slot.Node = null;
                slot.State = DeliverySlotState.Running;
                _running++;
                slot.Granted!.TrySetResult();
                continue;
            }

            // Whoever waits in a place gives it away as soon as it may. Also to one that comes back, however
            // many wait: the two change places, and each would wait for the other for ever if they could not.
            if (_idle.First is { } idle && (_waiting < _waitingLimit || _returning.First is not null || LastPlaceMayGo()))
            {
                _idle.RemoveFirst();
                idle.Value.Node = null;
                idle.Value.State = DeliverySlotState.Away;
                _running--;
                _taken--;
                _waiting++;
                continue;
            }

            break;
        }

        if (_idle.Count < _places)
            StopPauseTimer();

        // Not as soon as one has come back: around the limit that would be a line for every wait. And with a
        // limit of zero, where every wait keeps its place, once is enough.
        if (_waitingLimit > 0 && _waiting + _idle.Count <= _waitingLimit / 2)
            _reportAt = FirstReport;

        if (_room is not null && (wakeLoop || _taken < _places))
        {
            _room.TrySetResult();
            _room = null;
        }
    }

    /// <summary>
    /// Whether waits past the limit have had every place for long enough, so that one of them lets the next delivery in. The time
    /// runs from when they first had every place since the last new delivery began, also while one of them is at work in between.
    /// Otherwise a flow that waits for short moments again and again could keep the queue from moving.
    /// </summary>
    private bool LastPlaceMayGo()
    {
        if (_waitingLimit == 0 || _idle.Count < _places)
            return false;

        var now = _clock.GetTimestamp();
        _pauseBegan ??= now;
        var left = PausePastTheLimit - _clock.GetElapsedTime(_pauseBegan.Value, now);
        if (left > TimeSpan.Zero && !_pausesNoMore)
        {
            try
            {
                // In whole milliseconds, rounded up: a timer that ends a moment early would only be set again.
                _pauseEnds ??= _clock.CreateTimer(
                    static slots => ((DeliverySlots)slots!).OnPauseOver(),
                    this,
                    TimeSpan.FromMilliseconds(Math.Ceiling(left.TotalMilliseconds)),
                    Timeout.InfiniteTimeSpan);
                return false;
            }
            catch
            {
                // A clock that sets no timer must not stop the queue.
            }
        }

        return true;
    }

    private void OnPauseOver()
    {
        lock (_gate)
        {
            StopPauseTimer();
            Settle(wakeLoop: false);
        }
    }

    private void StopPauseTimer()
    {
        _pauseEnds?.Dispose();
        _pauseEnds = null;
    }
}

internal enum DeliverySlotState
{
    /// <summary>Taken, and has not asked for a place yet.</summary>
    New,

    /// <summary>Taken, and waits for an earlier delivery with its key.</summary>
    Behind,

    /// <summary>Waits for its first place.</summary>
    Entering,

    /// <summary>Has a place and runs.</summary>
    Running,

    /// <summary>
    /// Only waits, but has kept its place: as many as may wait without one do so already, and another place is at work, or
    /// <see cref="DeliverySlots.PausePastTheLimit"/> is not over.
    /// </summary>
    Idle,

    /// <summary>Only waits, and has given its place away.</summary>
    Away,

    /// <summary>Wants to go on, and waits for a place.</summary>
    Returning,

    /// <summary>Goes on without a place, because it could not wait for one.</summary>
    Without,

    /// <summary>The delivery has ended.</summary>
    Ended
}

/// <summary>
/// One delivery's place among its subscriber's <see cref="DeliverySlots"/>. The flow engine finds it through
/// <see cref="Current"/>, calls <see cref="Leave"/> where a run begins to wait, and awaits
/// <see cref="ReturnAsync"/> before flow code goes on. Both do nothing on a delivery that has ended.
/// </summary>
internal sealed class DeliverySlot(DeliverySlots owner)
{
    private static readonly AsyncLocal<DeliverySlot?> _current = new();

    /// <summary>
    /// The delivery whose handler runs on this async flow. <c>null</c> where nobody counts places: outside a
    /// subscriber, and in a subscriber that acknowledges first and has workers of its own.
    /// </summary>
    public static DeliverySlot? Current => _current.Value;

    internal static void SetCurrent(DeliverySlot? slot) => _current.Value = slot;

    internal DeliverySlotState State { get; set; }
    internal LinkedListNode<DeliverySlot>? Node { get; set; }
    internal TaskCompletionSource? Granted { get; set; }

    /// <summary>Completes when this delivery need not wait any longer for the one taken before it with the same key.</summary>
    internal Task? Previous { get; set; }

    /// <summary>What orders this delivery among others, and what the next one with the same key waits for.</summary>
    internal string? Key { get; set; }

    internal TaskCompletionSource? Turn { get; set; }

    /// <summary>
    /// For the transport, before it runs user code: waits until it is the turn of the delivery on this async
    /// flow. The hold on the delivery has to be kept alive by then, and whether the host is stopping has to be
    /// asked afterwards, since the wait can be long. Completes at once where nobody counts places. Never throws.
    /// </summary>
    public static async Task TakeTurnAsync()
    {
        if (Current is not { } slot)
            return;

        if (slot.Previous is { } previous)
        {
            await previous.ConfigureAwait(false);
            slot.Previous = null; // the chain of a busy key is not to be kept
        }

        await slot.ReturnAsync(CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether this delivery's run only waits right now, or waits to go on. A run that has come this far is not what
    /// ends its process. So a transport whose attempts grow with every delivery does not count this one: with many
    /// runs waiting, a single job that kills its process over and over would otherwise use up the attempts of them all.
    /// What crashes after the wait still counts, because the next delivery finds the wait completed.
    /// </summary>
    public bool OnlyWaits => State is DeliverySlotState.Idle or DeliverySlotState.Away or DeliverySlotState.Returning;

    /// <summary>
    /// Whether a durable flow is executed under this delivery. The engine says so once it has the run's lease; a
    /// delivery that finds the run alive elsewhere, or over, never is. For a transport that has to tell the two apart.
    /// </summary>
    public bool ExecutesRun { get; set; }

    /// <summary>
    /// Whether a recovery callback runs under this delivery. For a transport whose broker hands out only so many deliveries at once:
    /// what a callback waits for can be behind them, and more of them bring it. A response that waits otherwise does so for its
    /// channel, which cannot say yet who is to get it.
    /// </summary>
    public bool RunsACallback => Volatile.Read(ref _callbacks) > 0;

    private int _callbacks;

    /// <summary>For <see cref="RecoveryCallbackScope"/>. A callback can be called from inside another one.</summary>
    internal void BeginCallback() => Interlocked.Increment(ref _callbacks);

    internal void EndCallback() => Interlocked.Decrement(ref _callbacks);

    /// <summary>
    /// Set by a transport whose broker counts every delivery and lets nobody set the count back: this is not the first
    /// delivery of its message. A run that only takes up a wait again would lose an attempt for every crash of a process
    /// it waits in. So where an earlier execution began the wait, the engine trades the message in: it publishes the
    /// wake-up anew and ends this delivery before it gives the place away, and the fresh message waits with a count of
    /// one. Not for a wait that begins now, nor for a run that gets no further
    /// (<see cref="DurableFlowExecutor.MayHaveFreshMessage"/>): both have to reach the limit.
    /// </summary>
    public bool IsRedelivery { get; set; }

    /// <summary>
    /// Set along with <see cref="IsRedelivery"/> by a transport on which the holder's hold on the message is gone once it
    /// has been delivered again: the process that still works on it can neither take it back nor keep it from coming once
    /// more. Every look at a flow that is alive uses up a delivery there, so the engine publishes its wake-up anew as well.
    /// </summary>
    public bool EarlierHoldIsGone { get; set; }

    /// <summary>
    /// Set by a transport whose broker drops a message at some age, held or not (a stream's <c>max_age</c>, a queue's time
    /// to live, a subscription's retention): when that is, or <c>null</c>. The wake-up of a waiting flow would be gone then
    /// without a trace, so the engine hands the wait over to a fresh message in time.
    /// </summary>
    public DateTime? MessageEndsUtc { get; set; }

    /// <summary>
    /// Set by a transport whose broker counts no deliveries, so that its own count begins anew with every process: how many
    /// attempts it gives a message, or <c>null</c> for no limit. A run whose code ends the process would be woken up again
    /// without end there, in one process after the other. So the engine goes by the count in the ledger and gives the
    /// wake-up up once as many executions in a row have led nowhere (<see cref="DurableFlowGivenUpException"/>).
    /// </summary>
    public int? AttemptLimit { get; set; }

    /// <summary>
    /// Set along with <see cref="AttemptLimit"/> when the transport gives the message up as soon as this attempt has failed. The
    /// count in the ledger begins anew then: whoever wakes the run up after that has all the attempts again.
    /// </summary>
    public bool IsLastAttempt { get; set; }

    /// <summary>
    /// Told when the run begins to wait, before the next delivery gets the place. For a transport that takes the
    /// delivery out of its attempts meanwhile and should not wait for its next renewal with that: whoever kills the
    /// process may be the next one to run. Runs on the thread of the run, so it only passes the news on. What it
    /// throws is lost.
    /// </summary>
    public Action? BeginsToWait { get; set; }

    /// <summary>
    /// Set by a transport that keeps deliveries with the same key in order itself, because its client starts them all at
    /// once: lets the next one of the key run (see <see cref="LetNextOfKeyRun"/>). May be called more than once.
    /// </summary>
    public Action? LetsNextOfKeyRun { get; set; }

    /// <summary>
    /// Awaited before a run that has only waited goes on, for a transport that takes the delivery out of its
    /// attempts meanwhile (see <see cref="OnlyWaits"/>): it has to count again before the run's code can end the
    /// process, or a run that does so every time would never reach its limit. Called with the place in hand, when
    /// <see cref="OnlyWaits"/> is false again. For a run that has given up waiting for its place only if it goes on all
    /// the same (<see cref="GoOnWithoutTurnAsync"/>). A renewal that is still on its way must not undo what it writes.
    /// Limits itself; what it throws is lost.
    /// </summary>
    public Func<Task>? BeforeGoingOn { get; set; }

    /// <summary>
    /// Whether nothing happens here until the clock moves, although the place is kept (see <see cref="PauseAsync"/>).
    /// The places do not ask for it. The testing kit does: it moves the clock, once nobody works any more.
    /// </summary>
    public bool Pauses => _pauses;

    private volatile bool _pauses;

    /// <summary>
    /// Awaits <paramref name="timer"/> without giving the place away: for a pause that must not last longer because
    /// of another job, like the short timer inside a trigger, or that is to hold up the queue, like the retry backoff
    /// of the in-memory transport.
    /// </summary>
    public async Task PauseAsync(Task timer)
    {
        _pauses = true;
        try
        {
            await timer.ConfigureAwait(false);
        }
        finally
        {
            _pauses = false;
        }
    }

    /// <summary>From here on this delivery only waits: the next one may run.</summary>
    public void Leave()
    {
        if (State is DeliverySlotState.Running or DeliverySlotState.Without && BeginsToWait is { } tell)
        {
            try
            {
                tell();
            }
            catch
            {
                // The transport's to report. The run waits all the same.
            }
        }

        owner.Leave(this);
    }

    /// <summary>
    /// The next delivery with the same key may be handled from now on, although this one has not ended: for a recovery callback that
    /// waits for the next response to its own id. Any other one stays behind, also while this one only waits. A second response to an
    /// id, or the same one delivered again, must not find the work for the first one unfinished and do it once more.
    /// </summary>
    public void LetNextOfKeyRun()
    {
        owner.EndOrder(this);
        LetsNextOfKeyRun?.Invoke();
    }

    /// <summary>
    /// Waits until this delivery may go on. Without a place once <paramref name="giveUp"/> trips; then it has none until
    /// it has waited again (<see cref="Leave"/>). Never throws.
    /// </summary>
    public Task ReturnAsync(CancellationToken giveUp)
    {
        var beforeGoingOn = OnlyWaits ? BeforeGoingOn : null;
        var turn = owner.EnterAsync(this, giveUp);
        return beforeGoingOn is null ? turn : GoOnAsync(turn, beforeGoingOn);
    }

    private async Task GoOnAsync(Task turn, Func<Task> beforeGoingOn)
    {
        await turn.ConfigureAwait(false);

        // Its turn has not come. As a rule the run ends here and starts nothing. One that goes on says so.
        if (State is not DeliverySlotState.Without)
            await TellAsync(beforeGoingOn).ConfigureAwait(false);
    }

    /// <summary>
    /// For a run that goes on although its turn has not come, because its code has to hear of a failure. That code can end
    /// the process like any other, so the delivery has to be an attempt again (<see cref="BeforeGoingOn"/>). Never throws.
    /// </summary>
    public Task GoOnWithoutTurnAsync() => BeforeGoingOn is { } beforeGoingOn ? TellAsync(beforeGoingOn) : Task.CompletedTask;

    private static async Task TellAsync(Func<Task> beforeGoingOn)
    {
        try
        {
            await beforeGoingOn().ConfigureAwait(false);
        }
        catch
        {
            // The transport's to report. The run goes on all the same.
        }
    }
}
