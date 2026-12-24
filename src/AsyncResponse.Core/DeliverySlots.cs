using System.Runtime.ExceptionServices;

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
/// wait at once.
/// </para>
/// <para>
/// With several places, deliveries that name the same key still run one after the other, in the order in
/// which they were taken. One that waits for an earlier one of its key takes no place meanwhile, or a key with
/// many deliveries and a slow one in front would hold up all others; at most four times as many as there are
/// places wait like that.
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
    private readonly Action<int>? _onWaitingLimit;

    // Who wants a place: those who come back from a wait first, but one of them at a time while somebody new
    // waits. Many flows that come back would otherwise hold up a job that no other replica can take any more.
    private readonly LinkedList<DeliverySlot> _returning = new();
    private readonly LinkedList<DeliverySlot> _entering = new();
    private bool _newOneIsNext;

    // Who waits in its place, because _waitingLimit others have given theirs away.
    private readonly LinkedList<DeliverySlot> _idle = new();

    private Dictionary<string, Task>? _lastOfKey;
    private TaskCompletionSource? _room;
    private TaskCompletionSource? _allEnded;
    private ExceptionDispatchInfo? _fault;
    private bool _limitReported;
    private int _running;
    private int _waiting;
    private int _behind;
    private int _taken;
    private int _open;

    /// <param name="places">How many deliveries may run at once.</param>
    /// <param name="waitingLimit">How many may wait without a place. Past it a delivery waits in its place.</param>
    /// <param name="onWaitingLimit">
    /// Told, with the limit, when a delivery has to keep its place, and again only after half of them have gone
    /// on (never again with a limit of zero). For the operator: from here on waits hold up the queue.
    /// </param>
    public DeliverySlots(int places, int waitingLimit, Action<int>? onWaitingLimit = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(places, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(waitingLimit);
        _places = places;
        _waitingLimit = waitingLimit;
        _onWaitingLimit = onWaitingLimit;
    }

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
        TaskCompletionSource? turn = null;
        lock (_gate)
        {
            _open++;
            if (key is not null)
            {
                _lastOfKey ??= new Dictionary<string, Task>(StringComparer.Ordinal);
                turn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                slot.Previous = _lastOfKey.GetValueOrDefault(key);
                _lastOfKey[key] = turn.Task;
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

        _ = DriveAsync(slot, handle, key, turn);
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

    /// <summary>
    /// Completes when every delivery that was started has ended, those that wait included. For the
    /// subscriber's stop, after its loop has ended. Never throws: each delivery has settled for itself.
    /// </summary>
    public Task WhenAllEndedAsync()
    {
        lock (_gate)
        {
            if (_open == 0)
                return Task.CompletedTask;

            return (_allEnded ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
        }
    }

    private async Task DriveAsync(DeliverySlot slot, Func<Task> handle, string? key, TaskCompletionSource? turn)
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
            if (key is not null && _lastOfKey is { } last && last.GetValueOrDefault(key) == turn!.Task)
                last.Remove(key);
            if (--_open == 0)
            {
                _allEnded?.TrySetResult();
                _allEnded = null;
            }

            // A fault is news for the loop also while every place is taken.
            Settle(wakeLoop: fault is not null);
        }

        turn?.TrySetResult();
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
    /// <paramref name="slot"/> only waits from here on: its place goes to the next one, unless as many as may
    /// wait do so already. Then it keeps the place until one of them goes on.
    /// </summary>
    internal void Leave(DeliverySlot slot)
    {
        var tell = false;
        lock (_gate)
        {
            if (slot.State is DeliverySlotState.Without)
            {
                // It went on without a place. Now it waits like any other, and asks for one again afterwards.
                slot.State = DeliverySlotState.Away;
                _waiting++;
                return;
            }

            if (slot.State is not DeliverySlotState.Running)
                return;

            slot.State = DeliverySlotState.Idle;
            slot.Node = _idle.AddLast(slot);
            Settle(wakeLoop: false);
            if (slot.State is DeliverySlotState.Idle && !_limitReported)
                tell = _limitReported = true;
        }

        // A flow's wait begins here: a logger that throws must not end it.
        if (tell && _onWaitingLimit is { } report)
            SafeLog.Try((report, limit: _waitingLimit), static s => s.report(s.limit));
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
                _newOneIsNext = slot.State is DeliverySlotState.Returning && _entering.First is not null;
                slot.Node = null;
                slot.State = DeliverySlotState.Running;
                _running++;
                slot.Granted!.TrySetResult();
                continue;
            }

            // Whoever waits in a place gives it away as soon as it may. Also to one that comes back, however
            // many wait: the two change places, and each would wait for the other for ever if they could not.
            if (_idle.First is { } idle && (_waiting < _waitingLimit || _returning.First is not null))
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

        // Not as soon as one has come back: around the limit that would be a line for every wait. And with a
        // limit of zero, where every wait keeps its place, once is enough.
        if (_waitingLimit > 0 && _waiting <= _waitingLimit / 2)
            _limitReported = false;

        if (_room is not null && (wakeLoop || _taken < _places))
        {
            _room.TrySetResult();
            _room = null;
        }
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

    /// <summary>Only waits, but has kept its place: as many as may wait without one do so already.</summary>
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

    /// <summary>Completes when the delivery taken before this one with the same key has ended.</summary>
    internal Task? Previous { get; set; }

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
    /// Told when the run begins to wait, before the next delivery gets the place. For a transport that takes the
    /// delivery out of its attempts meanwhile and should not wait for its next renewal with that: whoever kills the
    /// process may be the next one to run. Runs on the thread of the run, so it only passes the news on. What it
    /// throws is lost.
    /// </summary>
    public Action? BeginsToWait { get; set; }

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
