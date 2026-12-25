namespace AsyncResponse;

/// <summary>
/// The recovery callback that the current async flow is part of. A callback runs inside the publish of a response that
/// nobody waits for any more, and two things that it may do concern whoever made that publish:
/// <list type="bullet">
/// <item><description>
/// It waits for another response. The delivery that it runs in then gives its place to the next one, as that of a waiting
/// durable flow does (<see cref="DeliverySlots"/>): with a callback in every place, the subscriber would never come to
/// the answers that they wait for. Where there is no place to give away, the log says what the wait costs.
/// </description></item>
/// <item><description>
/// It publishes to the correlation id that it was called for. Its registration is still there, so that publish would call
/// it once more, inside itself and without end.
/// </description></item>
/// </list>
/// </summary>
internal sealed class RecoveryCallbackScope
{
    private static readonly AsyncLocal<RecoveryCallbackScope?> _current = new();

    private readonly LostSubscriberCallbackDispatcher _dispatcher;
    private readonly RecoveryCallbackScope? _calledFrom;
    private readonly string? _correlationId;

    // The job around the callback. One that the callback enqueues is no part of it, although the in-memory transport runs
    // that job under the callback's execution context.
    private readonly WorkerJobEnvelope? _job;

    // The place of the delivery; null where nobody counts places. Not a worker job's: a plain job that waits keeps its
    // place, also when it is a callback inside it that waits.
    private readonly DeliverySlot? _place;

    private readonly object _gate = new();
    private int _openWaits;
    private Task _turn = Task.CompletedTask;
    private volatile bool _hasReturned;

    private RecoveryCallbackScope(LostSubscriberCallbackDispatcher dispatcher, RecoveryCallbackScope? calledFrom, string? correlationId, ReflectionInvocationDto target)
    {
        _dispatcher = dispatcher;
        _calledFrom = calledFrom;
        _correlationId = correlationId;
        Target = target;
        _job = WorkerJobScope.Current;
        _place = _job is null ? DeliverySlot.Current : null;
        _place?.BeginCallback();
    }

    /// <summary>What is called.</summary>
    public ReflectionInvocationDto Target { get; }

    /// <summary>The innermost callback that is running around this flow, or <c>null</c>.</summary>
    public static RecoveryCallbackScope? Current
        => _current.Value is { _hasReturned: false } scope && ReferenceEquals(scope._job, WorkerJobScope.Current) ? scope : null;

    /// <summary>
    /// Marks the flow of the caller, which awaits the callback, as part of it. The caller awaits <see cref="EndAsync"/> when it has returned.
    /// </summary>
    /// <param name="dispatcher">Who calls it.</param>
    /// <param name="calledFrom">The callback that made the publish, if one did (<see cref="Current"/> where that was made).</param>
    /// <param name="correlationId">The id whose response it is called for.</param>
    /// <param name="target">What is called.</param>
    public static RecoveryCallbackScope Enter(LostSubscriberCallbackDispatcher dispatcher, RecoveryCallbackScope? calledFrom, string? correlationId, ReflectionInvocationDto target)
        => _current.Value = new RecoveryCallbackScope(dispatcher, calledFrom, correlationId, target);

    /// <summary>
    /// The callback around this flow that <paramref name="dispatcher"/> has called for <paramref name="correlationId"/>, however many
    /// others have been called in between; <c>null</c> when there is none.
    /// </summary>
    public static RecoveryCallbackScope? CalledFor(string correlationId, LostSubscriberCallbackDispatcher dispatcher)
        => Current?.Find(correlationId, dispatcher);

    private RecoveryCallbackScope? Find(string correlationId, LostSubscriberCallbackDispatcher dispatcher)
    {
        for (var scope = this; scope is not null; scope = scope._calledFrom)
        {
            if (!scope._hasReturned
                && ReferenceEquals(scope._dispatcher, dispatcher)
                && string.Equals(scope._correlationId, correlationId, StringComparison.Ordinal))
            {
                return scope;
            }
        }

        return null;
    }

    /// <summary>
    /// The callback begins to wait for the response to <paramref name="correlationId"/>. <see cref="EndWaitAsync"/> follows. It may wait for
    /// several at once, and counts as waiting for as long as one of them is open.
    /// </summary>
    public void BeginWait(string correlationId)
    {
        if (_place is not { } place)
        {
            _dispatcher.WarnThatACallbackWaits(this);
            return;
        }

        lock (_gate)
        {
            if (_hasReturned)
                return;

            // Responses to one id are handled in their order, and here the next one is what this one waits for.
            if (Find(correlationId, _dispatcher) is not null)
                place.LetNextOfKeyRun();
            if (_openWaits++ == 0)
                place.Leave();
        }
    }

    /// <summary>
    /// A wait has ended. Completes when the callback may go on: in a place of its own, or at once while another of its waits is
    /// open, because that one's answer may still be in the queue. Never throws.
    /// </summary>
    public Task EndWaitAsync()
    {
        if (_place is null)
            return Task.CompletedTask;

        lock (_gate)
        {
            if (_hasReturned || --_openWaits > 0)
                return Task.CompletedTask;

            return _turn = TakePlaceAsync(_turn);
        }
    }

    /// <summary>
    /// The callback has returned. A wait that it has left open is not its delivery's any more, whose next steps need the place again.
    /// Never throws.
    /// </summary>
    public Task EndAsync()
    {
        _place?.EndCallback();
        lock (_gate)
        {
            _hasReturned = true;
            return _openWaits > 0 ? TakePlaceAsync(_turn) : _turn;
        }
    }

    private async Task TakePlaceAsync(Task earlier)
    {
        await earlier.ConfigureAwait(false);
        await _place!.ReturnAsync(CancellationToken.None).ConfigureAwait(false);

        // Another wait has begun in the meantime, when there was no place to give away.
        lock (_gate)
        {
            if (_openWaits > 0 && !_hasReturned)
                _place.Leave();
        }
    }
}
