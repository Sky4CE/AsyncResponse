using Microsoft.Extensions.Logging;

namespace AsyncResponse;

/// <summary>A recovery registration whose wait is over and whose delete has failed (<see cref="OwedDeletes"/>).</summary>
/// <param name="CorrelationId">The correlation id of the wait.</param>
/// <param name="RegistrationId">The registration. Every wait has one of its own, so a late delete can never meet another wait's.</param>
/// <param name="Since">When it was added, a timestamp of the list's clock.</param>
/// <param name="LastsFor">For how long from then on the store may still have it.</param>
/// <param name="MayNotExist">Whether its save failed as well, so that the store may never have had it.</param>
internal readonly record struct OwedDelete(string CorrelationId, Guid RegistrationId, long Since, TimeSpan LastsFor, bool MayNotExist = false);

/// <summary>
/// The recovery registrations that a channel still has to delete: their waits are over, and the delete failed.
/// <para>
/// That such a wait is over, only this process knows. A registration that is left behind stays armed until it expires,
/// seven days later by default: a late response runs the callback of a wait that has already failed, and the watchdog
/// reports it as stuck. So the channel repeats the delete until it gets through.
/// </para>
/// <para>
/// A delete fails because the store is away, so all of them wait together. After a round in which one has failed the
/// pause doubles, up to <see cref="LongestPause"/>. A channel that learns by other means that its store is back need not
/// wait for the end of it (<see cref="TakeAll"/>).
/// </para>
/// <para>
/// A durable flow tries again and again to wait while the store is away, and each try leaves a registration that may exist.
/// Hardly any does, and nobody waits for a response to it. So when the list is full, these make room first, and
/// nothing is said about them.
/// </para>
/// <para>
/// A round is: take them out, try them, and end it with <see cref="PutBack"/>. What is neither in the list nor with the
/// caller is nobody's any more, so a round has to be ended whatever happens in it.
/// </para>
/// </summary>
/// <param name="logger">The channel's logger.</param>
/// <param name="channel">The channel's name in the log, such as "Redis".</param>
/// <param name="clock">The clock of the pauses and of the expiry: the real one, because the store's registrations expire in real time.</param>
internal sealed class OwedDeletes(ILogger logger, string channel, TimeProvider clock)
{
    /// <summary>Most registrations that are kept, a few megabytes. A new one then takes the place of the oldest.</summary>
    internal const int Capacity = 10_000;

    internal static readonly TimeSpan FirstPause = TimeSpan.FromSeconds(1);

    /// <summary>Short enough that the registrations are gone soon after the store is back, before most of the responses it has held up arrive.</summary>
    internal static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(10);

    private readonly object _gate = new();
    private Queue<OwedDelete> _owed = new(); // Oldest first.
    private Queue<OwedDelete> _doubtful = new(); // The same, for those that may not exist.
    private TimeSpan _pause = FirstPause;
    private long? _pausedSince; // null: nothing is waiting.
    private bool _overflowReported;

    /// <summary>How many there are, without those that a round has taken out.</summary>
    public int Count
    {
        get { lock (_gate) return _owed.Count + _doubtful.Count; }
    }

    /// <summary>How many of them the store has had. That is the number to report: hardly any of the others exists.</summary>
    public int CountOfStored
    {
        get { lock (_gate) return _owed.Count; }
    }

    /// <summary>How long until the next round is due; <c>null</c> when there is nothing to delete.</summary>
    public TimeSpan? UntilDue
    {
        get { lock (_gate) return UntilDueUnderLock(); }
    }

    /// <summary>Adds a registration whose delete has just failed, for the first time.</summary>
    /// <param name="correlationId">The correlation id of the wait.</param>
    /// <param name="registrationId">The registration.</param>
    /// <param name="lastsFor">For how long from now on the store may still have it, at most. After that nobody has to delete it.</param>
    /// <param name="mayNotExist">Whether its save failed as well, so that the store may never have had it.</param>
    public void Add(string correlationId, Guid registrationId, TimeSpan lastsFor, bool mayNotExist = false)
    {
        bool report;
        lock (_gate)
        {
            var now = clock.GetTimestamp();
            (mayNotExist ? _doubtful : _owed).Enqueue(new OwedDelete(correlationId, registrationId, now, lastsFor, mayNotExist));
            _pausedSince ??= now;
            report = GivesUpTheOldestUnderLock();
        }

        if (report)
            ReportOverflow();
    }

    /// <summary>Begins a round when one is due: takes out all that have not expired. Empty when there is nothing to do.</summary>
    public IReadOnlyList<OwedDelete> TakeDue() => Take(evenIfNotDue: false);

    /// <summary>Begins a round at once: the store is back, or this is the last chance.</summary>
    public IReadOnlyList<OwedDelete> TakeAll() => Take(evenIfNotDue: true);

    /// <summary>
    /// Ends a round: puts back those that could not be deleted, or were not tried. With none of them the store works, and
    /// the next pause is a short one again.
    /// </summary>
    public void PutBack(IReadOnlyCollection<OwedDelete> failed)
    {
        bool report;
        lock (_gate)
        {
            if (failed.Count == 0)
            {
                _pause = FirstPause;
                _overflowReported = false;
                return;
            }

            _owed = new Queue<OwedDelete>([.. failed.Where(static owed => !owed.MayNotExist), .. _owed]);
            _doubtful = new Queue<OwedDelete>([.. failed.Where(static owed => owed.MayNotExist), .. _doubtful]);
            _pause = 2 * _pause < LongestPause ? 2 * _pause : LongestPause;
            _pausedSince = clock.GetTimestamp();
            report = GivesUpTheOldestUnderLock();
        }

        if (report)
            ReportOverflow();
    }

    private OwedDelete[] Take(bool evenIfNotDue)
    {
        lock (_gate)
        {
            if (UntilDueUnderLock() is not { } left || (left > TimeSpan.Zero && !evenIfNotDue))
                return [];

            OwedDelete[] taken = [.. _owed.Concat(_doubtful).Where(owed => !HasExpired(owed))];
            _owed.Clear();
            _doubtful.Clear();
            _pausedSince = null;
            return taken;
        }
    }

    private TimeSpan? UntilDueUnderLock()
    {
        if (_pausedSince is not { } since)
            return null;

        var left = _pause - clock.GetElapsedTime(since);
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

    /// <summary>Makes room, and says whether that is to be reported: once until a round has gone well.</summary>
    private bool GivesUpTheOldestUnderLock()
    {
        while (_doubtful.Count > 0 && _owed.Count + _doubtful.Count > Capacity)
            _doubtful.Dequeue();

        var lost = false;
        while (_owed.Count > Capacity)
            lost |= !HasExpired(_owed.Dequeue());

        if (!lost || _overflowReported)
            return false;

        _overflowReported = true;
        return true;
    }

    private bool HasExpired(in OwedDelete owed) => clock.GetElapsedTime(owed.Since) >= owed.LastsFor;

    private void ReportOverflow()
        => SafeLog.Try(
            (Logger: logger, Channel: channel),
            static state => state.Logger.LogWarning(
                "The {Channel} channel could not delete the recovery registrations of more than {Capacity} waits that are over. The oldest are given up: they stay in the store until they expire, and a late response can run their recovery callbacks. Make the channel's store reachable and writable again.",
                state.Channel, Capacity));
}
