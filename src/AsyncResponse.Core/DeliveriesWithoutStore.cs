using Microsoft.Extensions.Logging;

namespace AsyncResponse;

/// <summary>
/// The deliveries of this process that wait for a flow store which is away (see <see cref="PatientFlowStateStore"/>), for what
/// the operator hears of them: one warning a minute that says how many they are, and one line when the store is back. There
/// may be thousands of them, and it is one outage.
/// </summary>
internal sealed class DeliveriesWithoutStore(ILogger logger, TimeProvider clock)
{
    private static readonly TimeSpan WarningInterval = TimeSpan.FromMinutes(1);

    private readonly object _gate = new();
    private int _waiting;
    private long? _warnedAt;
    private bool _hasWarned; // since the store answered last

    /// <summary>One more waits, until <see cref="Remove"/>.</summary>
    public void Add()
    {
        lock (_gate)
            _waiting++;
    }

    /// <summary>It waits no longer, whatever has ended that.</summary>
    public void Remove()
    {
        lock (_gate)
            _waiting--;
    }

    /// <summary>The store has failed one of them, not for the first time perhaps.</summary>
    /// <param name="runId">The run that it is to wake up.</param>
    /// <param name="outage">What the store has failed with.</param>
    /// <param name="limit">How long a delivery waits at most.</param>
    public void NoteOutage(string runId, Exception outage, TimeSpan limit)
    {
        int waiting;
        lock (_gate)
        {
            var now = clock.GetTimestamp();
            if (_warnedAt is { } warnedAt && clock.GetElapsedTime(warnedAt, now) < WarningInterval)
                return;

            (_warnedAt, _hasWarned) = (now, true);
            waiting = _waiting;
        }

        SafeLog.Try(
            (Logger: logger, Error: outage, Waiting: waiting, RunId: runId, Limit: limit),
            static s => s.Logger.LogWarning(
                s.Error,
                "The flow store is away. Deliveries that wait for it in hand: {Waiting}, among them that of durable flow {FlowId}. Each waits for {Limit} at most, and other jobs run meanwhile.",
                s.Waiting,
                DiagnosticText.EscapedExcerpt(s.RunId, DurableFlowOptions.MaxFlowIdLength),
                s.Limit));
    }

    /// <summary>The store has answered one of them.</summary>
    /// <param name="runId">The run that it wakes up.</param>
    /// <param name="away">How long it has waited.</param>
    public void NoteReturn(string runId, TimeSpan away)
    {
        int waiting;
        bool isNews;
        lock (_gate)
        {
            (isNews, _hasWarned) = (_hasWarned, false);
            waiting = _waiting;
        }

        SafeLog.Try(
            (Logger: logger, Level: isNews ? LogLevel.Information : LogLevel.Debug, Away: away, RunId: runId, Others: waiting - 1),
            static s => s.Logger.Log(
                s.Level,
                "The flow store is back after {Away}; durable flow {FlowId} goes on. Other deliveries that still wait for it: {Others}.",
                s.Away,
                DiagnosticText.EscapedExcerpt(s.RunId, DurableFlowOptions.MaxFlowIdLength),
                s.Others));
    }
}
