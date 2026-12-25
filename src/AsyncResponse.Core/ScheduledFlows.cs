using System.Globalization;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AsyncResponse;

/// <summary>Per-schedule options for <c>WithScheduledFlow</c>.</summary>
public sealed class ScheduledFlowOptions
{
    /// <summary>
    /// The time zone the cron expression is evaluated in. Default: UTC. Any other needs the same time-zone data on
    /// every replica: each computes the UTC instant of an occurrence from its own, and where two versions of a
    /// zone's rules disagree, the occurrence is started once for each.
    /// </summary>
    public TimeZoneInfo TimeZone { get; set; } = TimeZoneInfo.Utc;

    /// <summary>
    /// Whether this schedule runs. Default: <c>true</c>. Set <c>false</c> to keep the registration
    /// (and its flow-type routing) while pausing new occurrences — e.g. per environment.
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// How long the scheduler waits between attempts to re-drive an occurrence whose start job
    /// could not be published (a broker outage outlasting the start's own in-process retry
    /// ladder). The publish is the start's commit point, so such an occurrence has <em>no
    /// ledger</em> yet; a re-drive is the same idempotent start — it publishes the job, and the
    /// executor creates the run from it — and repeats at this interval until the job is published
    /// or the run is seen to exist and to have executed (another replica started it), for at most
    /// <see cref="DurableFlowOptions.StateExpiry"/> after the occurrence was due. Default: 30 seconds.
    /// </summary>
    public TimeSpan RedriveInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How far back the scheduler looks at startup for occurrences of this schedule whose ledger
    /// exists, is still <see cref="FlowRunStatus.Running"/>, and has never been executed
    /// (<see cref="FlowState.Attempts"/> is zero) — the shape of a start whose job was published and
    /// then lost in transit (an early-ACK worker subscriber, a broker that dropped it), which nothing
    /// else would find. (A start whose publish failed persisted nothing — the publish is the start's
    /// commit point — so the probe cannot see it; the in-process re-drive queue covers that case
    /// while its process lives.) Each such occurrence is re-driven (at most the 64 most recent in the
    /// window). A run that is merely queued behind a busy worker looks the same and is re-driven
    /// too, harmlessly: the execution lease keeps the two wake-ups from running the flow at the
    /// same time, and completed steps replay from their checkpoints — though a run that has parked
    /// by then replays once more and carries a second wake-up chain (extra executions, never a
    /// repeated step). The latest occurrence in the window that has no run at all is named in a warning: it fell due
    /// while no replica was up, and is skipped. Default: 1 hour; zero disables the probe, and the warning with it.
    /// </summary>
    public TimeSpan StartupRedriveWindow { get; set; } = TimeSpan.FromHours(1);
}

/// <summary>
/// One registered cron schedule: the parsed-on-registration expression, its options, and the
/// statically-typed start route captured at registration (AOT-safe — no type names, no reflection).
/// </summary>
internal sealed class ScheduledFlowRegistration
{
    public required string Name { get; init; }
    public required string CronExpression { get; init; }
    public required ScheduledFlowOptions Options { get; init; }
    /// <summary>The flow's input type, for the startup validation; <c>null</c> skips it.</summary>
    public Type? InputType { get; init; }

    /// <summary>Starts the run of one occurrence under the id it is given, which nobody else may (see <see cref="OccurrenceIds"/>).</summary>
    public required Func<IDurableFlows, string, DateTimeOffset, CancellationToken, Task> StartOccurrenceAsync
    {
        get => _startOccurrence;
        init => _startOccurrence = (flows, flowId, occurrence, cancellationToken)
            => OccurrenceIds.StartAsync(flowId, () => value(flows, flowId, occurrence, cancellationToken));
    }

    private readonly Func<IDurableFlows, string, DateTimeOffset, CancellationToken, Task> _startOccurrence = null!;
}

/// <summary>
/// The ids of scheduled occurrences, <c>sched:{name}:{occurrenceUtc}</c>. They can be foreseen, and an id that is in use
/// counts as an occurrence that has been started. So only the scheduler may start a run under one.
/// </summary>
internal static class OccurrenceIds
{
    /// <summary>What every one of them begins with, and no id that a caller of <c>IDurableFlows.StartAsync</c> chooses may.</summary>
    public const string Prefix = "sched:";

    // The occurrence that the scheduler is starting. Ambient, because the call goes through IDurableFlows, which an
    // application may have put a decorator around.
    private static readonly AsyncLocal<string?> BeingStarted = new();

    /// <summary>Runs <paramref name="start"/>, which starts the run of the occurrence <paramref name="flowId"/>.</summary>
    public static async Task StartAsync(string flowId, Func<Task> start)
    {
        // Set in an async method, so it is gone when this one returns.
        BeingStarted.Value = flowId;
        await start().ConfigureAwait(false);
    }

    /// <summary>
    /// Whether a run may be started under <paramref name="flowId"/>: any other id, or the one that the scheduler is starting.
    /// To be asked once per start, from an async method: what the start publishes does not carry the permission on.
    /// </summary>
    public static bool MayStart(string flowId)
    {
        if (!flowId.StartsWith(Prefix, StringComparison.Ordinal))
            return true;

        var isBeingStarted = string.Equals(BeingStarted.Value, flowId, StringComparison.Ordinal);
        BeingStarted.Value = null;
        return isBeingStarted;
    }
}

/// <summary>
/// Hosted scheduler for <c>WithScheduledFlow</c> registrations. One loop per schedule computes the
/// next occurrence in the schedule's time zone, sleeps on the engine clock, and starts the flow
/// with a <b>deterministic occurrence id</b> (<c>sched:{name}:{occurrenceUtc}</c>).
/// <para>
/// <b>At most one run per occurrence across replicas, with no coordinator:</b> every replica runs the
/// same loop and computes the same occurrence id, given the same time-zone rules (see
/// <see cref="ScheduledFlowOptions.TimeZone"/>); the flow store's atomic create accepts exactly
/// one, and the losers re-enqueue the same run. The execution lease keeps those duplicate wake-ups
/// from executing it concurrently — it does not deduplicate them: one that finds the run already
/// parked replays it (completed steps skip) and re-parks it, so a run that parks early can carry
/// one wake-up chain per replica (extra executions and ledger writes, never a repeated step).
/// Occurrences missed while every replica was down are <em>skipped</em> — on restart the
/// loop resumes from "now", by design (an at-most-once schedule), and a warning names the latest of them.
/// A late timer fire (seconds) still starts its own occurrence, and one that fell due while a slow
/// start ran is started next — only occurrences whose successor is already due are skipped. A system
/// clock set back under the loop is noticed at its next turn, within the hour, and the schedule
/// continues on the new time.
/// </para>
/// <para>
/// <b>A due occurrence whose start could not be published is never abandoned.</b> Skipping
/// applies only to occurrences the loop never reached. An occurrence whose start job could not be
/// published (<see cref="DurableFlowNotDispatchedException"/>: the broker outage outlasted the
/// start's retry ladder — nothing was persisted, the publish is the start's commit point) is kept
/// in an in-process re-drive queue and its idempotent start repeated every
/// <see cref="ScheduledFlowOptions.RedriveInterval"/> until the job is published. That queue dies with
/// the process: a warning at the stop names what is left in it. Each loop also probes
/// <see cref="ScheduledFlowOptions.StartupRedriveWindow"/> of recent occurrences at startup and
/// re-drives any whose ledger is Running with zero attempts — a run whose wake-up was lost in
/// transit (an early-ACK worker subscriber, a broker that dropped it) and that nothing else will
/// find.
/// </para>
/// <para>
/// <b>An occurrence is started only while a ledger of it could still exist.</b> The ledger is all that says
/// that another replica has run it, and it lives <see cref="DurableFlowOptions.StateExpiry"/> once the run has
/// finished. A replica that gets to an occurrence later than that (a host suspended for weeks, a broker outage
/// as long) finds none either way, and could run the whole occurrence again. So it counts as missed, with a
/// warning that names it.
/// </para>
/// </summary>
internal sealed class ScheduledFlowService(
    IDurableFlows _flows,
    IEnumerable<ScheduledFlowRegistration> _registrations,
    ILogger<ScheduledFlowService> _logger,
    TimeProvider? _timeProvider = null,
    DurableFlowOptions? _flowOptions = null,
    IEnumerable<AsyncResponseDurableFlowStoreMarker>? _flowStores = null) : BackgroundService
{
    /// <summary>
    /// Longest single sleep between checks. Chunking keeps every armed delay far under the BCL
    /// timer ceiling and re-reads the clock hourly, so a suspended laptop's clock jump is honored
    /// within an hour instead of after a season. Time-zone RULES are not re-read while waiting:
    /// occurrences convert through the <see cref="TimeZoneInfo"/> captured at parse, whose
    /// adjustment rules are immutable (and the BCL caches OS zone data for the process lifetime),
    /// so an OS tz-database update only takes effect after a process restart.
    /// </summary>
    private static readonly TimeSpan MaxSleepChunk = TimeSpan.FromHours(1);

    /// <summary>
    /// How far the wall clock may fall behind the time that really passed before the loop reads it as
    /// set back. Anything smaller only ends a sleep a moment early, and the loop sleeps the rest.
    /// </summary>
    private static readonly TimeSpan ClockSetBackTolerance = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Both clocks at the start of this service, where the schedules begin to count. The base class only
    /// queues <see cref="ExecuteAsync"/> to the thread pool: counted from the first look a loop takes
    /// there, an occurrence that falls due in between would be skipped as missed.
    /// </summary>
    private (DateTimeOffset Utc, long Timestamp)? _startedAt;

    /// <inheritdoc />
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        _startedAt = ReadClocks(_timeProvider ?? TimeProvider.System);
        return base.StartAsync(cancellationToken);
    }

    private static (DateTimeOffset Utc, long Timestamp) ReadClocks(TimeProvider timeProvider)
        => (timeProvider.GetUtcNow(), timeProvider.GetTimestamp());

    /// <summary>
    /// AsyncResponse.Testing only: how many schedules are running, each in a loop that holds a timer while it
    /// waits for the clock. Negative until the loops exist, which can take a while (<see cref="_startedAt"/>).
    /// </summary>
    internal int RunningLoops => _runningLoops;

    private volatile int _runningLoops = -1;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var registrations = _registrations.ToArray();
        if (registrations.Length == 0)
            return;

        // WithScheduledFlow rejects duplicate names at registration; this is the defensive backstop
        // for hand-registered ScheduledFlowRegistration instances. A BackgroundService fault would
        // surface only in logs, so log-and-drop the duplicates rather than half-starting.
        var duplicate = registrations.GroupBy(r => r.Name, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1);
        if (duplicate is not null)
        {
            SafeLog.Try(
                (Logger: _logger, Name: duplicate.Key),
                static s => s.Logger.LogError(
                    "Two scheduled flows share the name '{Schedule}'. Schedule names key the deterministic occurrence ids; not scheduling ANY occurrences until the duplicate registration is removed.",
                    s.Name));
            return;
        }

        var loops = registrations
            .Where(registration =>
            {
                if (registration.Options.Enabled)
                    return true;

                SafeLog.Try(
                    (Logger: _logger, registration.Name),
                    static s => s.Logger.LogInformation("Scheduled flow '{Schedule}' is disabled; not scheduling occurrences.", s.Name));
                return false;
            })
            .Select(registration => RunScheduleAsync(registration, stoppingToken))
            .ToArray();

        // Fail fast: Task.WhenAll would sit on one faulted loop until every other loop ended at
        // shutdown, degrading "fail the host" into a silently dead schedule while the app reports
        // healthy. Await completions one at a time so the first fault propagates immediately.
        var pending = new List<Task>(loops);
        while (pending.Count > 0)
        {
            _runningLoops = pending.Count;
            var finished = await Task.WhenAny(pending).ConfigureAwait(false);
            pending.Remove(finished);
            if (finished.IsFaulted)
            {
                // The first fault propagates and fails the host; the sibling loops keep running
                // until shutdown cancels them, no longer awaited by anyone. Observe their outcomes
                // so a second fault in the same outage window is logged with its exception instead
                // of dying as a finalizer-time unobserved-task event with no schedule context.
                foreach (var sibling in pending)
                {
                    _ = sibling.ContinueWith(
                        static (task, state) => SafeLog.Try(
                            (Logger: (ILogger)state!, Error: task.Exception?.GetBaseException()),
                            static s => s.Logger.LogError(s.Error, "A scheduled-flow loop faulted while the scheduler was already failing.")),
                        _logger,
                        CancellationToken.None,
                        TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default);
                }
            }

            await finished.ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Upper bound on the in-process re-drive queue per schedule. An outage long enough to queue
    /// this many undispatched occurrences (a per-minute schedule down for four hours) is an
    /// operator incident; beyond it the OLDEST entries are dropped with an error log naming the
    /// flow id, so that an operator can start the flow for them by hand.
    /// </summary>
    internal const int MaxUndispatchedOccurrences = 256;

    /// <summary>Most recent occurrences inside <see cref="ScheduledFlowOptions.StartupRedriveWindow"/> the startup probe loads.</summary>
    internal const int MaxStartupProbes = 64;

    private sealed class UndispatchedOccurrence
    {
        public required string FlowId { get; init; }
        public required DateTimeOffset Occurrence { get; init; }
        public required DateTimeOffset DueUtc { get; set; }

        /// <summary>
        /// <c>true</c> when the occurrence's start job has never been published: the start's
        /// publish is its commit point, so NO ledger exists for it (the shape a
        /// <see cref="DurableFlowNotDispatchedException"/> leaves behind). A re-drive that finds no
        /// ledger must then start the occurrence again, not conclude that its run has expired.
        /// <c>false</c> for an entry the startup probe queued from an EXISTING never-executed
        /// ledger, where an absent ledger on re-drive really does mean expired or deleted.
        /// </summary>
        public required bool AwaitingFirstPublish { get; init; }
    }

    private enum RedriveOutcome
    {
        /// <summary>The wake-up is published, or the run no longer needs one; drop the entry.</summary>
        Settled,

        /// <summary>Still undispatched; try again after <see cref="ScheduledFlowOptions.RedriveInterval"/>.</summary>
        Retry
    }

    private async Task RunScheduleAsync(ScheduledFlowRegistration registration, CancellationToken stoppingToken)
    {
        var timeProvider = _timeProvider ?? TimeProvider.System;
        CronSchedule schedule;
        try
        {
            schedule = CronSchedule.Parse(registration.CronExpression, registration.Options.TimeZone);
        }
        catch (FormatException ex)
        {
            // Registration already validated the expression; reaching this means the expression
            // text was mutated afterwards. Fail the host rather than silently never firing.
            throw new InvalidOperationException($"Scheduled flow '{registration.Name}' has an invalid cron expression.", ex);
        }

        // Both clocks as the loop last read them, at first those of the service's start. The monotonic
        // one cannot be set back, so it shows when the wall clock was.
        var (readUtc, readTimestamp) = _startedAt ?? ReadClocks(timeProvider);
        var next = schedule.GetNextOccurrence(readUtc);

        // Every log line of this service is guarded (SafeLog): a logging provider that throws —
        // Microsoft.Extensions.Logging rethrows a provider's failure — would escape the loop, fault
        // the BackgroundService and stop the host. At a failed publish's error line it would also
        // skip queueing the occurrence for re-drive, which would be lost for good (the publish is
        // the start's commit point: nothing was persisted for it). Outcomes are decided first, and
        // the log line is the optional part.
        SafeLog.Try(
            (Logger: _logger, Registration: registration, Next: next),
            static s => s.Logger.LogInformation(
                "Scheduled flow '{Schedule}' ({Cron}, {TimeZone}): first occurrence at {NextOccurrence}.",
                s.Registration.Name, s.Registration.CronExpression, s.Registration.Options.TimeZone.Id, s.Next));

        var undispatched = new List<UndispatchedOccurrence>();
        string? starting = null;
        try
        {
            await ProbeUndispatchedAtStartupAsync(registration, schedule, undispatched, timeProvider, stoppingToken).ConfigureAwait(false);

            while (!stoppingToken.IsCancellationRequested)
            {
                var now = timeProvider.GetUtcNow();
                var elapsed = timeProvider.GetElapsedTime(readTimestamp);
                var setBack = readUtc + elapsed - now;
                (readUtc, readTimestamp) = (now, timeProvider.GetTimestamp());
                if (setBack > ClockSetBackTolerance)
                {
                    // Set back (a host that booted an hour ahead, corrected by NTP): everything the
                    // loop waits for was computed on the old clock, and the schedule would stay
                    // silent until the new one has caught up. Continue from the last turn as the new
                    // clock tells it, so what fell due since then is started below. An occurrence
                    // that already ran keeps its id, and starting it again does not run it twice.
                    next = schedule.GetNextOccurrence(now - elapsed);
                    var latestRedrive = now + registration.Options.RedriveInterval;
                    foreach (var entry in undispatched)
                    {
                        if (entry.DueUtc > latestRedrive)
                            entry.DueUtc = latestRedrive;
                    }

                    SafeLog.Try(
                        (Logger: _logger, registration.Name, SetBack: setBack, Next: next),
                        static s => s.Logger.LogWarning(
                            "Scheduled flow '{Schedule}': the system clock was set back by {SetBack}; its next occurrence is now {NextOccurrence}.",
                            s.Name, s.SetBack, s.Next));
                }

                if (next is { } due && due <= now)
                {
                    // The loop woke late (a paused VM, a clock jump, a start that blocked on the
                    // store): several occurrences may be due at once. The skip policy keeps the
                    // LATEST of them — an occurrence whose successor is already due is the one
                    // skipped. Starting `due` itself would run an hours-stale occurrence, with
                    // input built for it, and then skip every newer one.
                    var latest = RecentOccurrences(schedule, now, now - due, 1);
                    var occurrence = latest.Count > 0 ? latest[^1] : due;
                    if (!CountsAsMissed(registration, occurrence, now))
                    {
                        starting = OccurrenceFlowId(registration.Name, occurrence);
                        if (!await StartOccurrenceAsync(registration, occurrence, stoppingToken).ConfigureAwait(false))
                            Enqueue(undispatched, registration, occurrence, timeProvider.GetUtcNow());
                        starting = null;
                    }

                    // Strictly after the fired occurrence, not after now: one that fell due while the
                    // start ran (a broker outage holds a start for minutes) is due at the next turn,
                    // which starts the latest of them and skips the rest. Counted from now it would
                    // be skipped itself, although no successor of it is due.
                    next = schedule.GetNextOccurrence(occurrence);
                    continue;
                }

                await RedriveDueAsync(registration, undispatched, next, timeProvider, stoppingToken).ConfigureAwait(false);

                if (next is null && undispatched.Count == 0)
                {
                    SafeLog.Try(
                        (Logger: _logger, Registration: registration),
                        static s => s.Logger.LogWarning(
                            "Scheduled flow '{Schedule}' ({Cron}) has no future occurrence (unsatisfiable expression); stopping its loop.",
                            s.Registration.Name, s.Registration.CronExpression));
                    return;
                }

                // Wake for whichever comes first: the next occurrence or the earliest re-drive.
                var wakeAt = next ?? DateTimeOffset.MaxValue;
                foreach (var entry in undispatched)
                {
                    if (entry.DueUtc < wakeAt)
                        wakeAt = entry.DueUtc;
                }

                now = timeProvider.GetUtcNow();
                if (wakeAt > now)
                {
                    var sleep = wakeAt - now;
                    await Task.Delay(sleep <= MaxSleepChunk ? sleep : MaxSleepChunk, timeProvider, stoppingToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Host shutdown.
        }
        finally
        {
            ReportLeftBehind(registration, undispatched, starting);
        }
    }

    /// <summary>How many flow ids a log line names at most.</summary>
    internal const int MaxNamedOccurrences = 20;

    /// <summary>
    /// Names the occurrences that the loop, which ends here, was going to start: those in the re-drive queue, and
    /// <paramref name="starting"/>, whose start the stop has cut short. The last word about them was that they would be
    /// started, and for most nothing is stored that another process could find.
    /// </summary>
    private void ReportLeftBehind(ScheduledFlowRegistration registration, List<UndispatchedOccurrence> undispatched, string? starting)
    {
        var count = undispatched.Count + (starting is null ? 0 : 1);
        if (count == 0)
            return;

        SafeLog.Try(
            (Logger: _logger, registration.Name, Undispatched: undispatched, Starting: starting, Count: count),
            static s =>
            {
                var flowIds = s.Undispatched.Select(static entry => entry.FlowId);
                if (s.Starting is not null)
                    flowIds = flowIds.Append(s.Starting);
                var named = string.Join(", ", flowIds.Take(MaxNamedOccurrences));
                if (s.Count > MaxNamedOccurrences)
                    named += $" and {s.Count - MaxNamedOccurrences} more";

                s.Logger.LogWarning(
                    "Scheduled flow '{Schedule}' stops before it could start {Count} occurrence(s) that were due: {FlowIds}. This process does not try again. " +
                    "Look each one up with IDurableFlows.GetStateAsync. Where there is no run, no other replica has started it: start the flow by hand, under an id of your own. A run that is there and was never executed needs ResumeAsync.",
                    s.Name, s.Count, named);
            });
    }

    /// <summary>
    /// Whether <paramref name="occurrence"/> is so old that the ledger of its run may have expired: nothing can
    /// tell any more whether another replica ran it, and starting it could run it a second time. Says so in
    /// the log, which is all that is left of the occurrence.
    /// </summary>
    private bool CountsAsMissed(ScheduledFlowRegistration registration, DateTimeOffset occurrence, DateTimeOffset now)
    {
        if (_flowOptions is not { } options || now - occurrence < options.StateExpiry)
            return false;

        SafeLog.Try(
            (Logger: _logger, registration.Name, FlowId: OccurrenceFlowId(registration.Name, occurrence), Late: now - occurrence, options.StateExpiry),
            static s => s.Logger.LogWarning(
                "Scheduled flow '{Schedule}' reached occurrence {FlowId} {Late} after it was due; it counts as missed. A run's ledger is kept for {StateExpiry} (DurableFlowOptions.StateExpiry), so whether another replica has run it cannot be told any more, and starting it now could run it twice. If it has not run, start the flow by hand, under an id of your own.",
                s.Name, s.FlowId, s.Late, s.StateExpiry));
        return true;
    }

    /// <summary>
    /// Starts one occurrence. Returns <c>false</c> only when its start job was not published
    /// (<see cref="DurableFlowNotDispatchedException"/>) — nothing was persisted, since the publish
    /// is the start's commit point — the one outcome the loop must keep re-driving.
    /// </summary>
    private async Task<bool> StartOccurrenceAsync(
        ScheduledFlowRegistration registration,
        DateTimeOffset occurrence,
        CancellationToken stoppingToken)
    {
        var flowId = OccurrenceFlowId(registration.Name, occurrence);
        try
        {
            await registration.StartOccurrenceAsync(_flows, flowId, occurrence, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (DurableFlowIdConflictException ex)
        {
            // The deterministic id already exists with a DIFFERENT input. As a rule another replica won
            // the create with a value this replica's input factory did not reproduce, and the
            // occurrence runs once. Only a look at the run tells it from one that somebody has put
            // under this id past IDurableFlows, so the line does not claim it.
            // ONLY the dedicated conflict type gets this benign reading: the delegate also runs
            // the user's input factory, and a plain InvalidOperationException from it (or from the
            // store) means nothing was started — that is the generic failure logged below.
            SafeLog.Try(
                (Logger: _logger, Error: ex, registration.Name, FlowId: flowId),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "Scheduled flow '{Schedule}' did not start occurrence {FlowId}: a run with different input has this id already. As a rule another replica has started the occurrence and the input factory is not deterministic across replicas; it runs once then, with that replica's input. If the run is not one of this schedule's, the occurrence has not run.",
                    s.Name, s.FlowId));
            return true;
        }
        catch (DurableFlowNotDispatchedException ex)
        {
            // The start's publish failed after retries, so the occurrence was NOT started (the
            // publish is the start's commit point; nothing was persisted). Unlike a plain failure
            // this one is worth re-driving on its own: the id is deterministic and the start
            // idempotent, so repeating it publishes the job once the broker is back — and if the
            // publish had landed ambiguously, the same id dedupes against the run it created.
            SafeLog.Try(
                (Logger: _logger, Error: ex, Registration: registration, FlowId: flowId),
                static s => s.Logger.LogError(
                    s.Error,
                    "Scheduled flow '{Schedule}' could not publish the start job for occurrence {FlowId}; the occurrence is not started and will be re-driven every {RedriveInterval} until it is published.",
                    s.Registration.Name, s.FlowId, s.Registration.Options.RedriveInterval));
            return false;
        }
        catch (Exception ex)
        {
            // A failed start (store or transport outage) is this occurrence's loss only; the loop
            // lives on for the next one. Another replica may still have started it.
            SafeLog.Try(
                (Logger: _logger, Error: JsonSafety.ForLog(ex), registration.Name, FlowId: flowId), // the input's getter may have thrown
                static s => s.Logger.LogError(s.Error, "Scheduled flow '{Schedule}' failed to start occurrence {FlowId}.", s.Name, s.FlowId));
            return true;
        }

        // Logged after the start, outside its try: a throw from this line would be caught there as
        // a failed start, and an occurrence that has started would be reported as lost.
        SafeLog.Try(
            (Logger: _logger, registration.Name, FlowId: flowId),
            static s => s.Logger.LogInformation("Scheduled flow '{Schedule}' started occurrence {FlowId}.", s.Name, s.FlowId));
        return true;
    }

    private void Enqueue(List<UndispatchedOccurrence> undispatched, ScheduledFlowRegistration registration, DateTimeOffset occurrence, DateTimeOffset now)
    {
        var flowId = OccurrenceFlowId(registration.Name, occurrence);
        foreach (var existing in undispatched)
        {
            if (string.Equals(existing.FlowId, flowId, StringComparison.Ordinal))
                return;
        }

        while (undispatched.Count >= MaxUndispatchedOccurrences)
        {
            var dropped = undispatched[0];
            undispatched.RemoveAt(0);
            SafeLog.Try(
                (Logger: _logger, registration.Name, dropped.FlowId),
                static s => s.Logger.LogError(
                    "Scheduled flow '{Schedule}' has {Count} undispatched occurrences queued for re-drive; dropping the oldest, {FlowId}. Nothing was persisted for it (the publish is the start's commit point) — start the flow by hand, under an id of your own, once the worker transport is back.",
                    s.Name, MaxUndispatchedOccurrences, s.FlowId));
        }

        undispatched.Add(new UndispatchedOccurrence
        {
            FlowId = flowId,
            Occurrence = occurrence,
            DueUtc = now + registration.Options.RedriveInterval,
            AwaitingFirstPublish = true
        });
    }

    /// <summary>
    /// Re-drives the due entries of the undispatched queue — yielding to the schedule itself: the
    /// pass stops as soon as <paramref name="nextOccurrence"/> is due, and the entries it did not
    /// reach keep their due time for the next pass. Each entry costs a state read and a whole start
    /// retry ladder, so during an outage a queue of a few dozen entries would hold the loop for
    /// minutes, and every occurrence that falls due meanwhile would be skipped by the loop's
    /// missed-occurrence rule — silently, and although the loop is alive the whole time.
    /// </summary>
    private async Task RedriveDueAsync(
        ScheduledFlowRegistration registration,
        List<UndispatchedOccurrence> undispatched,
        DateTimeOffset? nextOccurrence,
        TimeProvider timeProvider,
        CancellationToken stoppingToken)
    {
        for (var i = 0; i < undispatched.Count;)
        {
            if (nextOccurrence is { } next && next <= timeProvider.GetUtcNow())
                return;

            var entry = undispatched[i];
            if (entry.DueUtc > timeProvider.GetUtcNow())
            {
                i++;
                continue;
            }

            if (await RedriveAsync(registration, entry, stoppingToken).ConfigureAwait(false) == RedriveOutcome.Retry)
            {
                entry.DueUtc = timeProvider.GetUtcNow() + registration.Options.RedriveInterval;
                i++;
            }
            else
            {
                undispatched.RemoveAt(i);
            }
        }
    }

    private async Task<RedriveOutcome> RedriveAsync(
        ScheduledFlowRegistration registration,
        UndispatchedOccurrence entry,
        CancellationToken stoppingToken)
    {
        FlowState? state;
        try
        {
            state = await _flows.GetStateAsync(entry.FlowId, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, Registration: registration, entry.FlowId),
                static s => s.Logger.LogWarning(s.Error, "Scheduled flow '{Schedule}' could not load occurrence {FlowId} to re-drive it; retrying after {RedriveInterval}.", s.Registration.Name, s.FlowId, s.Registration.Options.RedriveInterval));
            return RedriveOutcome.Retry;
        }

        if (state is null)
        {
            if (!entry.AwaitingFirstPublish)
            {
                SafeLog.Try(
                    (Logger: _logger, registration.Name, entry.FlowId),
                    static s => s.Logger.LogWarning("Scheduled flow '{Schedule}' occurrence {FlowId} no longer has a ledger (expired or deleted); giving up its re-drive.", s.Name, s.FlowId));
                return RedriveOutcome.Settled;
            }

            // Publish-first start: the failed publish persisted NOTHING, so "no ledger" is the expected
            // shape of an occurrence still waiting for its first successful publish — not evidence that
            // its run expired. Settled here, every occurrence that falls due during a broker outage
            // would be lost for good: this entry is all there is of it, and the startup probe cannot
            // find a run that was never persisted either. Only while a ledger would still be there,
            // though: later, another replica's run may have come and gone.
            if (CountsAsMissed(registration, entry.Occurrence, (_timeProvider ?? TimeProvider.System).GetUtcNow()))
                return RedriveOutcome.Settled;

            SafeLog.Try(
                (Logger: _logger, registration.Name, entry.FlowId),
                static s => s.Logger.LogInformation("Scheduled flow '{Schedule}' occurrence {FlowId} has no ledger because its start job was never published; re-driving the start.", s.Name, s.FlowId));
        }
        else if (state.Status != FlowRunStatus.Running || state.Attempts > 0)
        {
            // Another replica re-drove it (or its own wake-up arrived after all) and the run
            // executed: nothing left to publish.
            SafeLog.Try(
                (Logger: _logger, registration.Name, entry.FlowId, state.Status, state.Attempts),
                static s => s.Logger.LogInformation("Scheduled flow '{Schedule}' occurrence {FlowId} has been picked up ({Status}, {Attempts} attempt(s)); no re-drive needed.", s.Name, s.FlowId, s.Status, s.Attempts));
            return RedriveOutcome.Settled;
        }

        try
        {
            await registration.StartOccurrenceAsync(_flows, entry.FlowId, entry.Occurrence, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (DurableFlowNotDispatchedException ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, Registration: registration, entry.FlowId),
                static s => s.Logger.LogWarning(s.Error, "Scheduled flow '{Schedule}' could not publish the worker job for occurrence {FlowId} on re-drive; retrying after {RedriveInterval}.", s.Registration.Name, s.FlowId, s.Registration.Options.RedriveInterval));
            return RedriveOutcome.Retry;
        }
        catch (DurableFlowIdConflictException ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, registration.Name, entry.FlowId),
                static s => s.Logger.LogWarning(s.Error, "Scheduled flow '{Schedule}' occurrence {FlowId} cannot be re-driven: the input factory produced a different input than the persisted run (it is not deterministic). Giving up its re-drive; the run is still Running and needs a manual re-drive.", s.Name, s.FlowId));
            return RedriveOutcome.Settled;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: JsonSafety.ForLog(ex), Registration: registration, entry.FlowId),
                static s => s.Logger.LogError(s.Error, "Scheduled flow '{Schedule}' failed to re-drive occurrence {FlowId}; retrying after {RedriveInterval}.", s.Registration.Name, s.FlowId, s.Registration.Options.RedriveInterval));
            return RedriveOutcome.Retry;
        }

        // After the start, outside its try (see StartOccurrenceAsync): caught there, a throw from
        // this line would report a re-drive that has published as failed, and publish it again
        // after RedriveInterval.
        SafeLog.Try(
            (Logger: _logger, registration.Name, entry.FlowId),
            static s => s.Logger.LogInformation("Scheduled flow '{Schedule}' re-drove occurrence {FlowId}: its worker job is published.", s.Name, s.FlowId));
        return RedriveOutcome.Settled;
    }

    /// <summary>
    /// Finds recent occurrences whose ledger is committed and Running with zero attempts — never
    /// executed — and queues them for an immediate re-drive: a start whose job was published and
    /// then lost in transit (an early-ACK worker subscriber, a broker that dropped it), which
    /// nothing else would ever look for, because the store has no enumeration. The in-process
    /// re-drive queue above does not survive a restart, and an occurrence whose publish was still
    /// failing when the process died left nothing persisted — this probe cannot find it either, so
    /// it is skipped like any other occurrence missed while no replica was up. The probe names the latest
    /// one of those (<see cref="ReportMissed"/>). Best-effort: a failed load ends the probe (the loop starts
    /// regardless).
    /// </summary>
    private async Task ProbeUndispatchedAtStartupAsync(
        ScheduledFlowRegistration registration,
        CronSchedule schedule,
        List<UndispatchedOccurrence> undispatched,
        TimeProvider timeProvider,
        CancellationToken stoppingToken)
    {
        var window = registration.Options.StartupRedriveWindow;
        if (window <= TimeSpan.Zero)
            return;

        var now = timeProvider.GetUtcNow();
        var candidates = RecentOccurrences(schedule, now, window, MaxStartupProbes);
        var startedAt = _startedAt?.Utc ?? now;
        // A flow store in memory cannot say what the process before this one has run.
        var knowsOfRunsBefore = _flowStores?.Any(static store => store.StoreType == typeof(InMemoryFlowStateStore)) is not true;
        string? latestMissed = null;
        var missed = 0;

        foreach (var occurrence in candidates)
        {
            var flowId = OccurrenceFlowId(registration.Name, occurrence);
            FlowState? state;
            try
            {
                state = await _flows.GetStateAsync(flowId, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                SafeLog.Try(
                    (Logger: _logger, Error: ex, registration.Name, FlowId: flowId),
                    static s => s.Logger.LogWarning(s.Error, "Scheduled flow '{Schedule}' could not probe occurrence {FlowId} for an undispatched run at startup; skipping the rest of the probe.", s.Name, s.FlowId));
                return;
            }

            // Not one that has fallen due since the start: the loop starts that itself. Nor one so old that its ledger
            // may have expired.
            if (state is null
                && knowsOfRunsBefore
                && occurrence <= startedAt
                && !(_flowOptions is { } options && now - occurrence >= options.StateExpiry))
            {
                latestMissed = flowId;
                missed++;
            }

            if (state is not { Status: FlowRunStatus.Running, Attempts: 0 })
                continue;

            undispatched.Add(new UndispatchedOccurrence { FlowId = flowId, Occurrence = occurrence, DueUtc = now, AwaitingFirstPublish = false });
            SafeLog.Try(
                (Logger: _logger, registration.Name, FlowId: flowId),
                static s => s.Logger.LogWarning(
                    "Scheduled flow '{Schedule}' found occurrence {FlowId} created but never executed (Running, 0 attempts) — its start job was published and then lost in transit (an early-ACK worker subscriber, a broker that dropped it). Re-driving it.",
                    s.Name, s.FlowId));
        }

        if (latestMissed is not null)
            ReportMissed(registration, latestMissed, missed);
    }

    /// <summary>
    /// Names the latest occurrence before this start that has no run. A schedule is at-most-once, and an occurrence that falls
    /// into a time without any replica is skipped by design. But nobody would hear of it otherwise.
    /// </summary>
    private void ReportMissed(ScheduledFlowRegistration registration, string latest, int count)
        => SafeLog.Try(
            (Logger: _logger, Registration: registration, Latest: latest, Count: count),
            static s => s.Logger.LogWarning(
                "Scheduled flow '{Schedule}': {Count} occurrence(s) in the {Window} before this start have no run, the latest is {FlowId}. Occurrences that fall due while no replica is up are skipped. " +
                "If the work of one is still wanted, start the flow by hand, under an id of your own. (Nothing is missing if the schedule is new, or another replica is about to start it.)",
                s.Registration.Name, s.Count, s.Registration.Options.StartupRedriveWindow, s.Latest));

    /// <summary>First look-back <see cref="RecentOccurrences"/> tries; doubled until it holds enough occurrences.</summary>
    private static readonly TimeSpan InitialProbeLookback = TimeSpan.FromHours(1);

    /// <summary>
    /// The <paramref name="max"/> most recent occurrences in <c>(now - window, now]</c>, oldest
    /// first. The schedule only enumerates FORWARD, and <paramref name="max"/> bounds the list, not
    /// the walk. <c>StartupRedriveWindow</c> has no ceiling: walked from its far end, a one-year
    /// window of a per-minute schedule would cost 525,600 cron evaluations at every startup, in a
    /// synchronous stretch ahead of the schedule's first occurrence. The look-back therefore starts
    /// small and doubles until it holds <paramref name="max"/> occurrences or covers the window, so
    /// the walk is proportional to what the probe keeps: a dense schedule stops after the first
    /// hour or two, and a sparse one reaches the full window in about twenty doublings of
    /// near-empty walks. The most recent occurrences of a shorter look-back are, by construction,
    /// the most recent occurrences of the whole window.
    /// </summary>
    internal static List<DateTimeOffset> RecentOccurrences(CronSchedule schedule, DateTimeOffset now, TimeSpan window, int max)
    {
        var sinceEpoch = now - DateTimeOffset.UnixEpoch;
        var fullLookback = window >= sinceEpoch ? sinceEpoch : window;
        var lookback = fullLookback < InitialProbeLookback ? fullLookback : InitialProbeLookback;

        while (true)
        {
            var candidates = new List<DateTimeOffset>();
            var cursor = now - lookback;
            while (schedule.GetNextOccurrence(cursor) is { } occurrence && occurrence <= now)
            {
                candidates.Add(occurrence);
                if (candidates.Count > max)
                    candidates.RemoveAt(0);
                cursor = occurrence;
            }

            if (candidates.Count >= max || lookback >= fullLookback)
                return candidates;

            lookback = lookback > fullLookback - lookback ? fullLookback : lookback + lookback;
        }
    }

    internal static string OccurrenceFlowId(string name, DateTimeOffset occurrence)
        // Invariant culture: interpolation formats with CurrentCulture, whose default calendar can
        // rewrite the digits (Buddhist 25730615, UmAlQura 14520214) — replicas with different
        // cultures would then mint different ids for the same occurrence and both would run.
        => string.Create(CultureInfo.InvariantCulture, $"{OccurrenceIds.Prefix}{name}:{occurrence.UtcDateTime:yyyyMMdd'T'HHmmss'Z'}");
}
