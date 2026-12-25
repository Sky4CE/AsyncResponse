using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AsyncResponse.Internal;

/// <summary>
/// The one shape every opportunistic housekeeping prune of the database channels and transports
/// shares (shared source, compiled into the PostgreSQL/SQL Server channel packages and the three
/// database transports): a monotonic throttle deciding WHEN a prune runs, and a budgeted, guarded
/// batch loop deciding HOW MUCH it deletes and that it never fails the operation it rides on.
/// Mirrors <c>DurableFlowStoreShared.PruneQuietlyAsync</c> (which keeps its own flow-state metrics).
/// </summary>
internal static class OpportunisticPrune
{
    /// <summary>
    /// Rows one prune statement deletes: well under SQL Server's ~5,000-lock escalation threshold
    /// (a table lock READPAST cannot skip would stall every claim sharing the table), and small
    /// enough that no single statement nears a command timeout.
    /// </summary>
    public const int BatchSize = 1000;

    /// <summary>
    /// Time one prune may go on deleting batches, the same as the durable-flow
    /// <c>DefaultPruneBudget</c>. A single batch per window (30 s for a channel, a minute for dead
    /// letters) would be a hard ceiling, and the table of a deployment that produces more than
    /// 1,000 rows in that time would grow without end. A single unbounded statement would hold a
    /// publish for the whole command timeout on a large backlog, be rolled back, and never shrink
    /// it.
    /// </summary>
    public static readonly TimeSpan DefaultBudget = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Throttles a prune to at most once per <paramref name="interval"/> (a non-positive interval
    /// prunes on every call). <paramref name="lastStamp"/> holds a <see cref="Stopwatch"/> timestamp,
    /// NOT wall-clock ticks: a backward step of the system clock (VM restore, NTP step) would keep
    /// <c>now - last</c> below the interval for the size of the step and suspend this process's
    /// housekeeping for as long. <c>0</c> means "never pruned", so the first call always runs:
    /// Stopwatch counts from boot, and on a freshly booted machine a real stamp can be smaller than
    /// one interval.
    /// </summary>
    public static bool ShouldRun(ref long lastStamp, TimeSpan interval)
    {
        if (interval <= TimeSpan.Zero)
            return true;

        var now = Stopwatch.GetTimestamp();
        var last = Interlocked.Read(ref lastStamp);
        if (last != 0 && Stopwatch.GetElapsedTime(last, now) < interval)
            return false;

        // Never store the "never pruned" sentinel itself.
        var stamp = now == 0 ? 1 : now;
        return Interlocked.CompareExchange(ref lastStamp, stamp, last) == last;
    }

    /// <summary>
    /// Runs <paramref name="pruneBatch"/> until a batch comes back short of <see cref="BatchSize"/>
    /// (the backlog is gone) or <paramref name="budget"/> (default <see cref="DefaultBudget"/>)
    /// lapses; the first batch always runs. Every failure, cancellation included, is logged and
    /// swallowed. The prune rides on a publish, a registration, or a probe, and thrown, its failure
    /// would be theirs: a transport publish would fail AFTER its row has committed, and the
    /// caller's retry would run the job twice. Reads filter on expiry, so a skipped prune costs
    /// nothing but disk until the next window. A lapsed budget with rows remaining is a warning:
    /// the backlog is outgrowing the prune, or lies behind somebody's lock.
    /// </summary>
    /// <param name="pruneBatch">
    /// Deletes one bounded batch and returns the rows it deleted. -2 - n says that it has deleted n and had to leave others
    /// behind a lock that covers more than them, a page's or the table's. It is worth another try then: SQL Server takes such
    /// locks itself, for a moment, where it clears deleted rows away. (-1 is what a driver answers that was given no count.)
    /// </param>
    /// <param name="logger">The store's logger, when it has one.</param>
    /// <param name="description">Log subject, e.g. "PostgreSQL transport dead-letter prune".</param>
    /// <param name="cancellationToken">The caller's token, handed to every batch.</param>
    /// <param name="budget">Time for batches after the first; <see cref="DefaultBudget"/> when omitted.</param>
    public static async Task DrainQuietlyAsync(
        Func<CancellationToken, Task<int>> pruneBatch,
        ILogger? logger,
        string description,
        CancellationToken cancellationToken,
        TimeSpan? budget = null)
    {
        var limit = budget ?? DefaultBudget;
        var started = Stopwatch.GetTimestamp();
        var deleted = 0L;
        var batches = 0;
        try
        {
            while (true)
            {
                var answer = await pruneBatch(cancellationToken).ConfigureAwait(false);
                var metALock = answer < -1;
                var batchDeleted = metALock ? -2 - answer : answer;
                batches++;
                deleted += Math.Max(batchDeleted, 0);
                if (batchDeleted < BatchSize && !metALock)
                    return;

                if (Stopwatch.GetElapsedTime(started) >= limit)
                {
                    // SafeLog on all three lines, because MEL passes on what a logging provider
                    // throws and this helper must never throw. It would get out through the catch
                    // below, whose own log would throw too, and fail a transport publish whose
                    // row has already committed: the caller's retry would run the job twice.
                    var advice = metALock
                        ? "another session holds a lock on their page or on the whole table. The next windows try again; if this goes on, look for a long transaction or a report on that table."
                        : "the rest drain in the next windows.";
                    SafeLog.Try((Logger: logger, Description: description, Deleted: deleted, Batches: batches, Limit: limit, Advice: advice), static state => state.Logger?.LogWarning(
                        "{Prune} deleted {Deleted} expired rows in {Batches} batches and stopped at its {Budget} budget with expired rows remaining; {Advice}",
                        state.Description,
                        state.Deleted,
                        state.Batches,
                        state.Limit,
                        state.Advice));
                    return;
                }
            }
        }
        catch (Exception ex) when (cancellationToken.IsCancellationRequested)
        {
            // The caller is going away; its own next statement observes the same token, which is
            // also what decides here: SqlClient reports a cancelled command as a SqlException.
            SafeLog.Try((Logger: logger, Error: ex, Description: description, Deleted: deleted, Batches: batches), static state => state.Logger?.LogDebug(
                state.Error, "{Prune} was cancelled after deleting {Deleted} expired rows in {Batches} batches.", state.Description, state.Deleted, state.Batches));
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger: logger, Error: ex, Description: description, Deleted: deleted, Batches: batches), static state => state.Logger?.LogWarning(
                state.Error,
                "{Prune} failed after deleting {Deleted} expired rows in {Batches} batches; the operation it rode on is unaffected and the next window retries.",
                state.Description,
                state.Deleted,
                state.Batches));
        }
    }
}
