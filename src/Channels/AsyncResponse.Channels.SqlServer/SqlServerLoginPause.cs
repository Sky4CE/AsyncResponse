using AsyncResponse.Internal;
using Microsoft.Data.SqlClient;
using System.Runtime.ExceptionServices;

namespace AsyncResponse.Channels.SqlServer;

/// <summary>
/// Says when the channel logs in again after a login has failed: one attempt at a time, and after a
/// pause. A server that is away, starting or failing over is asked every second, and sooner at first, so
/// that a login lost to a moment's trouble costs no more than that. A login the server refuses for its
/// own sake (a password, a disabled account) is left alone for longer each time, up to half a minute: it
/// does not get better by itself, every attempt is an entry in the server's error log, and a lock-out
/// policy counts them against an account that healthy hosts may be using too.
/// <para>
/// Once a login has got through, a refusal of the pool is old news for a while (<see cref="OldNews"/>):
/// it goes on giving everybody the error of the one login that failed, whatever the server does by then.
/// So whoever comes logs in at once, and only a login that fails starts the next pause.
/// </para>
/// </summary>
internal sealed class SqlServerLoginPause
{
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(30);

    private readonly object _gate = new();
    private ExceptionDispatchInfo? _failure;
    private int _outages;
    private int _refusals;
    private long _failedAt;
    private TimeSpan _pause;
    private bool _trying;
    private long? _gotThroughAt;

    /// <summary>The clock the pauses run on (test seam).</summary>
    public TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>
    /// For how long, once a login has got through, a refusal says nothing new. Zero without a pool, where
    /// every refusal is the server's own.
    /// </summary>
    public TimeSpan OldNews { get; init; }

    /// <summary>
    /// How the last login failed, or <c>null</c> when the next one has nothing to wait for. Captured once:
    /// everybody who throws it starts from the same trace, which would grow with each of them otherwise.
    /// </summary>
    public ExceptionDispatchInfo? Failure
    {
        get
        {
            lock (_gate)
                return IsUnderWay() ? _failure : null;
        }
    }

    /// <summary>
    /// Runs <paramref name="login"/> when there is no pause, or when it is over and nobody else is trying,
    /// and returns <c>null</c> without running it otherwise. <paramref name="failure"/> is how the caller's
    /// own open has just failed; the first one of an incident starts the pause.
    /// </summary>
    public async Task<T?> TryAsync<T>(SqlException failure, Func<Task<T>> login, CancellationToken cancellationToken)
        where T : class
    {
        if (!TryBegin(failure, out var alone))
            return null;

        var succeeded = false;
        SqlException? failedAgain = null;
        try
        {
            var result = await login().ConfigureAwait(false);
            succeeded = true;
            return result;
        }
        catch (SqlException ex) when (!cancellationToken.IsCancellationRequested)
        {
            failedAgain = ex;
            throw;
        }
        finally
        {
            End(alone, succeeded, failedAgain);
        }
    }

    /// <param name="failure">How the caller's own open has failed.</param>
    /// <param name="alone">Whether this is the one attempt of a pause. Without a pause others may be at it as well.</param>
    private bool TryBegin(SqlException failure, out bool alone)
    {
        lock (_gate)
        {
            alone = false;
            if (_gotThroughAt is { } then && Clock.GetElapsedTime(then) < OldNews)
                return true;

            if (!IsUnderWay())
            {
                Failed(failure);
                return false;
            }

            if (_trying || Clock.GetElapsedTime(_failedAt) < _pause)
                return false;

            return alone = _trying = true;
        }
    }

    private void End(bool alone, bool succeeded, SqlException? failure)
    {
        lock (_gate)
        {
            // Another one has failed since this one began. It adds nothing to that pause, nor does it end it.
            if (!alone && IsUnderWay())
                return;

            if (succeeded)
            {
                _failure = null;
                _gotThroughAt = Clock.GetTimestamp();
            }
            else if (failure is not null)
                Failed(failure);
            else if (alone)
                _failedAt = Clock.GetTimestamp(); // Cancelled by its caller: it says nothing, so the pause starts again as it was.

            if (alone)
                _trying = false;
        }
    }

    private void Failed(SqlException failure)
    {
        if (!IsUnderWay())
            _outages = _refusals = 0;

        _failure = ExceptionDispatchInfo.Capture(failure);
        _gotThroughAt = null;
        _failedAt = Clock.GetTimestamp();
        // Counted apart: a server that comes up may refuse a login or two after minutes of being away.
        _pause = SqlServerTransientFaults.IsTransient(failure)
            ? AsyncResponseRetry.Backoff(++_outages, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(1))
            : AsyncResponseRetry.Backoff(++_refusals, TimeSpan.FromSeconds(1), LongestPause);
    }

    /// <summary>Whether the last failure still counts. One nobody has followed up for a minute belongs to an incident that is over.</summary>
    private bool IsUnderWay() => _failure is not null && (_trying || Clock.GetElapsedTime(_failedAt) < 2 * LongestPause);
}
