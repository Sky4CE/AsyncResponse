using Microsoft.Extensions.Logging;

namespace AsyncResponse.DurableFlows.Internal;

/// <summary>
/// Sees to the index on the expiry of a table that the store did not create itself, where it may run DDL. The index
/// serves the prune alone, so a prune looks for it, and a missing one that cannot be built is a warning: no
/// operation of a run fails over it. A login with data rights only is the ordinary case.
/// <para>
/// A failed attempt is not repeated at once. While a build waits for its lock, and while it runs, every write to
/// the table waits behind it, on every host. Source-linked into the stores that build the index of an existing table.
/// </para>
/// </summary>
internal sealed class ExpiryIndexUpkeep(string providerName, string table, string index, ILogger? logger)
{
    /// <summary>
    /// The shortest time between two attempts. The actual one is up to twice as long, so that hosts that started
    /// together do not come back together.
    /// </summary>
    internal static readonly TimeSpan RetryAfter = TimeSpan.FromSeconds(30);

    /// <summary>How long the build may take, in seconds: it reads the whole table, and one that is cut off starts again.</summary>
    internal const int BuildTimeoutSeconds = 3600;

    private volatile bool _isThere;
    private int _attempting;
    private int _failures;
    private Pause? _pause;

    /// <summary>The clock of <see cref="RetryAfter"/> (test seam).</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>
    /// Runs <paramref name="ensure"/>, which looks for the index and builds it when it is missing, unless that has
    /// been done, another caller is at it, or the last attempt failed a moment ago.
    /// </summary>
    /// <param name="ensure">
    /// The attempt. It gets no token: a request that gives up would roll a long build back, and the next one would
    /// start it all over, with the table's writes waiting behind it each time.
    /// </param>
    /// <param name="cancellationToken">Ends the caller's wait for the attempt, not the attempt.</param>
    public Task EnsureAsync(Func<Task> ensure, CancellationToken cancellationToken)
    {
        if (_isThere || (Volatile.Read(ref _pause) is { } pause && Clock.GetElapsedTime(pause.Since) < pause.Length))
            return Task.CompletedTask;

        return Interlocked.Exchange(ref _attempting, 1) != 0
            ? Task.CompletedTask
            : AttemptAsync(ensure).WaitAsync(cancellationToken);
    }

    private async Task AttemptAsync(Func<Task> ensure)
    {
        try
        {
            await ensure().ConfigureAwait(false);
            _isThere = true;
        }
        catch (Exception ex)
        {
            Volatile.Write(ref _pause, new Pause(Clock.GetTimestamp(), RetryAfter + TimeSpan.FromTicks(Random.Shared.NextInt64(RetryAfter.Ticks))));
            var level = _failures++ == 0 ? LogLevel.Warning : LogLevel.Debug;
            SafeLog.Try((Logger: logger, Level: level, Error: ex, Provider: providerName, Table: table, Index: index), static state => state.Logger?.Log(
                state.Level,
                state.Error,
                "The {Provider} durable-flow store could not create the index {Index} on the expiry of {Table}. Flows run, but without it each prune reads the whole table to find " +
                "expired rows. A later prune tries again; where the store's login may not create an index, create it as described in docs/durable-flow-state-stores.md.",
                state.Provider,
                state.Index,
                state.Table));
        }
        finally
        {
            Volatile.Write(ref _attempting, 0);
        }
    }

    private sealed record Pause(long Since, TimeSpan Length);
}
