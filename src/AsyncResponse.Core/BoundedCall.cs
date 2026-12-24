using System.Globalization;

namespace AsyncResponse;

/// <summary>
/// Puts a time limit on one call to a broker, a database or a cloud service.
/// <para>
/// Most client libraries wait without one somewhere: for a connection that is being re-established,
/// for a confirm the broker holds back, for the reply on a connection a firewall dropped without a
/// reset. The caller's own token does not help, because nobody cancels it. A call that must end uses
/// this instead of awaiting the client directly.
/// </para>
/// </summary>
internal static class BoundedCall
{
    /// <summary>
    /// Runs <paramref name="call"/> and gives up on it after <paramref name="limit"/> with a
    /// <see cref="TimeoutException"/>.
    /// <para>
    /// The token handed to the call trips at the limit, and with <paramref name="cancellationToken"/>, but always on a
    /// pool thread. A client may work on a cancellation inside the callback: Npgsql opens a second connection there and
    /// waits for it, for up to twice its connection timeout while the server is away. The thread that trips the caller's
    /// token may be the one on which the host stops its services.
    /// The wait does not depend on the client honouring it: a call that goes on regardless is left
    /// behind, and what it ends with is observed and dropped. So the outcome of a call that lapsed is
    /// unknown — the message may have been published, the row written — and the call must own
    /// everything it uses, because it may still be using it after this method has returned.
    /// </para>
    /// </summary>
    /// <param name="call">The client call. Its own exceptions, a <see cref="TimeoutException"/> included, pass through unchanged.</param>
    /// <param name="limit">The longest wait. <see cref="Timeout.InfiniteTimeSpan"/> waits for the call alone.</param>
    /// <param name="what">What was called, to begin the sentence "… did not finish within 30s".</param>
    /// <param name="cancellationToken">The caller's token; tripping it ends the wait with an <see cref="OperationCanceledException"/>.</param>
    /// <param name="clock">The clock the limit runs on; the system's by default.</param>
    public static async Task<T> RunAsync<T>(
        Func<CancellationToken, Task<T>> call,
        TimeSpan limit,
        string what,
        CancellationToken cancellationToken,
        TimeProvider? clock = null)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var bound = new CancellationTokenSource();
        var relay = cancellationToken.UnsafeRegister(static source => _ = TripAsync((CancellationTokenSource)source!), bound);
        Task<T> pending;
        try
        {
            pending = call(bound.Token);
        }
        catch
        {
            relay.Dispose();
            bound.Dispose();
            throw;
        }

        var settled = false;
        try
        {
            var result = await pending.WaitAsync(limit, clock ?? TimeProvider.System, cancellationToken).ConfigureAwait(false);
            settled = true;
            return result;
        }
        catch (Exception ex) when (!pending.IsCompleted && ex is TimeoutException or OperationCanceledException)
        {
            // The wait gave up, not the call: one that has ended reports its own outcome below.
            if (ex is OperationCanceledException)
                throw;

            throw new TimeoutException(
                $"{what} did not finish within {Describe(limit)}. The call was abandoned; whether it took effect is unknown.", ex);
        }
        catch (Exception) when (pending.IsCompletedSuccessfully)
        {
            // It finished in the instant the wait gave up. Its result is the truth.
            settled = true;
            return await pending.ConfigureAwait(false);
        }
        finally
        {
            relay.Dispose();
            if (settled || pending.IsCompleted)
                bound.Dispose();
            else
                _ = LeaveBehindAsync(pending, bound);
        }
    }

    /// <inheritdoc cref="RunAsync{T}"/>
    public static async Task RunAsync(
        Func<CancellationToken, Task> call,
        TimeSpan limit,
        string what,
        CancellationToken cancellationToken,
        TimeProvider? clock = null)
        => await RunAsync(
            async token =>
            {
                await call(token).ConfigureAwait(false);
                return true;
            },
            limit,
            what,
            cancellationToken,
            clock).ConfigureAwait(false);

    /// <summary>Tells an abandoned call to stop and observes how it ends. Never awaited.</summary>
    private static async Task LeaveBehindAsync(Task pending, CancellationTokenSource bound)
    {
        await TripAsync(bound).ConfigureAwait(false);
        await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        bound.Dispose();
    }

    /// <summary>
    /// Trips <paramref name="source"/> on a pool thread, where the callbacks of a client library may block. What they
    /// throw is dropped: the call they belong to is given up either way.
    /// </summary>
    internal static async Task TripAsync(CancellationTokenSource source)
    {
        try
        {
            await source.CancelAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // See above. Or the call has just ended, and its source is disposed.
        }
    }

    private static string Describe(TimeSpan limit)
        => limit.TotalSeconds >= 1
            ? string.Create(CultureInfo.InvariantCulture, $"{limit.TotalSeconds:0.###}s")
            : string.Create(CultureInfo.InvariantCulture, $"{limit.TotalMilliseconds:0.###}ms");
}
