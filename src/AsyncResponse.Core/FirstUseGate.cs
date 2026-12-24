using System.Runtime.ExceptionServices;

namespace AsyncResponse;

/// <summary>
/// Lets one caller at a time do a store's first-use work (connect, create or verify the table), and
/// ends the callers that queued behind a failed attempt with that attempt's failure.
/// <para>
/// Behind a plain gate each of them would start the next attempt as soon as the one before it has
/// failed. While the server is unreachable, the k-th caller would then wait k connect timeouts, one
/// after another, and everything that arrives meanwhile would queue up behind it. An attempt that
/// fails while a caller waits for it answers that caller too; the next call starts a new attempt.
/// </para>
/// </summary>
internal sealed class FirstUseGate : IDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);

    // Both written under the gate. The count is read outside it, before the wait.
    private long _failedAttempts;
    private ExceptionDispatchInfo? _lastFailure;

    /// <summary>
    /// Runs <paramref name="attempt"/> unless <paramref name="isDone"/> already says the work is done.
    /// </summary>
    /// <param name="isDone">Whether the work has been done; asked before the gate and again under it.</param>
    /// <param name="attempt">The work. It may return without having done it (a table that does not exist yet); the next call then tries again.</param>
    /// <param name="cancellationToken">Ends this caller's wait, or its own attempt. An attempt that ends that way is not shared: the next caller in the queue makes its own.</param>
    public async Task RunAsync(Func<bool> isDone, Func<CancellationToken, Task> attempt, CancellationToken cancellationToken)
    {
        if (isDone())
            return;

        var failedBefore = Volatile.Read(ref _failedAttempts);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (isDone())
                return;

            if (_failedAttempts != failedBefore)
                _lastFailure!.Throw();

            try
            {
                await attempt(cancellationToken).ConfigureAwait(false);
            }
            // Judged by the token, not by the exception's type: SqlClient reports a cancelled
            // command as a SqlException, and one caller giving up says nothing about the server.
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                _lastFailure = ExceptionDispatchInfo.Capture(ex);
                Volatile.Write(ref _failedAttempts, _failedAttempts + 1);
                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc/>
    public void Dispose() => _gate.Dispose();
}
