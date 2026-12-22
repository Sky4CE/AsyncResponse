namespace AsyncResponse.Channels.NATS;

/// <inheritdoc cref="IAsyncResponseWaiter{T}"/>
internal sealed class NatsAsyncResponseWaiter<T>(
    Task<T> _responseTask,
    Func<ValueTask> _cleanupAsync,
    Func<ValueTask> _cleanupKeepingRecoveryAsync) : IAsyncResponseWaiter<T>, IRecoveryRetainingWaiter where T : IAsyncResponsePayload
{
    /// <inheritdoc/>
    public Task<T> ResponseTask => _responseTask;

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync()
        => EndAsync(_cleanupAsync);

    /// <inheritdoc/>
    public ValueTask DisposeKeepingRecoveryAsync()
        => EndAsync(_cleanupKeepingRecoveryAsync);

    private async ValueTask EndAsync(Func<ValueTask> cleanupAsync)
    {
        await cleanupAsync().ConfigureAwait(false);

        // The cleanup settled the wait, but ResponseTask is a wrapper that completes a moment
        // behind it. A durable-flow step reads the outcome as soon as the dispose returns, and
        // would take a response the drain just delivered for none at all.
        await ((Task)_responseTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }
}
