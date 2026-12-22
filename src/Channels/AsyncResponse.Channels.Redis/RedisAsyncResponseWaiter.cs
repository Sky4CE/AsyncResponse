namespace AsyncResponse.Channels.Redis;

/// <inheritdoc cref="IAsyncResponseWaiter{T}"/>
internal sealed class RedisAsyncResponseWaiter<T>(
    Task<T> _responseTask,
    Func<ValueTask> _cleanupAsync,
    Func<ValueTask> _cleanupKeepingRecoveryAsync) : IAsyncResponseWaiter<T>, IRecoveryRetainingWaiter where T : IAsyncResponsePayload
{
    /// <inheritdoc/>
    public Task<T> ResponseTask => _responseTask;

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync()
        => _cleanupAsync();

    /// <inheritdoc/>
    public ValueTask DisposeKeepingRecoveryAsync()
        => _cleanupKeepingRecoveryAsync();
}
