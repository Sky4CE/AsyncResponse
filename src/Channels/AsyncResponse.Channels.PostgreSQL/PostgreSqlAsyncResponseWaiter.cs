namespace AsyncResponse.Channels.PostgreSQL;

/// <inheritdoc cref="IAsyncResponseWaiter{T}"/>
internal sealed class PostgreSqlAsyncResponseWaiter<T>(
    Task<T> _responseTask,
    Func<bool, ValueTask> _disposeAsync) : IAsyncResponseWaiter<T>, IRecoveryRetainingWaiter where T : IAsyncResponsePayload
{
    /// <inheritdoc />
    public Task<T> ResponseTask => _responseTask;

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync() => _disposeAsync(false);

    /// <inheritdoc />
    public ValueTask DisposeKeepingRecoveryAsync() => _disposeAsync(true);
}
