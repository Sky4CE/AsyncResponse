// Linked into the NATS channel and the NATS transport, see NatsPublishPermissions.cs.
#if NATS_CHANNEL
namespace AsyncResponse.Channels.NATS;
#else
namespace AsyncResponse.Transports.NATS;
#endif

/// <summary>
/// Calls to NATS.Net, which cancels some by itself: with <c>NatsOpts.PublishTimeoutOnDisconnected</c> it gives up waiting
/// for a lost connection after its <c>CommandTimeout</c>, before it has sent anything. Nobody has asked for that, so it is
/// reported as the time-out it is: as transient as any other, and never taken by a caller for a cancellation of its own.
/// </summary>
internal static class NatsOwnCancellation
{
    /// <summary>Makes one call. Only <paramref name="cancellationToken"/> cancels it; the client's own cancellation is a <see cref="TimeoutException"/>.</summary>
    public static async Task<T> CallAsync<T>(Func<CancellationToken, Task<T>> call, CancellationToken cancellationToken)
    {
        try
        {
            return await call(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("The NATS client has given up the call by itself, as it does with NatsOpts.PublishTimeoutOnDisconnected while the connection is away.", ex);
        }
    }
}
