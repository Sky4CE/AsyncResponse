using Grpc.Core;
using Grpc.Core.Interceptors;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Keeps the Pub/Sub client pulling after the server has refused a pull with CANCELLED.
/// <para>
/// The client opens a new streaming pull whenever the old one ends: after every server disconnect, and
/// at the latest at the call's 30-minute deadline. It takes a cancelled first request for its own stop:
/// it never pulls again, says nothing about it, and ends only once the last handler it started has
/// returned, which can take hours. A refusal that comes while nobody has cancelled the call is therefore
/// handed on as UNAVAILABLE, which the client retries on its own backoff. The handlers running meanwhile
/// keep their leases and their ACKs; replacing the client would cost them both.
/// </para>
/// </summary>
internal sealed class RefusedPullInterceptor : Interceptor
{
    /// <inheritdoc />
    public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context,
        AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation)
    {
        var call = continuation(context);
        return new AsyncDuplexStreamingCall<TRequest, TResponse>(
            new PullRequests<TRequest>(call.RequestStream, context.Options.CancellationToken),
            call.ResponseStream,
            call.ResponseHeadersAsync,
            call.GetStatus,
            call.GetTrailers,
            call.Dispose);
    }

    /// <summary>The requests of one pull; only how its first one ends decides whether the client goes on.</summary>
    private sealed class PullRequests<TRequest>(IClientStreamWriter<TRequest> inner, CancellationToken callCancelled) : IClientStreamWriter<TRequest>
    {
        private int _opened;

        public WriteOptions? WriteOptions
        {
            get => inner.WriteOptions;
            set => inner.WriteOptions = value;
        }

        public Task WriteAsync(TRequest message) => WriteAsync(message, CancellationToken.None);

        public Task WriteAsync(TRequest message, CancellationToken cancellationToken)
            => Interlocked.Exchange(ref _opened, 1) == 0
                ? OpenAsync(message, cancellationToken)
                : inner.WriteAsync(message, cancellationToken);

        public Task CompleteAsync() => inner.CompleteAsync();

        private async Task OpenAsync(TRequest message, CancellationToken cancellationToken)
        {
            try
            {
                await inner.WriteAsync(message, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!callCancelled.IsCancellationRequested
                && !cancellationToken.IsCancellationRequested
                && ex is OperationCanceledException or RpcException { StatusCode: StatusCode.Cancelled })
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "The streaming pull was cancelled by the server as it was opened.", ex));
            }
        }
    }
}
