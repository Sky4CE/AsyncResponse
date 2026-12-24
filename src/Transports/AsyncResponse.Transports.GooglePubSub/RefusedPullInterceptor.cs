using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Grpc.Core.Interceptors;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Keeps the Pub/Sub client pulling after the server has refused a pull with CANCELLED, and tells
/// <paramref name="watch"/> how every pull goes, which the client reports to nobody.
/// <para>
/// The client opens a new streaming pull whenever the old one ends: after every server disconnect, and
/// at the latest at the call's 30-minute deadline. It takes a cancelled first request for its own stop:
/// it never pulls again, says nothing about it, and ends only once the last handler it started has
/// returned, which can take hours. A refusal that comes while nobody has cancelled the call is therefore
/// handed on as UNAVAILABLE, which the client retries on its own backoff. The handlers running meanwhile
/// keep their leases and their ACKs; replacing the client would cost them both.
/// </para>
/// </summary>
internal sealed class RefusedPullInterceptor(PullWatch? watch = null) : Interceptor
{
    /// <inheritdoc />
    public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context,
        AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation)
    {
        var pull = watch?.Open();
        var call = continuation(context);
        var callCancelled = context.Options.CancellationToken;
        return new AsyncDuplexStreamingCall<TRequest, TResponse>(
            new PullRequests<TRequest>(call.RequestStream, callCancelled, pull),
            pull is null ? call.ResponseStream : new PullResponses<TResponse>(call.ResponseStream, callCancelled, pull),
            call.ResponseHeadersAsync,
            call.GetStatus,
            call.GetTrailers,
            () =>
            {
                // How the client gives up a pull that has gone silent. Its own stop cancels the call first.
                if (!callCancelled.IsCancellationRequested)
                    pull?.Ended(error: null);
                call.Dispose();
            });
    }

    /// <summary>The requests of one pull; only how its first one ends decides whether the client goes on.</summary>
    private sealed class PullRequests<TRequest>(
        IClientStreamWriter<TRequest> inner,
        CancellationToken callCancelled,
        PullWatch.Pull? pull) : IClientStreamWriter<TRequest>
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
                : KeepAliveAsync(message, cancellationToken);

        public Task CompleteAsync() => inner.CompleteAsync();

        private async Task OpenAsync(TRequest message, CancellationToken cancellationToken)
        {
            try
            {
                await inner.WriteAsync(message, cancellationToken).ConfigureAwait(false);
                pull?.Sent();
            }
            catch (Exception ex) when (!callCancelled.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                pull?.Ended(ex);
                if (ex is OperationCanceledException or RpcException { StatusCode: StatusCode.Cancelled })
                    throw new RpcException(new Status(StatusCode.Unavailable, "The streaming pull was cancelled by the server as it was opened.", ex));

                throw;
            }
        }

        private async Task KeepAliveAsync(TRequest message, CancellationToken cancellationToken)
        {
            await inner.WriteAsync(message, cancellationToken).ConfigureAwait(false);
            pull?.Sent();
        }
    }

    /// <summary>The responses of one pull, passed on unchanged.</summary>
    private sealed class PullResponses<TResponse>(
        IAsyncStreamReader<TResponse> inner,
        CancellationToken callCancelled,
        PullWatch.Pull pull) : IAsyncStreamReader<TResponse>
    {
        public TResponse Current => inner.Current;

        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            bool more;
            try
            {
                more = await inner.MoveNext(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                if (!callCancelled.IsCancellationRequested)
                    pull.Ended(ex);
                throw;
            }

            // An end without an error is an answer too.
            pull.Answered(keepAlive: more && inner.Current is StreamingPullResponse { ReceivedMessages.Count: 0 });
            return more;
        }
    }
}
