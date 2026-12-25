using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Grpc.Core.Interceptors;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Sits between the Pub/Sub client and the wire. It tells <paramref name="watch"/> and <paramref name="settlements"/>
/// how the calls go, which the client reports to nobody, and lets <paramref name="order"/> see a pull's messages first.
/// Two things it changes:
/// <para>
/// The client keeps pulling after the server has refused a pull with CANCELLED. It opens a new streaming pull whenever
/// the old one ends: after every server disconnect, and
/// at the latest at the call's 30-minute deadline. It takes a cancelled first request for its own stop:
/// it never pulls again, says nothing about it, and ends only once the last handler it started has
/// returned, which can take hours. A refusal that comes while nobody has cancelled the call is therefore
/// handed on as UNAVAILABLE, which the client retries on its own backoff. The handlers running meanwhile
/// keep their leases and their ACKs; replacing the client would cost them both.
/// </para>
/// <para>
/// Every try of an acknowledgement or of an extension has an end of its own. The client library only has one for all
/// tries together, so one that gets no answer would be the only one.
/// </para>
/// </summary>
internal sealed class SubscriberCallInterceptor(
    PullWatch? watch = null,
    SettlementWatch? settlements = null,
    ResponseOrder? order = null) : Interceptor
{
    /// <summary>How long one try of an acknowledgement may take. Nothing is late yet when it is given up.</summary>
    private static readonly TimeSpan AcknowledgeLimit = TimeSpan.FromSeconds(10);

    /// <summary>The same for an extension, which has 15 seconds in all before the deadline is over.</summary>
    private static readonly TimeSpan ExtensionLimit = TimeSpan.FromSeconds(5);

    /// <inheritdoc />
    public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(
        TRequest request,
        ClientInterceptorContext<TRequest, TResponse> context,
        AsyncUnaryCallContinuation<TRequest, TResponse> continuation)
    {
        var isAcknowledgement = request is AcknowledgeRequest;
        if (!isAcknowledgement && request is not ModifyAckDeadlineRequest)
            return continuation(request, context);

        // gRPC reads a deadline by the system's clock.
        var options = context.Options;
        var end = DateTime.UtcNow + (isAcknowledgement ? AcknowledgeLimit : ExtensionLimit);
        if (options.Deadline is not { } wholeCall || wholeCall > end)
            context = new ClientInterceptorContext<TRequest, TResponse>(context.Method, context.Host, options.WithDeadline(end));

        var call = continuation(request, context);
        if (settlements is null)
            return call;

        var calls = isAcknowledgement ? settlements.Acknowledgements : settlements.Extensions;
        return new AsyncUnaryCall<TResponse>(
            calls.WatchAsync(call.ResponseAsync, options.CancellationToken),
            call.ResponseHeadersAsync,
            call.GetStatus,
            call.GetTrailers,
            call.Dispose);
    }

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
            pull is null && order is null ? call.ResponseStream : new PullResponses<TResponse>(call.ResponseStream, callCancelled, pull, order),
            call.ResponseHeadersAsync,
            call.GetStatus,
            call.GetTrailers,
            () =>
            {
                // How the client gives up a pull that has gone silent. Its own stop cancels the call first.
                if (callCancelled.IsCancellationRequested)
                    pull?.Dropped();
                else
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

    /// <summary>The responses of one pull.</summary>
    private sealed class PullResponses<TResponse>(
        IAsyncStreamReader<TResponse> inner,
        CancellationToken callCancelled,
        PullWatch.Pull? pull,
        ResponseOrder? order) : IAsyncStreamReader<TResponse>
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
                if (callCancelled.IsCancellationRequested)
                    pull?.Dropped();
                else
                    pull?.Ended(ex);
                throw;
            }

            // An end without an error is an answer too.
            var response = more ? inner.Current as StreamingPullResponse : null;
            pull?.Answered(keepAlive: response is { ReceivedMessages.Count: 0 });
            if (response is not null)
                order?.Arrange(response);
            return more;
        }
    }
}
