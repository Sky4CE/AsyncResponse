using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Net;
using System.Diagnostics;
using System.Text.Json;

namespace AsyncResponse.Transports.NATS;

/// <summary>
/// Publishes <see cref="WorkerJobEnvelope"/> messages to a NATS JetStream subject.
/// </summary>
/// <remarks>
/// JetStream provides durable queueing and explicit acknowledgement. The correlation id travels as a
/// message header so the consuming side can correlate without parsing the body, and transient NATS
/// failures are retried with bounded exponential backoff before the exception is returned to the
/// caller. An attempt made while the connection is down waits for it, but not for longer than five
/// seconds more than for a reply; a publish that ends with a <see cref="TimeoutException"/> may have
/// been accepted.
/// </remarks>
public sealed class NatsWorkerTransport : IWorkerTransport
{
    /// <summary>
    /// What one attempt gets on top of the client's own request timeout, for the connection. NATS.Net
    /// starts that timeout once the request is sent, and before that waits for a lost connection to
    /// come back for as long as that takes. A short interruption still ends in time: the client tries
    /// to reconnect at once, then after about 2 and 6 seconds.
    /// </summary>
    private static readonly TimeSpan ConnectionWait = TimeSpan.FromSeconds(5);

    private readonly NatsAsyncResponseTransportOptions _options;
    private readonly INatsJetStreamTransport _jetStream;
    private readonly NatsTransportSubjectSchema _schema;
    private readonly TimeProvider? _timeProvider;
    private readonly FirstUseGate _streamGate = new();
    private volatile bool _streamEnsured;

    /// <summary>Runs the NatsWorkerTransport operation.</summary>
    public NatsWorkerTransport(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsConnection connection)
        : this(options, new NatsJetStreamTransportAdapter(connection.CreateJetStreamContext(), null, options.Value.StreamReplicas))
    {
    }

    internal NatsWorkerTransport(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsJetStreamTransport jetStream,
        TimeProvider? timeProvider = null)
    {
        _options = options.Value;
        NatsTransportOptionsValidator.ValidateCommon(_options);
        _jetStream = jetStream;
        _timeProvider = timeProvider;
        _schema = new NatsTransportSubjectSchema(_options);
    }

    /// <summary>Publishes the supplied message.</summary>
    public async Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);

        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.worker.publish",
            ActivityKind.Producer,
            job.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "nats");
        activity?.SetTag("messaging.system", "nats");
        activity?.SetTag("messaging.destination.name", _schema.WorkerSubject);
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

        try
        {
            if (_options.CreateStreams && !_streamEnsured)
                await EnsureWorkerStreamOnceAsync(cancellationToken).ConfigureAwait(false);

            // Stable id outside the retry loop so a retried publish is deduplicated by JetStream
            // (Nats-Msg-Id within the stream's duplicate window) rather than enqueuing the same
            // worker job twice when a PubAck is lost after the broker already persisted the message.
            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Nats-Msg-Id"] = Guid.NewGuid().ToString("N")
            };
            // ASCII only: NATS.Net writes header values in ASCII by default, so a non-ASCII id
            // would travel as '?' placeholders — a wrong id in every consumer-side log, span and
            // OnBackgroundFailure report. The body carries the id either way.
            if (!string.IsNullOrWhiteSpace(job.CorrelationId) && System.Text.Ascii.IsValid(job.CorrelationId))
                headers[_options.CorrelationIdHeader] = job.CorrelationId!;

            var payload = AsyncResponseJson.Serialize(job);
            var sequence = await AttemptAsync(
                token => _jetStream.PublishAsync(_schema.WorkerSubject, payload, headers, token),
                "Publishing the worker job to NATS",
                cancellationToken).ConfigureAwait(false);

            activity?.SetTag("messaging.message.id", sequence);
        }
        catch (Exception ex)
        {
            // No stream took the job, so it may have been deleted since it was checked. The next
            // publish checks again, and creates it.
            if (ex is NatsJSPublishNoResponseException)
                _streamEnsured = false;

            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    private Task EnsureWorkerStreamOnceAsync(CancellationToken cancellationToken)
        => _streamGate.RunAsync(
            () => _streamEnsured,
            async token =>
            {
                // Retried on the SAME terms as the publish: provisioning is a JetStream API request
                // like any other, and it runs when that request is likeliest to time out — the first
                // publish after startup, or after any hiccup, since the flag only latches on success.
                await AttemptAsync(
                    async attempt =>
                    {
                        await _jetStream.EnsureStreamAsync(
                            _schema.WorkerStream,
                            _schema.WorkerSubject,
                            _options.StreamMaxMessages,
                            attempt).ConfigureAwait(false);
                        return true;
                    },
                    "Checking the NATS worker stream",
                    token).ConfigureAwait(false);
                _streamEnsured = true;
            },
            cancellationToken);

    /// <summary>Makes one JetStream call with the publish retries, each attempt under a limit of its own.</summary>
    private Task<T> AttemptAsync<T>(Func<CancellationToken, Task<T>> call, string what, CancellationToken cancellationToken)
    {
        // The application may have switched the client's request timeout off; that is its choice.
        var timeout = _jetStream.RequestTimeout;
        var limit = timeout > TimeSpan.Zero && timeout < AsyncResponseChannelOptions.MaxTimerBackedTimeout - ConnectionWait
            ? timeout + ConnectionWait
            : Timeout.InfiniteTimeSpan;
        return NatsTransportRetry.ExecuteAsync(
            token => BoundedCall.RunAsync(call, limit, what, token, _timeProvider),
            _options.PublishMaxAttempts,
            _options.PublishRetryBaseDelay,
            _options.PublishRetryMaxDelay,
            cancellationToken,
            _timeProvider);
    }
}
