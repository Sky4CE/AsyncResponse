using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using System.Buffers;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

namespace AsyncResponse.Transports.NATS;

/// <summary>A worker/response message pulled from a JetStream consumer, decoupled from NATS client types for testability.</summary>
/// <param name="Subject">The subject the message was published to.</param>
/// <param name="Payload">The raw JSON body; for a message with a <see cref="DecodeError"/>, what the client kept of it.</param>
/// <param name="Headers">The message headers (correlation id, etc.).</param>
/// <param name="NumDelivered">How many times JetStream has delivered this message (1 on first delivery).</param>
/// <param name="AckAsync">Acknowledges the message so it is not redelivered. Completes when the server has confirmed it.</param>
/// <param name="NakAsync">Negatively acknowledges the message, requesting redelivery after the given delay.</param>
/// <param name="TermAsync">Terminates the message so JetStream stops redelivering it (used after dead-lettering). Completes when the server has confirmed it.</param>
internal sealed record NatsJobDelivery(
    string Subject,
    string Payload,
    IReadOnlyDictionary<string, string> Headers,
    long NumDelivered,
    Func<ValueTask> AckAsync,
    Func<TimeSpan, ValueTask> NakAsync,
    Func<ValueTask> TermAsync)
{
    /// <summary>
    /// Signals "working on it" (JetStream in-progress) so the server resets this delivery's
    /// AckWait window without settling it or bumping its delivery count. An init property with a
    /// no-op default rather than a positional parameter so out-of-package constructions stay
    /// source-compatible. The token is the batch's renewal cancellation: a heartbeat still in
    /// flight when the batch settles (or the subscriber stops) must abort with it, not hold the
    /// batch — the SDK call it wraps takes the token for exactly that.
    /// </summary>
    public Func<CancellationToken, ValueTask> ProgressAsync { get; init; } = static _ => ValueTask.CompletedTask;

    /// <summary>
    /// Why the client could not decode this message; <c>null</c> when it could. <see cref="Payload"/> is
    /// then not what was sent, and must not reach the handler.
    /// </summary>
    public Exception? DecodeError { get; init; }

    /// <summary>
    /// The body as it was sent, where <see cref="Payload"/> does not say it exactly: it is not valid UTF-8, or belongs
    /// to a message with a <see cref="DecodeError"/>. Whoever publishes the message again publishes this.
    /// </summary>
    public byte[]? Body { get; init; }

    /// <summary>
    /// Reads the body of a message with a <see cref="DecodeError"/> back from the stream: the client drops
    /// the body of a message whose headers it cannot parse. <c>null</c> when it kept the body.
    /// </summary>
    public Func<CancellationToken, Task<byte[]>>? ReadStoredBodyAsync { get; init; }

    /// <summary>
    /// Which message of its stream this is: its sequence, and when the stream stored it, because a stream that was
    /// deleted and created again counts from one once more. <c>null</c> when the client could not tell.
    /// </summary>
    public (ulong Sequence, DateTimeOffset StoredAt)? StoredAs { get; init; }
}

/// <summary>
/// Thin abstraction over the NATS JetStream operations the transport needs, confining the NATS.Net
/// API surface to one place so the worker transport, dispatcher, and subscribers are unit-testable
/// against a fake/mock.
/// </summary>
internal interface INatsJetStreamTransport
{
    /// <summary>
    /// Creates the stream capturing <paramref name="subject"/> when it does not exist. An existing
    /// stream is verified, never rewritten.
    /// </summary>
    Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken);

    /// <summary>
    /// Ensures the dead-letter stream exists, with retention suited to a stream nothing consumes.
    /// </summary>
    Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken);

    /// <summary>
    /// Creates the durable explicit-ack pull consumer on <paramref name="stream"/> when it does not
    /// exist. An existing consumer is verified, never rewritten — including that it delivers
    /// <paramref name="subject"/>, the subject this transport publishes to. Returns the ack wait the
    /// live consumer actually runs with — <paramref name="ackWait"/> for one this call created, the
    /// consumer's own (its shortest BackOff step when that is shorter) for an existing one — which
    /// is what the in-progress heartbeat must beat.
    /// </summary>
    Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken);

    /// <summary>
    /// The same for a consumer that serves more than one subject: one this call creates also
    /// delivers those of <paramref name="furtherSubjects"/> that the stream captures. The default
    /// ignores them, so out-of-package fakes keep compiling.
    /// </summary>
    Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, IReadOnlyCollection<string> furtherSubjects, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken)
        => EnsureConsumerAsync(stream, subject, durable, ackWait, maxDeliveryAttempts, cancellationToken);

    /// <summary>
    /// How many unacknowledged messages an existing consumer may have, over all hosts, when
    /// <see cref="EnsureConsumerAsync(string, string, string, TimeSpan, int, CancellationToken)"/> last found it: not
    /// positive for no limit, <c>null</c> for a consumer that call has created. <c>null</c> by default, so that
    /// out-of-package fakes keep compiling.
    /// </summary>
    long? MaxAckPending(string stream, string durable) => null;

    /// <summary>
    /// How long the consumer lets one request wait at most (<c>max_expires</c>), when <c>EnsureConsumerAsync</c> last
    /// found it; <c>null</c> for no limit.
    /// </summary>
    TimeSpan? MaxPollTime(string stream, string durable) => null;

    /// <summary>
    /// At what age the stream removes a message, handled or not (<c>max_age</c>), as far as is known since
    /// <c>EnsureConsumerAsync</c>; <c>null</c> for never.
    /// </summary>
    TimeSpan? MaxAge(string stream) => null;

    /// <summary>
    /// To be called after a failure: whether the client has given the connection up for good, which is also reported,
    /// once. <c>false</c> by default, so that out-of-package fakes keep compiling.
    /// </summary>
    bool ReportGivenUpConnection() => false;

    /// <summary>
    /// Calls <paramref name="changed"/> with <c>false</c> while the connection is away (again at every attempt to get
    /// it back that fails) and with <c>true</c> when it is open, until the result is disposed. <c>null</c> when there is
    /// no connection to watch.
    /// </summary>
    IDisposable? WatchConnection(Action<bool> changed) => null;

    /// <summary>
    /// Has it logged when the connection is away and when it is back, until the result is disposed. <c>null</c> when there
    /// is no connection to speak of.
    /// </summary>
    NatsConnectionNews? ReportConnection(TimeProvider clock) => null;

    /// <summary>How long the client waits for the reply to one JetStream request, once the request is sent.</summary>
    TimeSpan RequestTimeout => TimeSpan.FromSeconds(5);

    /// <summary>
    /// Whether the server knows that <paramref name="stream"/> does not exist; <c>false</c> as well when it does not say. A
    /// publish cannot tell: nobody answers it then, just as while a stream elects its leader. Carries a default so
    /// out-of-package fakes keep compiling.
    /// </summary>
    Task<bool> IsStreamMissingAsync(string stream, CancellationToken cancellationToken) => Task.FromResult(false);

    /// <summary>Publishes <paramref name="payload"/> to <paramref name="subject"/> via JetStream and returns the assigned sequence.</summary>
    Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken);

    /// <summary>The same for a body that is not text. The default publishes it as text, so that out-of-package fakes keep compiling.</summary>
    Task<string> PublishAsync(string subject, byte[] body, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        => PublishAsync(subject, Encoding.UTF8.GetString(body), headers, cancellationToken);

    // The two fetch members carry throwing default implementations so out-of-package fakes that
    // never drive the subscriber read loop keep compiling; every implementation the subscribers
    // actually consume overrides them.

    /// <summary>
    /// Fetches up to <paramref name="maxMessages"/> already-available messages from the durable
    /// consumer and completes immediately (JetStream no-wait fetch) — the batch-drain half of the
    /// subscriber loop.
    /// </summary>
    IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, CancellationToken cancellationToken)
        => throw new NotSupportedException($"{GetType()} does not implement {nameof(FetchNoWaitAsync)}.");

    /// <summary>
    /// Fetches up to <paramref name="maxMessages"/> messages, waiting up to
    /// <paramref name="expires"/> for them to arrive — the idle long-poll half of the subscriber
    /// loop. Completes without error when the wait expires with fewer messages.
    /// </summary>
    IAsyncEnumerable<NatsJobDelivery> FetchAsync(string stream, string durable, int maxMessages, TimeSpan expires, CancellationToken cancellationToken)
        => throw new NotSupportedException($"{GetType()} does not implement {nameof(FetchAsync)}.");

    // A fetch that nobody answers (its consumer has no leader, say, or is gone) ends like one that has found nothing.
    // These two say so, before the fetch ends. They cost the client a little more, and by default they say nothing.

    /// <inheritdoc cref="FetchNoWaitAsync(string, string, int, CancellationToken)"/>
    IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, Action? onUnanswered, CancellationToken cancellationToken)
        => FetchNoWaitAsync(stream, durable, maxMessages, cancellationToken);

    /// <inheritdoc cref="FetchAsync(string, string, int, TimeSpan, CancellationToken)"/>
    IAsyncEnumerable<NatsJobDelivery> FetchAsync(string stream, string durable, int maxMessages, TimeSpan expires, Action? onUnanswered, CancellationToken cancellationToken)
        => FetchAsync(stream, durable, maxMessages, expires, cancellationToken);
}

/// <summary>
/// The text this package puts on the wire: plain UTF-8. Every call names the serializer, because the
/// client otherwise takes it from the registry of the connection, and the connection is the
/// application's: with a JSON registry a job travels as a quoted JSON string, and the plain JSON of a
/// remote system does not decode at all.
/// </summary>
internal static class NatsTransportText
{
    public static readonly NatsUtf8PrimitivesSerializer<string> Utf8 = NatsUtf8PrimitivesSerializer<string>.Default;

    /// <summary>
    /// Reads a body, and refuses one that is not valid UTF-8. The client then hands its bytes over with the refusal; as
    /// text each wrong byte would be a replacement character, and a copy of the message another message.
    /// </summary>
    public static readonly INatsDeserialize<string> Received = new StrictUtf8();

    private sealed class StrictUtf8 : INatsDeserialize<string>
    {
        private static readonly UTF8Encoding Strict = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

        public string Deserialize(in ReadOnlySequence<byte> buffer) => Strict.GetString(buffer);
    }

    /// <summary>
    /// The object or array inside <paramref name="text"/> when it is one JSON string: a host of an
    /// older version writes that on a connection with a JSON registry, and such messages may still be
    /// on the stream. Any other text is returned as it is.
    /// </summary>
    public static string Unquote(string text)
    {
        if (text is not ['"', ..])
            return text;

        try
        {
            using var document = JsonDocument.Parse(text);
            return document.RootElement.GetString() is ['{' or '[', ..] content ? content : text;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException) // the latter: half of a surrogate pair
        {
            return text; // malformed, and reported as such by whoever reads it
        }
    }
}

/// <summary>Production <see cref="INatsJetStreamTransport"/> over a NATS <see cref="INatsJSContext"/>.</summary>
internal sealed class NatsJetStreamTransportAdapter(INatsJSContext _jetStream, ILogger? _logger = null, int _streamReplicas = 1, NatsPublishPermissions? _permissions = null) : INatsJetStreamTransport, IDisposable
{
    private readonly NatsGivenUpConnection? _givenUp = _jetStream.Connection is { } connection ? new NatsGivenUpConnection(connection, _logger) : null;

    /// <inheritdoc />
    public bool ReportGivenUpConnection()
    {
        _givenUp?.ReportAndPass();
        return _jetStream.Connection is { ConnectionState: NatsConnectionState.Failed };
    }

    /// <inheritdoc />
    public IDisposable? WatchConnection(Action<bool> changed)
        => _jetStream.Connection is { } connection ? new ConnectionWatch(connection, changed) : null;

    /// <inheritdoc />
    public NatsConnectionNews? ReportConnection(TimeProvider clock)
        => _jetStream.Connection is { } connection ? new NatsConnectionNews(connection, _logger, clock) : null;

    private sealed class ConnectionWatch : IDisposable
    {
        private readonly INatsConnection _connection;
        private readonly Action<bool> _changed;

        public ConnectionWatch(INatsConnection connection, Action<bool> changed)
        {
            (_connection, _changed) = (connection, changed);
            _connection.ConnectionDisconnected += OnAwayAsync;
            _connection.ReconnectFailed += OnAwayAsync;
            _connection.ConnectionOpened += OnOpenedAsync;
        }

        private ValueTask OnAwayAsync(object? sender, NatsEventArgs args)
        {
            _changed(false);
            return ValueTask.CompletedTask;
        }

        private ValueTask OnOpenedAsync(object? sender, NatsEventArgs args)
        {
            _changed(true);
            return ValueTask.CompletedTask;
        }

        public void Dispose()
        {
            _connection.ConnectionDisconnected -= OnAwayAsync;
            _connection.ReconnectFailed -= OnAwayAsync;
            _connection.ConnectionOpened -= OnOpenedAsync;
        }
    }

    /// <summary>Lets go of the application's connection.</summary>
    public void Dispose() => _permissions?.Dispose();

    // JetStream ApiError.ErrCode for "stream name already in use with a different configuration".
    private const int StreamNameInUseErrCode = 10058;

    /// <summary>Ensures the required resource exists.</summary>
    public Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken)
    {
        var config = new StreamConfig(stream, [subject])
        {
            MaxMsgs = maxMessages ?? -1,
            // Work-queue retention removes each message once it is acked, so the stream only ever
            // holds the unprocessed backlog. Limits retention would keep acked messages forever:
            // once they fill the stream up to MaxMsgs, it refuses new jobs, or evicts the oldest
            // *unprocessed* ones, by its discard policy.
            Retention = StreamConfigRetention.Workqueue,
            // If the unprocessed backlog itself reaches MaxMsgs, refuse new publishes (a failed
            // PubAck the publisher's retry/exception path surfaces) instead of silently evicting
            // the oldest pending jobs.
            Discard = StreamConfigDiscard.New,
            NumReplicas = _streamReplicas
        };
        return EnsureStreamAsync(stream, subject, config, retentionIsRequired: true, cancellationToken);
    }

    /// <summary>Ensures the dead-letter stream exists.</summary>
    public Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken)
    {
        // NOT the work-queue config above: nothing ever consumes (so nothing ever acks) the
        // dead-letter subject, which means work-queue retention removes nothing and Discard=New
        // then rejects every burial once MaxMsgs fills — each over-cap poison message NAK-looping
        // forever because its burial can never be accepted. Limits retention with Discard=Old
        // makes the DLQ a bounded evict-oldest archive, the same shape as Redis's MAXLEN-trimmed
        // dead-letter stream.
        var config = new StreamConfig(stream, [subject])
        {
            MaxMsgs = maxMessages ?? -1,
            Retention = StreamConfigRetention.Limits,
            Discard = StreamConfigDiscard.Old,
            NumReplicas = _streamReplicas
        };

        // Retention is NOT required here. A DLQ that already exists with work-queue retention
        // cannot be changed in place — JetStream makes retention immutable — and it still
        // accepts burials until it fills; failing the whole subscriber over it would be worse.
        // Keep running and tell the operator how to migrate.
        return EnsureStreamAsync(stream, subject, config, retentionIsRequired: false, cancellationToken);
    }

    /// <summary>
    /// Creates the stream when it is missing and otherwise leaves it exactly as it is. Never a
    /// create-or-UPDATE: a JetStream update replaces the whole configuration, so with the minimal
    /// config above every subscriber start (and every first publish) would reset whatever an
    /// operator has tuned on the live stream — replicas back to 1, max age / max bytes / max
    /// message size back to unlimited, the duplicate window back to its default. An existing
    /// stream is only checked for what this transport cannot work without; the rest of any drift
    /// is reported, never overwritten.
    /// </summary>
    private async Task EnsureStreamAsync(string stream, string subject, StreamConfig desired, bool retentionIsRequired, CancellationToken cancellationToken)
    {
        var existing = await TryGetStreamConfigAsync(stream, cancellationToken).ConfigureAwait(false);
        if (existing is null)
        {
            try
            {
                // Creating with a configuration identical to the live one is a JetStream no-op, so
                // replicas of one deployment racing here all succeed.
                await _jetStream.CreateStreamAsync(desired, cancellationToken).ConfigureAwait(false);
                _streams[stream] = desired;
                return;
            }
            catch (NatsJSApiException ex) when (ex.Error.ErrCode == StreamNameInUseErrCode)
            {
                // A peer configured differently (mid-rollout) won the creation race: from here on
                // it is an existing stream like any other.
                existing = await TryGetStreamConfigAsync(stream, cancellationToken).ConfigureAwait(false);
                if (existing is null)
                    throw;
            }
        }

        VerifyExistingStream(stream, subject, existing, desired, retentionIsRequired);
        _streams[stream] = existing;
    }

    // The configuration of each stream as it was last seen; null for one that could not be read.
    private readonly ConcurrentDictionary<string, StreamConfig?> _streams = new(StringComparer.Ordinal);

    /// <inheritdoc />
    public TimeSpan? MaxAge(string stream) => _streams.TryGetValue(stream, out var config) && config is { MaxAge: { Ticks: > 0 } age } ? age : null;

    /// <summary>
    /// The configuration of a work stream: as its provisioning has found it, or else (<c>CreateStreams</c> is off) read
    /// once, whatever comes of it. Only notices depend on it, and the end of a message (<see cref="MaxAge(string)"/>).
    /// </summary>
    private async ValueTask<StreamConfig?> LookAtStreamAsync(string stream, CancellationToken cancellationToken)
    {
        if (_streams.TryGetValue(stream, out var known))
            return known;

        try
        {
            known = await TryGetStreamConfigAsync(stream, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            known = null;
        }

        _streams[stream] = known;
        return known;
    }

    private readonly ConcurrentDictionary<string, bool> _reportedRemoval = new(StringComparer.Ordinal);

    /// <summary>
    /// Says once that a work stream removes messages which nobody has finished. JetStream does that whatever a consumer
    /// holds, and tells nobody: there is no failed attempt and no dead letter.
    /// </summary>
    private void ReportEarlyRemoval(string stream, StreamConfig config)
    {
        // With discard_new_per_subject the publish is refused instead.
        var perSubject = config is { MaxMsgsPerSubject: > 0, DiscardNewPerSubject: false } ? config.MaxMsgsPerSubject : -1;
        if ((config.MaxAge <= TimeSpan.Zero && perSubject < 0) || !_reportedRemoval.TryAdd(stream, true))
            return;

        SafeLog.Try((Logger: _logger, Stream: stream, config.MaxAge, PerSubject: perSubject), static state => state.Logger?.LogWarning(
            "NATS stream {Stream} has max_age {MaxAge} and max_msgs_per_subject {MaxMsgsPerSubject} (0 and -1 for none). It removes messages by these limits, handled or not, and nothing reports that: a job that waits longer for its turn never runs. " +
            "Take the limits off the stream, or set max_age above the longest time that a message may have to wait.",
            state.Stream,
            state.MaxAge,
            state.PerSubject));
    }

    private async Task<StreamConfig?> TryGetStreamConfigAsync(string stream, CancellationToken cancellationToken)
        => (await TryGetStreamAsync(stream, cancellationToken).ConfigureAwait(false))?.Config;

    private Task<StreamInfo?> TryGetStreamAsync(string stream, CancellationToken cancellationToken)
    {
        return _permissions is null ? ReadAsync(cancellationToken) : _permissions.CallAsync($"{ApiPrefix}.STREAM.INFO.{stream}", ReadAsync, cancellationToken);

        async Task<StreamInfo?> ReadAsync(CancellationToken token)
        {
            try
            {
                return (await _jetStream.GetStreamAsync(stream, cancellationToken: token).ConfigureAwait(false)).Info;
            }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404)
            {
                return null; // "stream not found" — the only answer that means the stream may be created
            }
        }
    }

    private string ApiPrefix => _jetStream.Opts?.Prefix ?? "$JS.API";

    private void VerifyExistingStream(string stream, string subject, StreamConfig existing, StreamConfig desired, bool retentionIsRequired)
    {
        // Nothing this transport publishes would be stored: every publish would fail with "no
        // response from stream" and the consumer would sit on an empty (or someone else's) stream.
        if (existing.Subjects is null || !existing.Subjects.Any(captured => SubjectCaptures(captured, subject)))
        {
            throw new InvalidOperationException(
                $"NATS stream '{stream}' already exists but does not capture subject '{subject}' " +
                $"(it captures: {(existing.Subjects is { Count: > 0 } subjects ? string.Join(", ", subjects) : "none")}). " +
                "An existing stream is never modified by this transport: add the subject to the stream, or configure a different stream name.");
        }

        if (existing.Retention != desired.Retention)
        {
            if (retentionIsRequired)
            {
                // Without work-queue retention acked jobs are never removed: the stream fills with
                // finished work until MaxMsgs rejects every publish (or, with Discard=Old, evicts
                // jobs nobody has run yet). Retention cannot be changed on a live stream, so there
                // is nothing to repair here: fail.
                throw new InvalidOperationException(
                    $"NATS stream '{stream}' already exists with {existing.Retention} retention; this transport requires {desired.Retention} retention, " +
                    "and JetStream does not allow changing the retention policy of an existing stream. " +
                    "Delete the stream (after draining it) so this host can recreate it, or configure a different stream name.");
            }

            // Guarded, like the drift lines below: a logging provider that throws here would fail
            // every attempt of the subscriber, which would then consume nothing.
            SafeLog.Try(() => _logger?.LogWarning(
                "The NATS dead-letter stream {Stream} has {Retention} retention instead of limits retention (an existing stream's retention policy is immutable). " +
                "It keeps its current configuration; to migrate, delete and let this host recreate it (its messages are dead letters — export first if needed).",
                stream,
                existing.Retention));
        }

        if (existing.Discard != desired.Discard || existing.MaxMsgs != desired.MaxMsgs)
        {
            SafeLog.Try(() => _logger?.LogWarning(
                "NATS stream {Stream} already exists with discard={Discard}, max_msgs={MaxMsgs}; this host is configured for discard={DesiredDiscard}, max_msgs={DesiredMaxMsgs}. " +
                "An existing stream is never modified by this transport — apply the change to the stream yourself, or align the transport options with it.",
                stream,
                existing.Discard,
                existing.MaxMsgs,
                desired.Discard,
                desired.MaxMsgs));
        }
    }

    /// <summary>NATS subject matching: <c>*</c> stands for exactly one token, a trailing <c>&gt;</c> for one or more.</summary>
    internal static bool SubjectCaptures(string captured, string subject)
    {
        var capturedTokens = captured.Split('.');
        var subjectTokens = subject.Split('.');
        for (var i = 0; i < capturedTokens.Length; i++)
        {
            if (capturedTokens[i] == ">")
                return i < subjectTokens.Length;

            if (i >= subjectTokens.Length)
                return false;

            if (capturedTokens[i] != "*" && !string.Equals(capturedTokens[i], subjectTokens[i], StringComparison.Ordinal))
                return false;
        }

        return capturedTokens.Length == subjectTokens.Length;
    }

    /// <summary>
    /// Creates the consumer when it is missing and otherwise leaves it exactly as it is. Never a
    /// create-or-UPDATE: this runs on every subscriber attempt (every fast-empty rebuild
    /// included), even with CreateStreams off, and a JetStream update replaces the whole
    /// configuration. An operator's MaxAckPending, BackOff or metadata would revert on every
    /// start, and an operator-provisioned durable that differs in an immutable field would fail
    /// every start. An existing consumer is only checked for what this transport cannot work
    /// without (the streams follow the same rule), and its own ack wait is returned so the
    /// heartbeat follows the consumer rather than the options.
    /// </summary>
    public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken)
        => EnsureConsumerAsync(stream, subject, furtherSubjects: [], durable, ackWait, maxDeliveryAttempts, cancellationToken);

    /// <inheritdoc />
    public async Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, IReadOnlyCollection<string> furtherSubjects, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken)
    {
        _confirmation = Confirmation(RequestTimeout, ackWait);
        var consumer = await TryGetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        if (consumer is null)
        {
            // Filtered, because without a filter a consumer takes every message of its stream. On one
            // that captures more than this transport's subject it would acknowledge other
            // applications' messages, and a dead-letter copy could come back to it as a new job.
            var delivered = await SubjectsToDeliverAsync(stream, subject, furtherSubjects, cancellationToken).ConfigureAwait(false);
            var config = new ConsumerConfig(durable)
            {
                FilterSubject = delivered.Count == 1 ? subject : null,
                FilterSubjects = delivered.Count == 1 ? null : delivered,
                DurableName = durable,
                AckPolicy = ConsumerConfigAckPolicy.Explicit,
                AckWait = ackWait,
                // Redelivery attempts are bounded by the dispatcher (via NumDelivered + Terminate), so the
                // consumer itself is left unlimited rather than silently swallowing the last attempt.
                MaxDeliver = -1,
                // No limit either: a durable flow that waits keeps its message unacknowledged, and once the waiting
                // ones have used up the server's default (1000, for all hosts together) no job is delivered any
                // more. How many a host holds is bounded by its own options.
                MaxAckPending = -1
            };

            try
            {
                // Create-only: creating with a configuration identical to the live one is a
                // JetStream no-op, so replicas of one deployment racing here all succeed.
                _consumers[(stream, durable)] = await _jetStream.CreateConsumerAsync(stream, config, cancellationToken).ConfigureAwait(false);
            }
            catch (NatsJSApiException)
            {
                // A peer configured differently won the creation race: from here on it is an
                // existing consumer like any other. Anything else is still missing, so rethrow.
                consumer = await TryGetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
                if (consumer is null)
                    throw;
            }
        }

        if (await LookAtStreamAsync(stream, cancellationToken).ConfigureAwait(false) is { } streamConfig)
            ReportEarlyRemoval(stream, streamConfig);
        if (consumer is null)
            return ackWait; // created just now, as this transport wants it

        var existing = consumer.Info.Config;
        VerifyExistingConsumer(stream, subject, durable, existing, maxDeliveryAttempts);
        _consumers[(stream, durable)] = consumer;
        _maxAckPending[(stream, durable)] = existing.MaxAckPending;
        ReportLastDelivery(stream, durable, existing.MaxDeliver, maxDeliveryAttempts);
        ReportFilterDrift(stream, subject, furtherSubjects, durable, existing);

        // The server reports its resolved ack wait (30 s when none was set); a non-positive value
        // would only come from a non-conforming server, and then the options are all there is.
        var liveAckWait = existing.AckWait > TimeSpan.Zero ? existing.AckWait : ackWait;

        // A BackOff consumer enforces BackOff[n] as the ack wait of its n-th redelivery (the last
        // step for every later one) and reports only BackOff[0] as its AckWait. A non-ascending
        // BackOff — [30s, 5s] — gives a redelivered message a 5 s window. Renewed every 10 s, by
        // the reported 30 s, it would lapse under a live handler and redeliver to a peer. The
        // heartbeat must beat the shortest window any delivery can get.
        if (existing.Backoff is { Count: > 0 } backoff)
        {
            foreach (var step in backoff)
            {
                if (step > TimeSpan.Zero && step < liveAckWait)
                    liveAckWait = step;
            }
        }

        if (liveAckWait != ackWait)
            ReportAckWaitDrift(stream, durable, liveAckWait, ackWait);
        if (liveAckWait < ackWait)
            _confirmation = Confirmation(RequestTimeout, liveAckWait);

        return liveAckWait;
    }

    private readonly ConcurrentDictionary<(string Stream, string Durable), long> _maxAckPending = new();

    /// <inheritdoc />
    public long? MaxAckPending(string stream, string durable) => _maxAckPending.TryGetValue((stream, durable), out var limit) ? limit : null;

    /// <inheritdoc />
    public TimeSpan? MaxPollTime(string stream, string durable) => _consumers.TryGetValue((stream, durable), out var consumer) ? MaxPollTime(consumer) : null;

    private static TimeSpan? MaxPollTime(INatsJSConsumer consumer) => consumer.Info?.Config is { MaxExpires: { Ticks: > 0 } limit } ? limit : null;

    // Consumers whose last delivery has been reported: this runs on every subscriber attempt.
    private readonly ConcurrentDictionary<(string Stream, string Durable), bool> _reportedLastDelivery = new();

    /// <summary>
    /// Says once that an existing consumer stops delivering a message at some point. That is after the delivery that is
    /// to bury it, but a burial can fail, and the next one would come with the next delivery.
    /// </summary>
    private void ReportLastDelivery(string stream, string durable, long maxDeliver, int maxDeliveryAttempts)
    {
        if (maxDeliver <= 0 || !_reportedLastDelivery.TryAdd((stream, durable), true))
            return;

        SafeLog.Try(() => _logger?.LogWarning(
            "NATS consumer {Consumer} on stream {Stream} has max_deliver {MaxDeliver}, and this host dead-letters a message at MaxDeliveryAttempts {MaxDeliveryAttempts}. A message whose dead-letter copy cannot be written by its last delivery stays on the stream for good, neither delivered nor dead-lettered. " +
            "An existing consumer is never modified by this transport — set its max_deliver to -1 (no limit): this transport counts the attempts itself.",
            durable,
            stream,
            maxDeliver,
            maxDeliveryAttempts));
    }

    /// <summary>
    /// <paramref name="subject"/>, and those of <paramref name="furtherSubjects"/> that
    /// <paramref name="stream"/> captures: the server refuses a filter for a subject that is not on the stream.
    /// </summary>
    private async Task<List<string>> SubjectsToDeliverAsync(string stream, string subject, IReadOnlyCollection<string> furtherSubjects, CancellationToken cancellationToken)
    {
        List<string> delivered = [subject];
        if (furtherSubjects.Count > 0
            && await TryGetStreamConfigAsync(stream, cancellationToken).ConfigureAwait(false) is { Subjects: { } captured })
        {
            delivered.AddRange(furtherSubjects.Where(further => captured.Any(pattern => SubjectCaptures(pattern, further))));
        }

        return delivered;
    }

    // Consumers whose subject filter has been compared with their stream. Once each, for the same reason
    // as below.
    private readonly ConcurrentDictionary<(string Stream, string Durable), bool> _comparedFilters = new();

    /// <summary>
    /// Reports an existing consumer that delivers more or less than one this transport would create.
    /// More: it has no filter, and its stream carries other subjects as well (on a stream of its own it
    /// needs none). Less: it is filtered, and a named reply target's subject was put on the stream
    /// later. Advisory: nothing here fails the subscriber.
    /// </summary>
    private void ReportFilterDrift(string stream, string subject, IReadOnlyCollection<string> furtherSubjects, string durable, ConsumerConfig existing)
    {
        var filters = SubjectFilters(existing);
        if (_logger is null || (filters.Count > 0 && furtherSubjects.Count == 0) || !_comparedFilters.TryAdd((stream, durable), true))
            return;

        var captured = _streams.GetValueOrDefault(stream)?.Subjects?.ToArray() ?? [];
        if (filters.Count == 0)
        {
            var others = captured.Where(pattern => pattern != subject && !furtherSubjects.Contains(pattern)).ToArray();
            if (others.Length > 0)
            {
                SafeLog.Try(() => _logger.LogWarning(
                    "NATS consumer {Consumer} has no subject filter, and its stream {Stream} captures {Subjects}, more than this transport's {Subject}. The consumer takes the other messages too, and acknowledges or dead-letters them. " +
                    "An existing consumer is never modified by this transport — add a filter for that subject to it, or delete it so that this host creates it again.",
                    durable,
                    stream,
                    string.Join(", ", others),
                    subject));
            }

            return;
        }

        var undelivered = furtherSubjects
            .Where(further => captured.Any(pattern => SubjectCaptures(pattern, further)) && !filters.Any(filter => SubjectCaptures(filter, further)))
            .ToArray();
        if (undelivered.Length > 0)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "NATS consumer {Consumer} on stream {Stream} is filtered to {Filters} and does not deliver {Subjects}, which a named reply target of this host uses: the responses published there stay on the stream. " +
                "An existing consumer is never modified by this transport — add the subject to its filter, or delete it so that this host creates it again.",
                durable,
                stream,
                string.Join(", ", filters),
                string.Join(", ", undelivered)));
        }
    }

    private static List<string> SubjectFilters(ConsumerConfig config)
    {
        var filters = new List<string>();
        if (!string.IsNullOrEmpty(config.FilterSubject))
            filters.Add(config.FilterSubject);
        if (config.FilterSubjects is not null)
            filters.AddRange(config.FilterSubjects.Where(filter => !string.IsNullOrEmpty(filter)));
        return filters;
    }

    // Consumers whose ack-wait drift has been reported, with the live value reported: this runs on
    // every subscriber attempt (fast-empty rebuilds included), and one warning per drift is enough.
    private readonly ConcurrentDictionary<(string Stream, string Durable), TimeSpan> _reportedAckWaitDrift = new();

    /// <summary>
    /// A live ack wait that differs from <see cref="NatsAsyncResponseTransportOptions.AckWait"/> is
    /// not an error: the heartbeat renews at a third of the SHORTER of the two, so it always lands
    /// inside the consumer's real window. As an error it would stop the subscriber for good as soon
    /// as somebody raises AckWait (30 s to 2 min, for long handlers): the consumer keeps its old
    /// value, every attempt fails on it, and nothing is consumed.
    /// </summary>
    private void ReportAckWaitDrift(string stream, string durable, TimeSpan liveAckWait, TimeSpan ackWait)
    {
        var key = (stream, durable);
        if (_reportedAckWaitDrift.TryGetValue(key, out var reported) && reported == liveAckWait)
            return;

        _reportedAckWaitDrift[key] = liveAckWait;
        SafeLog.Try(() => _logger?.LogWarning(
            "NATS consumer {Consumer} on stream {Stream} already exists with ack wait {AckWait} (its shortest BackOff step, when it has a shorter one); this host is configured for {DesiredAckWait}. " +
            "The in-progress heartbeat follows the shorter of the two. An existing consumer is never modified by this transport — apply the change to the consumer yourself, or align AckWait with it.",
            durable,
            stream,
            liveAckWait,
            ackWait));
    }

    private async Task<INatsJSConsumer?> TryGetConsumerAsync(string stream, string durable, CancellationToken cancellationToken)
    {
        try
        {
            return await _jetStream.GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404)
        {
            return null; // "consumer (or stream) not found" — the only answer that means it may be created
        }
    }

    private static void VerifyExistingConsumer(string stream, string subject, string durable, ConsumerConfig existing, int maxDeliveryAttempts)
    {
        const string NeverModified = "An existing consumer is never modified by this transport: fix it, or delete it so this host recreates it, or configure a different consumer name.";

        // Every fetch here is a pull request, and every settlement an explicit ack/nak/term.
        if (!string.IsNullOrEmpty(existing.DeliverSubject))
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists as a push consumer (deliver subject '{existing.DeliverSubject}'); this transport needs a pull consumer. {NeverModified}");
        }

        if (existing.AckPolicy != ConsumerConfigAckPolicy.Explicit)
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists with ack policy {existing.AckPolicy}; this transport settles every message explicitly and needs ack policy {ConsumerConfigAckPolicy.Explicit}. {NeverModified}");
        }

        // The dispatcher bounds attempts itself: it dead-letters a delivery arriving past
        // MaxDeliveryAttempts before running it. A server-side MaxDeliver at or below that cap
        // stops redelivering first, so a message whose attempts all died with the process sits
        // unacknowledged on the stream forever, never dead-lettered.
        if (existing.MaxDeliver > 0 && (maxDeliveryAttempts <= 0 || existing.MaxDeliver <= maxDeliveryAttempts))
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists with max deliver {existing.MaxDeliver}, which stops redelivery before MaxDeliveryAttempts " +
                $"({(maxDeliveryAttempts <= 0 ? "unlimited" : maxDeliveryAttempts)}) can dead-letter the message; it needs unlimited (-1) or more than MaxDeliveryAttempts. {NeverModified}");
        }

        // A headers-only consumer delivers every message without its body. The ingress reads an
        // empty body as unparsable and acknowledges it without dispatch, so every job would be
        // removed from the work-queue stream with no NAK and no dead-letter copy.
        if (existing.HeadersOnly)
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists as headers-only; this transport needs every message's body. {NeverModified}");
        }

        // With groups the server refuses every request that names none, and these requests never do.
        if (existing.PriorityGroups is { Count: > 0 } groups)
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists with priority groups ({string.Join(", ", groups)}); this transport belongs to no group, and the server would refuse its requests. {NeverModified}");
        }

        if (existing.MaxExpires > TimeSpan.Zero && existing.MaxExpires < ShortestPoll)
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists with max expires {existing.MaxExpires}; the NATS client lets a request wait for {ShortestPoll} at least. {NeverModified}");
        }

        // A consumer filtered to other subjects never delivers what this transport publishes: its
        // long polls expire empty as if the stream were idle, with no error and no warning, while
        // the jobs pile up on the stream.
        var filters = SubjectFilters(existing);
        if (filters.Count > 0 && !filters.Any(filter => SubjectCaptures(filter, subject)))
        {
            throw new InvalidOperationException(
                $"NATS consumer '{durable}' on stream '{stream}' already exists filtered to {string.Join(", ", filters)}, which does not deliver subject '{subject}' " +
                $"this transport publishes to. {NeverModified}");
        }
    }

    /// <summary>The client refuses a shorter one.</summary>
    private static readonly TimeSpan ShortestPoll = TimeSpan.FromSeconds(1);

    /// <inheritdoc />
    public TimeSpan RequestTimeout => _jetStream.Opts?.RequestTimeout ?? TimeSpan.FromSeconds(5);

    /// <inheritdoc />
    public async Task<bool> IsStreamMissingAsync(string stream, CancellationToken cancellationToken)
    {
        try
        {
            return await TryGetStreamConfigAsync(stream, cancellationToken).ConfigureAwait(false) is null;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>Publishes the supplied message.</summary>
    public Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        => PublishAsync(subject, payload, NatsTransportText.Utf8, headers, cancellationToken);

    /// <inheritdoc />
    public Task<string> PublishAsync(string subject, byte[] body, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        => PublishAsync(subject, body, NatsRawSerializer<byte[]>.Default, headers, cancellationToken);

    private Task<string> PublishAsync<T>(string subject, T content, INatsSerialize<T> serializer, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        // The worker transport's adapter watches no permissions: its publishes are the hot path.
        => _permissions is null
            ? PublishCoreAsync(subject, content, serializer, headers, cancellationToken)
            : PublishUnlessForbiddenAsync(_permissions, subject, content, serializer, headers, cancellationToken);

    private Task<string> PublishUnlessForbiddenAsync<T>(NatsPublishPermissions permissions, string subject, T content, INatsSerialize<T> serializer, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        => permissions.CallAsync(subject, token => PublishCoreAsync(subject, content, serializer, headers, token), cancellationToken);

    private async Task<string> PublishCoreAsync<T>(string subject, T content, INatsSerialize<T> serializer, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
    {
        PubAckResponse ack;
        try
        {
            ack = await _jetStream.PublishAsync(
                subject,
                content,
                serializer: serializer,
                headers: ToHeaders(headers),
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (NatsJSPublishNoResponseException)
        {
            // The client hands one shared instance to every JetStream publish of the process, the application's own
            // included. Whatever anybody notes on it would be noted on all of them.
            throw new NatsJSPublishNoResponseException();
        }

        EnsureAccepted(ack);

        return ack.Seq.ToString();
    }

    /// <summary>
    /// Accepts a JetStream publish ack. Deliberately NOT <c>ack.EnsureSuccess()</c>: that treats
    /// <c>PubAck.Duplicate</c> as a failure and throws NatsJSDuplicateMessageException.
    /// Duplicate=true means JetStream already holds this Nats-Msg-Id — the SUCCESS case for the
    /// stable id the worker transport stamps outside its retry loop, precisely so a retry after a
    /// lost PubAck is deduplicated rather than enqueuing the same worker job twice. Throwing there
    /// would burn the whole retry ladder (every attempt gets the same answer — it is a JetStream
    /// decision, not a blip) and report a publish failure for a job that is queued and WILL run,
    /// so the caller would re-publish under a fresh id and the job would execute twice. Only a
    /// real API error is a failure.
    /// </summary>
    internal static void EnsureAccepted(PubAckResponse ack)
    {
        if (ack.Error is not null)
            throw new NatsJSApiException(ack.Error);
    }

    /// <summary>
    /// How often the server gives a sign of life during a fetch. The client ends one that has missed two: the
    /// consumer's leader has moved, say, and nobody holds the request any more. That leaves the largest message
    /// six seconds to arrive, a little more than the client gives the publish of it.
    /// </summary>
    private static readonly TimeSpan IdleHeartbeat = TimeSpan.FromSeconds(3);

    /// <summary>Runs the FetchNoWaitAsync operation.</summary>
    public IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, CancellationToken cancellationToken)
        => FetchNoWaitAsync(stream, durable, maxMessages, onUnanswered: null, cancellationToken);

    /// <inheritdoc />
    public async IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(
        string stream,
        string durable,
        int maxMessages,
        Action? onUnanswered,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var consumer = await GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);

        // It does not wait. But after a reconnect the client repeats it as a request that does, for so long.
        var expires = MaxPollTime(consumer) is { } limit && limit < DefaultPoll ? limit : DefaultPoll;
        var fetchOpts = new NatsJSFetchOpts
        {
            MaxMsgs = Allowed(consumer, maxMessages),
            Expires = expires,
            IdleHeartbeat = HeartbeatFor(expires),
            NotificationHandler = Listener(onUnanswered)
        };

        await foreach (var message in consumer.FetchNoWaitAsync<string>(opts: fetchOpts, serializer: NatsTransportText.Received, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            LetGoOfPinned(stream, durable, consumer, message);
            yield return ToDelivery(message, stream);
        }
    }

    /// <summary>Runs the FetchAsync operation.</summary>
    public IAsyncEnumerable<NatsJobDelivery> FetchAsync(string stream, string durable, int maxMessages, TimeSpan expires, CancellationToken cancellationToken)
        => FetchAsync(stream, durable, maxMessages, expires, onUnanswered: null, cancellationToken);

    /// <inheritdoc />
    public async IAsyncEnumerable<NatsJobDelivery> FetchAsync(
        string stream,
        string durable,
        int maxMessages,
        TimeSpan expires,
        Action? onUnanswered,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var consumer = await GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        var fetchOpts = new NatsJSFetchOpts
        {
            MaxMsgs = Allowed(consumer, maxMessages),
            Expires = expires,
            IdleHeartbeat = HeartbeatFor(expires),
            NotificationHandler = Listener(onUnanswered)
        };

        await foreach (var message in consumer.FetchAsync<string>(opts: fetchOpts, serializer: NatsTransportText.Received, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            LetGoOfPinned(stream, durable, consumer, message);
            yield return ToDelivery(message, stream);
        }
    }

    /// <summary>The client's own default.</summary>
    private static readonly TimeSpan DefaultPoll = TimeSpan.FromSeconds(30);

    /// <summary>The server refuses a heartbeat longer than half the wait.</summary>
    private static TimeSpan HeartbeatFor(TimeSpan expires) => expires / 2 < IdleHeartbeat ? expires / 2 : IdleHeartbeat;

    /// <summary>
    /// How many messages a request may ask for: the server refuses one above the consumer's <c>max_batch</c>, which it
    /// also sets by itself where the operator has limited all consumers.
    /// </summary>
    private static int Allowed(INatsJSConsumer consumer, int maxMessages)
        => consumer.Info?.Config is { MaxBatch: > 0 } config && config.MaxBatch < maxMessages ? config.MaxBatch : maxMessages;

    /// <summary>
    /// Hears from the client that nobody has answered a request, or has stopped to. The client passes everything on before
    /// the fetch ends.
    /// </summary>
    private static Func<INatsJSNotification, CancellationToken, Task>? Listener(Action? onUnanswered)
        => onUnanswered is null
            ? null
            : (notification, _) =>
            {
                if (notification is NatsJSNoRespondersNotification or NatsJSTimeoutNotification)
                    onUnanswered();
                return Task.CompletedTask;
            };

    // The consumer that a fetch goes through; looked up once, or every fetch would cost a round trip more. It is not
    // only a name: the client stores in it what the header Nats-Pin-Id of a message says, and sends that with every later
    // request, which the server refuses for a consumer that pins no client. So every attempt of the subscriber starts with
    // the one it has just looked up, and a message with that header ends the use of the one that brought it.
    private readonly ConcurrentDictionary<(string Stream, string Durable), INatsJSConsumer> _consumers = new();

    private const string PinIdHeader = "Nats-Pin-Id";

    private void LetGoOfPinned(string stream, string durable, INatsJSConsumer consumer, INatsJSMsg<string> message)
    {
        if (message.Headers is { } headers && headers.ContainsKey(PinIdHeader))
            _consumers.TryRemove(KeyValuePair.Create((stream, durable), consumer));
    }

    private async ValueTask<INatsJSConsumer> GetConsumerAsync(string stream, string durable, CancellationToken cancellationToken)
    {
        if (_consumers.TryGetValue((stream, durable), out var cached))
            return cached;

        var consumer = await _jetStream.GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        return _consumers.GetOrAdd((stream, durable), consumer);
    }

    /// <summary>
    /// How long a confirmation may take, whatever timeout the application has given the client (it may have switched it
    /// off): a lost one has to be noticed while there is time for another try.
    /// </summary>
    private static readonly TimeSpan LongestConfirmation = TimeSpan.FromSeconds(10);

    private NatsSubOpts _confirmation = Confirmation(TimeSpan.Zero, TimeSpan.MaxValue);

    /// <summary>
    /// How a confirmation is asked for. The time for it ends early enough for two more tries before the server would
    /// give the message to somebody else.
    /// </summary>
    private static NatsSubOpts Confirmation(TimeSpan requestTimeout, TimeSpan ackWait)
    {
        var limit = requestTimeout > TimeSpan.Zero && requestTimeout < LongestConfirmation ? requestTimeout : LongestConfirmation;
        var share = ackWait / 3 > ShortestPoll ? ackWait / 3 : ShortestPoll;
        return new NatsSubOpts { ThrowIfNoResponders = true, Timeout = limit < share ? limit : share };
    }

    /// <summary>
    /// Sends an acknowledgement and waits for the server's word that it has it. Without that the client reports success as
    /// soon as the line is written: one that is lost with the connection, or sent while the consumer has no leader, goes
    /// unnoticed, and the finished job runs again. The server also answers for a message that it has forgotten since.
    /// Not through the message's own method and its <c>DoubleAck</c> option: on a connection whose request mode the
    /// application has set to <c>Direct</c> that takes "nobody listens" for an answer.
    /// </summary>
    private ValueTask ConfirmAsync(INatsJSMsg<string> message, string acknowledgement)
    {
        var (connection, subject) = (message.Connection!, message.ReplyTo!);
        return new ValueTask(_permissions is null ? AskAsync(CancellationToken.None) : _permissions.CallAsync(subject, AskAsync, CancellationToken.None));

        async Task AskAsync(CancellationToken cancellationToken)
            => await connection.RequestAsync<string, string>(
                subject,
                acknowledgement,
                requestSerializer: NatsTransportText.Utf8,
                replySerializer: NatsTransportText.Utf8,
                replyOpts: _confirmation,
                cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Whether there is somebody to acknowledge the message to. If not, the message's own methods say what is missing.</summary>
    private static bool CanBeAcknowledged(INatsJSMsg<string> message) => message is { Connection: not null, ReplyTo.Length: > 0 };

    /// <summary>
    /// How one message is settled. The server knows it by its number in the stream only, and a stream that was deleted, or
    /// lost with a server's storage, counts from one again: another host may be at work on the message that has the number
    /// by now, and would lose it. So before a second try, and on another connection than the message came on, the
    /// stream is looked at first. (Not before every settlement: that would be another round trip for each job.)
    /// </summary>
    private sealed class Settlement(NatsJetStreamTransportAdapter _adapter, INatsJSMsg<string> _message, string _stream, DateTimeOffset? _storedAt)
    {
        private readonly INatsServerInfo? _cameOn = _message.Connection?.ServerInfo;
        private bool _tried;

        public ValueTask ConfirmAsync(string acknowledgement) => SettleAsync(() => _adapter.ConfirmAsync(_message, acknowledgement));

        public ValueTask SettleAsync(Func<ValueTask> settle)
        {
            var looksFirst = _tried || _message.Connection is not { ConnectionState: NatsConnectionState.Open } connection || !ReferenceEquals(connection.ServerInfo, _cameOn);
            _tried = true;
            return looksFirst && _storedAt is { } storedAt ? LookFirstAsync(storedAt, settle) : settle();
        }

        private async ValueTask LookFirstAsync(DateTimeOffset storedAt, Func<ValueTask> settle)
        {
            // The answer has to come from the server that the settlement will go to.
            if (_message.Connection is { } connection)
                await connection.ConnectAsync().ConfigureAwait(false);
            await _adapter.EnsureStillThereAsync(_stream, storedAt).ConfigureAwait(false);
            await settle().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Fails when a message is gone with its stream. A server that does not say, or that this user may not ask, does not keep
    /// the message from being settled.
    /// </summary>
    private async Task EnsureStillThereAsync(string stream, DateTimeOffset storedAt)
    {
        StreamInfo? now;
        try
        {
            using var limit = new CancellationTokenSource(LongestConfirmation);
            now = await TryGetStreamAsync(stream, limit.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            return;
        }

        if (now is null || now.Created > storedAt)
            throw new InvalidOperationException($"The NATS stream '{stream}' was deleted{(now is null ? "" : " and created again")} after it had delivered this message, so there is nothing left to settle.");
    }

    private NatsJobDelivery ToDelivery(INatsJSMsg<string> message, string stream)
    {
        var settlement = new Settlement(this, message, stream, message.Metadata?.Timestamp);
        var numDelivered = (long)(message.Metadata?.NumDelivered ?? 1);
        var captured = message;

        var delivery = new NatsJobDelivery(
            captured.Subject,
            NatsTransportText.Unquote(captured.Data ?? string.Empty),
            FromHeaders(captured.Headers),
            numDelivered,
            () => CanBeAcknowledged(captured) ? settlement.ConfirmAsync("+ACK") : captured.AckAsync(cancellationToken: CancellationToken.None),
            delay => CanBeAcknowledged(captured)
                ? settlement.SettleAsync(() => captured.NakAsync(delay: delay, cancellationToken: CancellationToken.None))
                : captured.NakAsync(delay: delay, cancellationToken: CancellationToken.None),
            () => CanBeAcknowledged(captured) ? settlement.ConfirmAsync("+TERM") : captured.AckTerminateAsync(cancellationToken: CancellationToken.None))
        {
            // Unlike the settlements above (deliberately uncancelable: a settlement decision
            // already taken must reach the server), a progress heartbeat is advisory — the
            // renewal loop's token cancels one that stalls, so the batch never waits on it.
            ProgressAsync = cancellationToken => captured.AckProgressAsync(cancellationToken: cancellationToken),
            StoredAs = captured.Metadata is { } metadata ? (metadata.Sequence.Stream, metadata.Timestamp) : null
        };
        if (captured.Error is not { } error)
            return delivery;

        // Not valid UTF-8. The handler gets the text that it nearly is.
        if (error is NatsDeserializeException { RawData: { } bytes, InnerException: DecoderFallbackException })
            return delivery with { Payload = NatsTransportText.Unquote(Encoding.UTF8.GetString(bytes)), Body = bytes };

        // The error is not passed on: its text quotes the header line, and that may hold a credential.
        if (error is NatsDeserializeException { RawData: { } body })
        {
            return delivery with
            {
                Payload = Encoding.UTF8.GetString(body),
                Body = body,
                DecodeError = new InvalidDataException($"The NATS client could not decode this message ({error.GetType().Name}).")
            };
        }

        // One malformed header line is enough: the client then gives the message without its body, and
        // keeps the header lines.
        return delivery with
        {
            Payload = error is NatsHeaderParseException { RawData: { } headerLines } ? Encoding.UTF8.GetString(headerLines) : string.Empty,
            DecodeError = new InvalidDataException(
                $"The NATS client could not decode this message ({error.GetType().Name}). One of its header lines is probably malformed: a header name has no spaces, and a colon follows it directly."),
            ReadStoredBodyAsync = cancellationToken => ReadStoredBodyAsync(stream, captured.Metadata?.Sequence.Stream ?? 0, cancellationToken)
        };
    }

    private Task<byte[]> ReadStoredBodyAsync(string stream, ulong sequence, CancellationToken cancellationToken)
    {
        var request = $"{ApiPrefix}.STREAM.MSG.GET.{stream}";
        return _permissions is null ? ReadAsync(cancellationToken) : _permissions.CallAsync(request, ReadAsync, cancellationToken);

        async Task<byte[]> ReadAsync(CancellationToken token)
        {
            var response = await _jetStream.JSRequestResponseAsync<StreamMsgGetRequest, StreamMsgGetResponse>(
                request, new StreamMsgGetRequest { Seq = sequence }, token).ConfigureAwait(false);
            return response.Message.Data.ToArray();
        }
    }

    private static NatsHeaders? ToHeaders(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null || headers.Count == 0)
            return null;

        var natsHeaders = new NatsHeaders();
        foreach (var (key, value) in headers)
            natsHeaders[key] = value;
        return natsHeaders;
    }

    private static IReadOnlyDictionary<string, string> FromHeaders(NatsHeaders? headers)
    {
        if (headers is null || headers.Count == 0)
            return EmptyHeaders;

        var result = new Dictionary<string, string>(headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var key in headers.Keys)
            result[key] = headers[key].ToString();
        return result;
    }

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(0, StringComparer.OrdinalIgnoreCase);
}

/// <summary>Bounded exponential-backoff retry for transient NATS failures, mirroring the other transports.</summary>
internal static class NatsTransportRetry
{
    // JetStream ApiError.ErrCode for "duplicate message id is in process".
    private const int DuplicateInProcessErrCode = 10158;

    // JetStream ApiError.ErrCode for "message size exceeds maximum allowed" (the stream's own limit).
    private const int MessageTooLargeErrCode = 10054;

    // JetStream ApiError.ErrCode for "header size exceeds maximum allowed of 64k".
    private const int HeadersTooLargeErrCode = 10097;

    /// <summary>A call that is under way, and that nobody can cancel; the client's own cancellation is a <see cref="TimeoutException"/>.</summary>
    public static Task CallAsync(Task call)
        => NatsOwnCancellation.CallAsync(
            async _ =>
            {
                await call.ConfigureAwait(false);
                return true;
            },
            CancellationToken.None);

    /// <summary>Runs this background operation until cancellation is requested.</summary>
    public static Task<T> ExecuteAsync<T>(
        Func<CancellationToken, Task<T>> action,
        int maxAttempts,
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider = null)
        => AsyncResponseRetry.ExecuteAsync(token => NatsOwnCancellation.CallAsync(action, token), IsTransient, maxAttempts, baseDelay, maxDelay, cancellationToken, timeProvider);

    /// <summary>Runs the IsTransient operation.</summary>
    public static bool IsTransient(Exception exception)
    {
        // A JetStream API request that the server ANSWERED with an error is a decision, not a
        // blip: "stream name already in use", "consumer config would change an immutable field",
        // "no permission". Those repeat identically on every attempt, so retrying only delays the
        // report — unless the server itself said it was temporarily unable (5xx, e.g. 503 while a
        // meta-leader election settles). Everything else in the NatsException family — no
        // responders, no API response, connection loss — is the transient case.
        //
        // One answer below 500 is no decision either: a replicated stream gives it to a repeated
        // message id while the first copy is still on its way to the replicas. That is our own second
        // attempt, and a moment later the stream calls it a duplicate, which is a success.
        if (exception is NatsJSApiException api)
            return api.Error.Code >= 500 || api.Error.ErrCode == DuplicateInProcessErrCode;

        // The client refuses a message above the server's max_payload before sending it, on every
        // attempt alike: a decision, not a blip, even though it is a NatsException too. So is a missing
        // permission, and a connection that the client has given up.
        if (exception is NatsPayloadTooLargeException or NatsPublishForbiddenException or NatsConnectionFailedException)
            return false;

        // And so is a header that it does not write. That one has no type of its own.
        if (exception.GetType() == typeof(NatsException) && exception.Message.StartsWith("Invalid header", StringComparison.Ordinal))
            return false;

        return exception is NatsException or TimeoutException && exception is not OperationCanceledException;
    }

    /// <summary>
    /// Whether a publish failed because nobody answered it: a stream that is electing its leader, a lost
    /// connection. That passes. An answer is the stream's decision, and it decides the same a second later:
    /// it is full, say, with nobody to empty it. (Except that our own earlier attempt is still being stored.)
    /// </summary>
    public static bool IsUnanswered(Exception exception)
        => IsTransient(exception) && exception is not NatsJSApiException { Error.ErrCode: not DuplicateInProcessErrCode };

    /// <summary>Whether a publish was refused for its size, by the client (the server's limit) or by the stream (its own, or that of its headers).</summary>
    public static bool IsTooLarge(Exception exception)
        => exception is NatsPayloadTooLargeException or NatsJSApiException { Error.ErrCode: MessageTooLargeErrCode or HeadersTooLargeErrCode };

    /// <summary>Whether it was the headers that were too large.</summary>
    public static bool AreHeadersTooLarge(Exception exception) => exception is NatsJSApiException { Error.ErrCode: HeadersTooLargeErrCode };

    /// <summary>Whether the client writes a header with this name. It reads more than that: any byte but a colon, a space and a tab.</summary>
    public static bool IsWritableHeaderName(string name)
    {
        foreach (var c in name)
        {
            if (c is < '!' or > '~' or ':')
                return false;
        }

        return name.Length > 0;
    }
}
