using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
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
/// <param name="AckAsync">Acknowledges the message so it is not redelivered.</param>
/// <param name="NakAsync">Negatively acknowledges the message, requesting redelivery after the given delay.</param>
/// <param name="TermAsync">Terminates the message so JetStream stops redelivering it (used after dead-lettering).</param>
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
    /// Reads the body of a message with a <see cref="DecodeError"/> back from the stream: the client drops
    /// the body of a message whose headers it cannot parse. <c>null</c> when it kept the body.
    /// </summary>
    public Func<CancellationToken, Task<string>>? ReadStoredBodyAsync { get; init; }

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
    /// To be called after a failure: reports, once, that the client has given the connection up for good. Does
    /// nothing by default, so that out-of-package fakes keep compiling.
    /// </summary>
    void ReportGivenUpConnection()
    {
    }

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
    public void ReportGivenUpConnection() => _givenUp?.ReportAndPass();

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
    }

    private async Task<StreamConfig?> TryGetStreamConfigAsync(string stream, CancellationToken cancellationToken)
    {
        try
        {
            var info = await _jetStream.GetStreamAsync(stream, cancellationToken: cancellationToken).ConfigureAwait(false);
            return info.Info.Config;
        }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404)
        {
            return null; // "stream not found" — the only answer that means the stream may be created
        }
    }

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
        var existing = await TryGetConsumerConfigAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        if (existing is null)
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
                await _jetStream.CreateConsumerAsync(stream, config, cancellationToken).ConfigureAwait(false);
                return ackWait;
            }
            catch (NatsJSApiException)
            {
                // A peer configured differently won the creation race: from here on it is an
                // existing consumer like any other. Anything else is still missing, so rethrow.
                existing = await TryGetConsumerConfigAsync(stream, durable, cancellationToken).ConfigureAwait(false);
                if (existing is null)
                    throw;
            }
        }

        VerifyExistingConsumer(stream, subject, durable, existing, maxDeliveryAttempts);
        _maxAckPending[(stream, durable)] = existing.MaxAckPending;
        await ReportFilterDriftAsync(stream, subject, furtherSubjects, durable, existing, cancellationToken).ConfigureAwait(false);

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

        return liveAckWait;
    }

    private readonly ConcurrentDictionary<(string Stream, string Durable), long> _maxAckPending = new();

    /// <inheritdoc />
    public long? MaxAckPending(string stream, string durable) => _maxAckPending.TryGetValue((stream, durable), out var limit) ? limit : null;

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
    // as below, and whatever comes of it: a user who may not read the stream's configuration would
    // otherwise wait for the answer at every attempt.
    private readonly ConcurrentDictionary<(string Stream, string Durable), bool> _comparedFilters = new();

    /// <summary>
    /// Reports an existing consumer that delivers more or less than one this transport would create.
    /// More: it has no filter, and its stream carries other subjects as well (on a stream of its own it
    /// needs none). Less: it is filtered, and a named reply target's subject was put on the stream
    /// later. Advisory: nothing here fails the subscriber.
    /// </summary>
    private async Task ReportFilterDriftAsync(string stream, string subject, IReadOnlyCollection<string> furtherSubjects, string durable, ConsumerConfig existing, CancellationToken cancellationToken)
    {
        var filters = SubjectFilters(existing);
        if (_logger is null || (filters.Count > 0 && furtherSubjects.Count == 0) || !_comparedFilters.TryAdd((stream, durable), true))
            return;

        string[] captured;
        try
        {
            captured = (await TryGetStreamConfigAsync(stream, cancellationToken).ConfigureAwait(false))?.Subjects?.ToArray() ?? [];
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return;
        }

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

    private async Task<ConsumerConfig?> TryGetConsumerConfigAsync(string stream, string durable, CancellationToken cancellationToken)
    {
        try
        {
            var consumer = await _jetStream.GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
            return consumer.Info.Config;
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
        // The worker transport's adapter watches no permissions: its publishes are the hot path.
        => _permissions is null
            ? PublishCoreAsync(subject, payload, headers, cancellationToken)
            : PublishUnlessForbiddenAsync(_permissions, subject, payload, headers, cancellationToken);

    private Task<string> PublishUnlessForbiddenAsync(NatsPublishPermissions permissions, string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        => permissions.CallAsync(subject, token => PublishCoreAsync(subject, payload, headers, token), cancellationToken);

    private async Task<string> PublishCoreAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
    {
        var ack = await _jetStream.PublishAsync(
            subject,
            payload,
            serializer: NatsTransportText.Utf8,
            headers: ToHeaders(headers),
            cancellationToken: cancellationToken).ConfigureAwait(false);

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
    public async IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(
        string stream,
        string durable,
        int maxMessages,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var consumer = await GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        var fetchOpts = new NatsJSFetchOpts { MaxMsgs = maxMessages, IdleHeartbeat = IdleHeartbeat };

        await foreach (var message in consumer.FetchNoWaitAsync<string>(opts: fetchOpts, serializer: NatsTransportText.Utf8, cancellationToken: cancellationToken).ConfigureAwait(false))
            yield return ToDelivery(message, stream);
    }

    /// <summary>Runs the FetchAsync operation.</summary>
    public async IAsyncEnumerable<NatsJobDelivery> FetchAsync(
        string stream,
        string durable,
        int maxMessages,
        TimeSpan expires,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var consumer = await GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        // The server refuses a heartbeat longer than half the wait.
        var fetchOpts = new NatsJSFetchOpts { MaxMsgs = maxMessages, Expires = expires, IdleHeartbeat = expires / 2 < IdleHeartbeat ? expires / 2 : IdleHeartbeat };

        await foreach (var message in consumer.FetchAsync<string>(opts: fetchOpts, serializer: NatsTransportText.Utf8, cancellationToken: cancellationToken).ConfigureAwait(false))
            yield return ToDelivery(message, stream);
    }

    // The consumer wrapper only carries names for building pull requests, so it stays valid across
    // subscriber rebuilds (EnsureConsumerAsync recreates the durable if it was deleted server-side)
    // and is cached to avoid a consumer-INFO round trip per fetch. Only a SUCCESSFUL lookup is
    // cached, so a transient failure is not replayed forever.
    private readonly ConcurrentDictionary<(string Stream, string Durable), INatsJSConsumer> _consumers = new();

    private async ValueTask<INatsJSConsumer> GetConsumerAsync(string stream, string durable, CancellationToken cancellationToken)
    {
        if (_consumers.TryGetValue((stream, durable), out var cached))
            return cached;

        var consumer = await _jetStream.GetConsumerAsync(stream, durable, cancellationToken).ConfigureAwait(false);
        return _consumers.GetOrAdd((stream, durable), consumer);
    }

    private NatsJobDelivery ToDelivery(INatsJSMsg<string> message, string stream)
    {
        var numDelivered = (long)(message.Metadata?.NumDelivered ?? 1);
        var captured = message;

        var delivery = new NatsJobDelivery(
            captured.Subject,
            NatsTransportText.Unquote(captured.Data ?? string.Empty),
            FromHeaders(captured.Headers),
            numDelivered,
            () => captured.AckAsync(cancellationToken: CancellationToken.None),
            delay => captured.NakAsync(delay: delay, cancellationToken: CancellationToken.None),
            () => captured.AckTerminateAsync(cancellationToken: CancellationToken.None))
        {
            // Unlike the settlements above (deliberately uncancelable: a settlement decision
            // already taken must reach the server), a progress heartbeat is advisory — the
            // renewal loop's token cancels one that stalls, so the batch never waits on it.
            ProgressAsync = cancellationToken => captured.AckProgressAsync(cancellationToken: cancellationToken),
            StoredAs = captured.Metadata is { } metadata ? (metadata.Sequence.Stream, metadata.Timestamp) : null
        };
        if (captured.Error is not { } error)
            return delivery;

        // The error is not passed on: its text quotes the header line, and that may hold a credential.
        if (error is NatsDeserializeException { RawData: { } body })
        {
            return delivery with
            {
                Payload = Encoding.UTF8.GetString(body),
                DecodeError = new InvalidDataException($"The NATS client could not decode this message ({error.GetType().Name}).")
            };
        }

        // One malformed header line is enough: the client then gives the message without its body, and
        // keeps the header lines.
        return delivery with
        {
            Payload = error is NatsHeaderParseException { RawData: { } headerLines } ? Encoding.UTF8.GetString(headerLines) : string.Empty,
            DecodeError = new InvalidDataException(
                $"The NATS client could not decode this message ({error.GetType().Name}). One of its header lines is probably malformed: a header name is printable ASCII without spaces, and a colon follows it directly."),
            ReadStoredBodyAsync = cancellationToken => ReadStoredBodyAsync(stream, captured.Metadata?.Sequence.Stream ?? 0, cancellationToken)
        };
    }

    private Task<string> ReadStoredBodyAsync(string stream, ulong sequence, CancellationToken cancellationToken)
    {
        var request = $"{_jetStream.Opts?.Prefix ?? "$JS.API"}.STREAM.MSG.GET.{stream}";
        return _permissions is null ? ReadAsync(cancellationToken) : _permissions.CallAsync(request, ReadAsync, cancellationToken);

        async Task<string> ReadAsync(CancellationToken token)
        {
            var response = await _jetStream.JSRequestResponseAsync<StreamMsgGetRequest, StreamMsgGetResponse>(
                request, new StreamMsgGetRequest { Seq = sequence }, token).ConfigureAwait(false);
            return Encoding.UTF8.GetString(response.Message.Data.Span);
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

    /// <summary>Runs this background operation until cancellation is requested.</summary>
    public static Task<T> ExecuteAsync<T>(
        Func<CancellationToken, Task<T>> action,
        int maxAttempts,
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider = null)
        => AsyncResponseRetry.ExecuteAsync(action, IsTransient, maxAttempts, baseDelay, maxDelay, cancellationToken, timeProvider);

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

        return exception is NatsException or TimeoutException && exception is not OperationCanceledException;
    }

    /// <summary>
    /// Whether a publish failed because nobody answered it: a stream that is electing its leader, a lost
    /// connection. That passes. An answer is the stream's decision, and it decides the same a second later:
    /// it is full, say, with nobody to empty it. (Except that our own earlier attempt is still being stored.)
    /// </summary>
    public static bool IsUnanswered(Exception exception)
        => IsTransient(exception) && exception is not NatsJSApiException { Error.ErrCode: not DuplicateInProcessErrCode };

    /// <summary>Whether a publish was refused for its size, by the client (the server's limit) or by the stream (its own).</summary>
    public static bool IsTooLarge(Exception exception)
        => exception is NatsPayloadTooLargeException or NatsJSApiException { Error.ErrCode: MessageTooLargeErrCode };
}
