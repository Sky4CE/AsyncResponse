namespace AsyncResponse.Transports.NATS;

internal static class NatsTransportOptionsValidator
{
    /// <summary>Validates the supplied options.</summary>
    public static string Required(string? value, string name)
        => !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidOperationException($"{nameof(NatsAsyncResponseTransportOptions)}.{name} must be configured.");

    /// <summary>Validates the supplied options.</summary>
    public static void PositiveOrNull(long? value, string name)
    {
        if (value is <= 0)
            throw new InvalidOperationException($"{nameof(NatsAsyncResponseTransportOptions)}.{name} must be positive when set.");
    }

    private static void ValidateSubjectToken(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            return;

        if (value.IndexOfAny([' ', '\t', '*', '>', '\r', '\n']) >= 0)
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{name} '{value}' must not contain whitespace or the NATS wildcards '*'/'>'.");

        // Dots namespace a subject, but a leading, trailing or doubled '.' yields an EMPTY token
        // — a subject nats-server rejects with a non-fatal -ERR the failing call never sees
        // (NATS.Net only logs it and raises the connection's ServerError event), so the failure
        // would show up as silent NoResponders at runtime rather than here (channel-options
        // parity).
        if (value.StartsWith('.') || value.EndsWith('.') || value.Contains("..", StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{name} '{value}' must not begin or end with '.' or contain '..' (an empty NATS subject token).");
    }

    /// <summary>
    /// nats-server caps JetStream stream/consumer names at 255 characters (its subject-length
    /// default is far larger, but names derived from subjects share the cap). A longer value fails
    /// stream/consumer creation at first use — deep inside the subscriber retry loop as an opaque
    /// broker error retried forever — and derived stream names size a stack buffer from the
    /// subject, so the bound is enforced here as a named startup error.
    /// </summary>
    private const int NameLengthCap = 255;

    private static void EnsureNameLength(string? value, string name)
    {
        if (value is not null && value.Length > NameLengthCap)
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{name} resolves to {value.Length} characters; " +
                $"NATS limits subjects and JetStream stream/consumer names to {NameLengthCap} characters, " +
                "so longer values fail stream/consumer creation at first use instead of at startup.");
    }

    /// <summary>
    /// JetStream stream and consumer names are single tokens: no whitespace or control characters,
    /// no '.', '*' or '>' (subject syntax), and no '/' or '\' (nats-server stores each one as a
    /// directory). NATS.Net or the server rejects such a name only at first use, inside the
    /// subscriber retry loop, where it is retried forever as an opaque failure. Derived stream
    /// names are sanitized already; this guards the explicitly configured ones. A blank value is
    /// not configured: the schema derives the stream name from the subject instead (the same
    /// IsNullOrWhiteSpace test <see cref="NatsTransportSubjectSchema"/> applies).
    /// </summary>
    private static void EnsureJetStreamName(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            return;

        foreach (var c in value)
        {
            if (char.IsWhiteSpace(c) || char.IsControl(c) || c is '.' or '*' or '>' or '/' or '\\')
                throw new InvalidOperationException(
                    $"{nameof(NatsAsyncResponseTransportOptions)}.{name} '{value}' is not a valid JetStream name: " +
                    "it must not contain whitespace, control characters, '.', '*', '>', '/' or '\\'.");
        }
    }

    /// <summary>
    /// A NATS header name is printable ASCII without ':' — NATS.Net refuses anything else on every
    /// publish that carries the header, and the publish retry would take that for a failure that
    /// passes.
    /// </summary>
    private static void EnsureHeaderName(string value, string name)
    {
        foreach (var c in value)
        {
            if (c is < '!' or > '~' or ':')
                throw new InvalidOperationException(
                    $"{nameof(NatsAsyncResponseTransportOptions)}.{name} '{value}' is not a valid NATS header name: " +
                    "use printable ASCII characters other than ':' (no spaces).");
        }
    }

    /// <summary>
    /// The correlation id is written into the same header set as the JetStream publish directives.
    /// Named Nats-Msg-Id it replaces the per-publish dedup GUID (a second job of one correlation id
    /// inside the duplicate window is then acknowledged as a duplicate and silently dropped); named
    /// Nats-Expected-*, Nats-Rollup, Nats-TTL, Nats-Incr, Nats-Schedule* or Nats-Batch-* it turns
    /// every publish into a broker directive the stream may reject. Other Nats-* names are left alone:
    /// the server ignores headers it does not recognise, so such a setting works today.
    /// </summary>
    private static void EnsureNotReservedPublishHeader(string value, string name)
    {
        if (value.Equals("Nats-Msg-Id", StringComparison.OrdinalIgnoreCase)
            || value.Equals("Nats-Rollup", StringComparison.OrdinalIgnoreCase)
            || value.Equals("Nats-TTL", StringComparison.OrdinalIgnoreCase)
            || value.Equals("Nats-Incr", StringComparison.OrdinalIgnoreCase)
            || value.StartsWith("Nats-Expected-", StringComparison.OrdinalIgnoreCase)
            || value.StartsWith("Nats-Schedule", StringComparison.OrdinalIgnoreCase)
            || value.StartsWith("Nats-Batch-", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{name} '{value}' is a reserved JetStream publish header; " +
                "choose another header name for the correlation id.");
    }

    private static void EnsureDistinct(string left, string right, string kind, string leftName, string rightName)
    {
        if (StringComparer.Ordinal.Equals(left, right))
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{leftName} and " +
                $"{nameof(NatsAsyncResponseTransportOptions)}.{rightName} must resolve to distinct {kind}s " +
                $"(both resolve to '{left}') so worker, response, and dead-letter traffic do not consume each other's messages.");
    }

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateCommon(NatsAsyncResponseTransportOptions options)
    {
        _ = Required(options.SubjectPrefix, nameof(options.SubjectPrefix));
        _ = Required(options.WorkerConsumer, nameof(options.WorkerConsumer));
        _ = Required(options.ResponseConsumer, nameof(options.ResponseConsumer));
        _ = Required(options.CorrelationIdHeader, nameof(options.CorrelationIdHeader));
        _ = Required(options.DefaultReplyTargetName, nameof(options.DefaultReplyTargetName));

        EnsureHeaderName(options.CorrelationIdHeader, nameof(options.CorrelationIdHeader));
        EnsureNotReservedPublishHeader(options.CorrelationIdHeader, nameof(options.CorrelationIdHeader));
        EnsureJetStreamName(options.WorkerStream, nameof(options.WorkerStream));
        EnsureJetStreamName(options.ResponseStream, nameof(options.ResponseStream));
        EnsureJetStreamName(options.DeadLetterStream, nameof(options.DeadLetterStream));
        EnsureJetStreamName(options.WorkerConsumer, nameof(options.WorkerConsumer));
        EnsureJetStreamName(options.ResponseConsumer, nameof(options.ResponseConsumer));

        // A subject prefix becomes leading tokens of every transport subject; it must not contain
        // whitespace, the NATS subject wildcards, or an empty token.
        ValidateSubjectToken(options.SubjectPrefix, nameof(options.SubjectPrefix));

        // An explicitly configured subject must satisfy the same token rules as the prefix-derived
        // defaults: whitespace or a wildcard fails stream/consumer creation at first use — deep
        // inside the subscriber retry loop as an opaque broker error retried forever — instead of
        // as a named startup error here.
        ValidateSubjectToken(options.WorkerSubject, nameof(options.WorkerSubject));
        ValidateSubjectToken(options.ResponseSubject, nameof(options.ResponseSubject));
        ValidateSubjectToken(options.DeadLetterSubject, nameof(options.DeadLetterSubject));

        // Length caps must run BEFORE the schema below resolves anything: stream defaulting sizes
        // a stack buffer from the subject, so the raw inputs are bounded before code derives from
        // them.
        EnsureNameLength(options.SubjectPrefix, nameof(options.SubjectPrefix));
        EnsureNameLength(options.WorkerSubject, nameof(options.WorkerSubject));
        EnsureNameLength(options.ResponseSubject, nameof(options.ResponseSubject));
        EnsureNameLength(options.DeadLetterSubject, nameof(options.DeadLetterSubject));
        EnsureNameLength(options.WorkerStream, nameof(options.WorkerStream));
        EnsureNameLength(options.ResponseStream, nameof(options.ResponseStream));
        EnsureNameLength(options.DeadLetterStream, nameof(options.DeadLetterStream));
        EnsureNameLength(options.WorkerConsumer, nameof(options.WorkerConsumer));
        EnsureNameLength(options.ResponseConsumer, nameof(options.ResponseConsumer));

        // Worker, response, and dead-letter traffic must never share a subject or a stream. A
        // consumer that already exists may have no subject filter, and a shared stream then feeds
        // every role every message (and a dead-letter republish landing back in the worker stream
        // loops poison forever). Compare the RESOLVED names, as the Redis sibling does: stream
        // defaulting sanitizes every non-[A-Za-z0-9-_] char to '_', so even distinct subjects
        // ('a.b' vs 'a_b') can collide on one stream — which captures the subject of whichever role
        // created it, and is refused by the other at every attempt.
        var schema = new NatsTransportSubjectSchema(options);

        // Re-check the RESOLVED names: a prefix inside the cap can still derive an over-cap
        // subject/stream once the role suffix is appended.
        EnsureNameLength(schema.WorkerSubject, nameof(options.WorkerSubject));
        EnsureNameLength(schema.ResponseSubject, nameof(options.ResponseSubject));
        EnsureNameLength(schema.DeadLetterSubject, nameof(options.DeadLetterSubject));
        EnsureNameLength(schema.WorkerStream, nameof(options.WorkerStream));
        EnsureNameLength(schema.ResponseStream, nameof(options.ResponseStream));
        EnsureNameLength(schema.DeadLetterStream, nameof(options.DeadLetterStream));

        EnsureDistinct(schema.WorkerSubject, schema.ResponseSubject, "subject", nameof(options.WorkerSubject), nameof(options.ResponseSubject));
        EnsureDistinct(schema.WorkerSubject, schema.DeadLetterSubject, "subject", nameof(options.WorkerSubject), nameof(options.DeadLetterSubject));
        EnsureDistinct(schema.ResponseSubject, schema.DeadLetterSubject, "subject", nameof(options.ResponseSubject), nameof(options.DeadLetterSubject));
        EnsureDistinct(schema.WorkerStream, schema.ResponseStream, "stream", nameof(options.WorkerStream), nameof(options.ResponseStream));
        EnsureDistinct(schema.WorkerStream, schema.DeadLetterStream, "stream", nameof(options.WorkerStream), nameof(options.DeadLetterStream));
        EnsureDistinct(schema.ResponseStream, schema.DeadLetterStream, "stream", nameof(options.ResponseStream), nameof(options.DeadLetterStream));

        // AckWait is a server-side JetStream consumer deadline carried as nanoseconds on the wire,
        // but it ALSO arms the in-process ack-extension heartbeat's Task.Delay at one third of its
        // value, so its real sink is the timer ceiling. Under the persistence bound a legal
        // multi-month value would pass validation and then kill every batch with
        // ArgumentOutOfRangeException from the heartbeat's delay. The retry delays arm in-process
        // Task.Delay timers too (timer ceiling).
        AsyncResponseChannelOptions.EnsureTimerBacked(options.AckWait, nameof(NatsAsyncResponseTransportOptions), nameof(options.AckWait));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishRetryBaseDelay, nameof(NatsAsyncResponseTransportOptions), nameof(options.PublishRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishRetryMaxDelay, nameof(NatsAsyncResponseTransportOptions), nameof(options.PublishRetryMaxDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.SubscriberRetryBaseDelay, nameof(NatsAsyncResponseTransportOptions), nameof(options.SubscriberRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.SubscriberRetryMaxDelay, nameof(NatsAsyncResponseTransportOptions), nameof(options.SubscriberRetryMaxDelay));
        PositiveOrNull(options.StreamMaxMessages, nameof(options.StreamMaxMessages));
        PositiveOrNull(options.DeadLetterStreamMaxMessages, nameof(options.DeadLetterStreamMaxMessages));

        // nats-server rejects num_replicas outside 1..5 when the stream is created — at first use,
        // inside the subscriber retry loop as an opaque broker error retried forever — so the
        // bound is a named startup error here.
        if (options.StreamReplicas is < 1 or > 5)
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(options.StreamReplicas)} must be between 1 and 5 (JetStream's replica limit); it is {options.StreamReplicas}.");

        if (options.PublishMaxAttempts <= 0)
            throw new InvalidOperationException($"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(options.PublishMaxAttempts)} must be positive.");

        if (options.PublishRetryBaseDelay > options.PublishRetryMaxDelay)
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(options.PublishRetryBaseDelay)} cannot exceed " +
                $"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(options.PublishRetryMaxDelay)}.");

        if (options.SubscriberRetryBaseDelay > options.SubscriberRetryMaxDelay)
            throw new InvalidOperationException(
                $"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(options.SubscriberRetryBaseDelay)} cannot exceed " +
                $"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(options.SubscriberRetryMaxDelay)}.");
    }

    /// <summary>Validates the supplied subscriber options together with the transport-wide shutdown budget.</summary>
    public static void ValidateSubscriber(
        NatsAsyncResponseTransportOptions transportOptions,
        NatsSubscriberOptions subscriber,
        string role)
    {
        ValidateSubscriber(subscriber, role);

        if (subscriber.AckMode is not NatsAckMode.AckAfterEnqueue)
            return;

        // NATS subscribers spend only the background drain at shutdown; the consume loop stops
        // with the host token and the connection teardown is not separately bounded. The worker
        // and response subscribers are two hosted services, and the host stops them ONE AFTER THE
        // OTHER (HostOptions.ServicesStopConcurrently defaults to false) inside one shutdown
        // budget, so with both roles in early ACK their drains are summed. Validated alone, two
        // 20 s drains would pass against 30 s, and the second one would be cut off with its
        // already-ACKed jobs still queued.
        var drain = ($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.BackgroundDrainTimeout)} ({role})", subscriber.BackgroundDrainTimeout);
        var (other, otherRole) = role switch
        {
            nameof(NatsSubscriberRole.Worker) => (transportOptions.ResponseSubscriber, nameof(NatsSubscriberRole.ResponseIngress)),
            nameof(NatsSubscriberRole.ResponseIngress) => (transportOptions.WorkerSubscriber, nameof(NatsSubscriberRole.Worker)),
            _ => (null, null)
        };

        (string, TimeSpan)[] components;
        if (other is { AckMode: NatsAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriber))
        {
            // Validated first so the sum below only ever adds timer-backed values.
            ValidateSubscriber(other, otherRole!);
            components = [drain, ($"{nameof(NatsSubscriberOptions)}.{nameof(other.BackgroundDrainTimeout)} ({otherRole})", other.BackgroundDrainTimeout)];
        }
        else
        {
            components = [drain];
        }

        ShutdownBudgetValidator.Validate(
            "NATS",
            $"{nameof(NatsAsyncResponseTransportOptions)}.{nameof(transportOptions.HostShutdownTimeout)}",
            transportOptions.HostShutdownTimeout,
            components);
    }

    private static readonly TimeSpan LongestSettlementAtStop = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ShortestSettlementAtStop = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long a stop waits for settlements that get no answer. In early ACK the time is a part of the drain
    /// budget that <see cref="ValidateSubscriber(NatsAsyncResponseTransportOptions, NatsSubscriberOptions, string)"/>
    /// counts. Otherwise it is what the other subscriber's drain leaves of the host's budget: that drain reports jobs
    /// that exist nowhere else any more, while an unsettled message comes back.
    /// </summary>
    public static TimeSpan SettlementTimeAtStop(NatsAsyncResponseTransportOptions transportOptions, NatsSubscriberOptions subscriber)
    {
        var time = LongestSettlementAtStop;
        if (subscriber.AckMode is NatsAckMode.AckAfterEnqueue)
        {
            var quarter = subscriber.BackgroundDrainTimeout / 4;
            return quarter < time ? quarter : time;
        }

        var other = ReferenceEquals(subscriber, transportOptions.WorkerSubscriber) ? transportOptions.ResponseSubscriber : transportOptions.WorkerSubscriber;
        if (other.AckMode is NatsAckMode.AckAfterEnqueue && transportOptions.HostShutdownTimeout - other.BackgroundDrainTimeout is { } left && left < time)
            time = left;
        return time > ShortestSettlementAtStop ? time : ShortestSettlementAtStop;
    }

    /// <summary>
    /// The most messages that a subscriber may work on, or ask for, at once. The client makes room for twice as many as a
    /// fetch asks for, and that is a number of 32 bits: <c>int.MaxValue</c>, the usual way to say "no limit", would fail
    /// every fetch with an error that names no setting.
    /// </summary>
    private const int MostAtOnce = 1_000_000;

    private static void EnsureAtMostAtOnce(int value, string name, string role)
    {
        if (value > MostAtOnce)
            throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{name} ({role}) cannot exceed {MostAtOnce}; it is {value}.");
    }

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateSubscriber(NatsSubscriberOptions subscriber, string role)
    {
        if (subscriber.MaxConcurrency < 1)
            throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.MaxConcurrency)} ({role}) must be positive.");
        EnsureAtMostAtOnce(subscriber.MaxConcurrency, nameof(subscriber.MaxConcurrency), role);

        if (subscriber.MaxWaitingJobs < 0)
            throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.MaxWaitingJobs)} ({role}) cannot be negative.");

        if (subscriber.BatchSize <= 0)
            throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.BatchSize)} ({role}) must be positive.");
        EnsureAtMostAtOnce(subscriber.BatchSize, nameof(subscriber.BatchSize), role);

        if (subscriber.MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.MaxDeliveryAttempts)} ({role}) cannot be negative.");

        // The NAK redelivery delay rides the wire as nanoseconds and is honored server-side —
        // persistence bound, not the (smaller) in-process timer ceiling.
        AsyncResponseChannelOptions.EnsurePersistedTtl(subscriber.RedeliveryDelay, nameof(NatsSubscriberOptions), $"{nameof(subscriber.RedeliveryDelay)} ({role})");

        switch (subscriber.AckMode)
        {
            case NatsAckMode.AckAfterHandlerCompletes:
                return;

            case NatsAckMode.AckAfterEnqueue:
                if (subscriber.BackgroundWorkerCount <= 0)
                    throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.BackgroundWorkerCount)} ({role}) must be positive for AckAfterEnqueue.");
                EnsureAtMostAtOnce(subscriber.BackgroundWorkerCount, nameof(subscriber.BackgroundWorkerCount), role);
                if (subscriber.BackgroundQueueCapacity <= 0)
                    throw new InvalidOperationException($"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.BackgroundQueueCapacity)} ({role}) must be positive for AckAfterEnqueue.");
                AsyncResponseChannelOptions.EnsureTimerBacked(subscriber.BackgroundDrainTimeout, nameof(NatsSubscriberOptions), $"{nameof(subscriber.BackgroundDrainTimeout)} ({role})");
                return;

            default:
                throw new InvalidOperationException(
                    $"{nameof(NatsSubscriberOptions)}.{nameof(subscriber.AckMode)} ({role}) has unsupported value '{subscriber.AckMode}'.");
        }
    }
}
