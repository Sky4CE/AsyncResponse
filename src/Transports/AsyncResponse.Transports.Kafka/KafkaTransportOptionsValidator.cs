namespace AsyncResponse.Transports.Kafka;

internal static class KafkaTransportOptionsValidator
{
    /// <summary>Validates the supplied options.</summary>
    public static string Required(string? value, string name)
        => !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidOperationException($"{nameof(KafkaAsyncResponseTransportOptions)}.{name} must be configured.");

    /// <summary>
    /// librdkafka's allowed range for its interval settings (<c>auto.commit.interval.ms</c>,
    /// <c>max.poll.interval.ms</c>) tops out at 86,400,000 ms; a larger value fails consumer
    /// CONSTRUCTION inside the subscriber loop, not validation.
    /// </summary>
    private static readonly TimeSpan MaxLibrdkafkaInterval = TimeSpan.FromDays(1);

    /// <summary>A waiting flow goes round at half of its topic's retention at the latest, so a shorter one would keep it going round.</summary>
    private static readonly TimeSpan ShortestRetention = TimeSpan.FromSeconds(1);

    /// <summary>Validates a subscriber's <c>max.poll.interval.ms</c> against the librdkafka range.</summary>
    internal static void EnsureMaxPollInterval(TimeSpan value, string optionsName, string name)
    {
        if (value <= TimeSpan.Zero || value > MaxLibrdkafkaInterval)
            throw new InvalidOperationException(
                $"{optionsName}.{name} must be positive and at most 1 day " +
                "(the librdkafka max.poll.interval.ms range; larger values fail consumer construction).");
    }

    /// <summary>librdkafka's <c>session.timeout.ms</c> default (since 1.9, KIP-735).</summary>
    internal const int DefaultSessionTimeoutMs = 45_000;

    /// <summary>
    /// Checks the consumer configuration the subscriber will build (package defaults, then
    /// <see cref="KafkaAsyncResponseTransportOptions.ConfigureConsumer"/>) for a rule librdkafka
    /// enforces only when the consumer is constructed: under the classic group protocol,
    /// <c>max.poll.interval.ms</c> must be at least <c>session.timeout.ms</c>. Construction happens
    /// inside the supervised subscriber loop, so without this check the host would start and every attempt
    /// fail, with nothing consumed. Also for the settings the client accepts and this transport cannot run
    /// with (<see cref="EnsureOffsetsAreCommitted"/>, <see cref="EnsureEveryMessageIsReceived"/>).
    /// </summary>
    internal static void EnsureConsumerConfigAccepted(KafkaAsyncResponseTransportOptions options, KafkaSubscriberRole role)
    {
        var config = KafkaConsumerClientFactory.BuildConfig(options, role);
        EnsureOffsetsAreCommitted(config);
        EnsureEveryMessageIsReceived(config, options, role);
        if (config.GroupProtocol is Confluent.Kafka.GroupProtocol.Consumer)
            return; // KIP-848: the session timeout is broker-side, and librdkafka skips this check.

        var sessionTimeoutMs = config.SessionTimeoutMs ?? DefaultSessionTimeoutMs;
        if (config.MaxPollIntervalMs is { } maxPollIntervalMs && maxPollIntervalMs < sessionTimeoutMs)
        {
            var optionPath = role is KafkaSubscriberRole.Worker
                ? $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.WorkerSubscriber)}"
                : $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ResponseSubscriber)}";
            throw new InvalidOperationException(
                $"{optionPath}.{nameof(KafkaSubscriberOptions.MaxPollInterval)} resolves to max.poll.interval.ms = {maxPollIntervalMs}, below " +
                $"session.timeout.ms = {sessionTimeoutMs}{(config.SessionTimeoutMs is null ? " (the librdkafka default)" : string.Empty)}; librdkafka " +
                "refuses to build such a consumer, so the subscriber could never start. Raise MaxPollInterval, or lower " +
                $"SessionTimeoutMs through {nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer)}.");
        }
    }

    /// <summary>
    /// Refuses the consumer settings that break the transport's offsets without any error: it stores the
    /// offset of a message once the message is settled, and leaves the commits to the client.
    /// </summary>
    private static void EnsureOffsetsAreCommitted(Confluent.Kafka.ConsumerConfig config)
    {
        if (IsOff(config.Get("enable.auto.commit")))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer),
                "enable.auto.commit = false",
                "the transport leaves every commit to the client, so nothing would ever be committed and each restart or rebalance would consume the whole topic again. " +
                $"To commit less often, raise {nameof(KafkaAsyncResponseTransportOptions.OffsetCommitInterval)}");
        }

        if (config.Get("auto.commit.interval.ms") is { } interval && int.TryParse(interval, out var milliseconds) && milliseconds == 0)
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer),
                "auto.commit.interval.ms = 0",
                "that switches the client's periodic commit off, so a crash would run everything since the last rebalance again. " +
                $"Set {nameof(KafkaAsyncResponseTransportOptions.OffsetCommitInterval)} instead");
        }

        // The client's own default is on.
        if (!IsOff(config.Get("enable.auto.offset.store")))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer),
                "enable.auto.offset.store = true (the client's default, when it is cleared)",
                "a message would then be committed as soon as it is handed out, so a crash would lose the one being handled, and the client would refuse the transport's own offsets. " +
                "Leave it at false");
        }
    }

    /// <summary>
    /// Refuses the consumer settings under which messages are skipped, lost or multiplied without any error. The
    /// values are the client's own spellings; it reads those of <c>auto.offset.reset</c> in any case.
    /// </summary>
    private static void EnsureEveryMessageIsReceived(
        Confluent.Kafka.ConsumerConfig config,
        KafkaAsyncResponseTransportOptions options,
        KafkaSubscriberRole role)
    {
        var (group, groupOption) = role is KafkaSubscriberRole.Worker
            ? (options.WorkerConsumerGroup, nameof(KafkaAsyncResponseTransportOptions.WorkerConsumerGroup))
            : (options.ResponseConsumerGroup, nameof(KafkaAsyncResponseTransportOptions.ResponseConsumerGroup));
        if (!StringComparer.Ordinal.Equals(config.GroupId, group))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer),
                $"group.id = {config.GroupId ?? "nothing"}",
                "it marks the responses that it puts back with the configured group, so two deployments that differ only here would put back each other's copies, twice as many every time. " +
                $"Set {groupOption} instead");
        }

        // The client's own default is the end of the partition.
        var reset = config.Get("auto.offset.reset");
        if (reset?.ToLowerInvariant() is not ("earliest" or "smallest" or "beginning"))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer),
                $"auto.offset.reset = {reset ?? "nothing (the client's default is latest)"}",
                "a partition of which the group has committed nothing yet would not be read from its beginning after a rebalance, so the messages in it that are not finished would be skipped. " +
                "Leave it at earliest");
        }

        if (config.Get("dotnet.consumer.consume.result.fields") is { } fields
            && fields != "all"
            && fields.Split(',', StringSplitOptions.TrimEntries) is var received
            && !(received.Contains("topic") && received.Contains("headers")))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer),
                $"dotnet.consumer.consume.result.fields = {fields}",
                "it needs the topic of a message to commit it, and the headers to route a response. " +
                "Name both, or leave the setting alone");
        }
    }

    /// <summary>
    /// Checks the producer configuration at startup. A <see cref="KafkaAsyncResponseTransportOptions.ConfigureProducer"/>
    /// that throws is not reported here: it may only fail for now (a secret store that is not up yet), and
    /// the first publish calls it again and does report it.
    /// </summary>
    internal static void EnsureProducerConfigAccepted(KafkaAsyncResponseTransportOptions options)
    {
        Confluent.Kafka.ProducerConfig config;
        try
        {
            config = KafkaProducerClientAdapter.BuildConfig(options);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return;
        }

        EnsureProducerConfigAccepted(config);
    }

    /// <summary>
    /// Refuses the producer settings under which a publish succeeds, or never ends, without the brokers'
    /// confirmation. The transport stores a failed message's offset once its dead-letter copy is written,
    /// so an unconfirmed copy that is lost takes the message with it.
    /// </summary>
    internal static void EnsureProducerConfigAccepted(Confluent.Kafka.ProducerConfig config)
    {
        if (IsOff(config.Get("dotnet.producer.enable.delivery.reports")))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer),
                "dotnet.producer.enable.delivery.reports = false",
                "every publish, and every dead-letter copy, would then count as written before any broker has it");
        }

        if (IsOff(config.Get("dotnet.producer.enable.background.poll")))
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer),
                "dotnet.producer.enable.background.poll = false",
                "nothing would then receive the brokers' answers, and every publish would wait for ever");
        }

        // Two names of one setting. The package sets "acks", so the other one can only come from the
        // hook, and the client takes the one that was set last.
        var acks = config.Get("request.required.acks") is null ? "acks" : "request.required.acks";
        if (config.Get(acks) is "0")
        {
            throw Refused(
                nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer),
                $"{acks} = 0",
                "the brokers would then not answer, and every publish, and every dead-letter copy, would count as written although it may be lost");
        }
    }

    /// <summary>
    /// The client refuses to be built with the settings of this application. Only that tells of settings that exclude each
    /// other, credentials that are missing and certificate files that are not there.
    /// </summary>
    internal static InvalidOperationException NoClientCanBeBuilt(string client, string hook, Exception refusal)
        => new(
            $"No Kafka {client} can be built with the settings of this application ({nameof(KafkaAsyncResponseTransportOptions)}, " +
            $"{nameof(KafkaAsyncResponseTransportOptions)}.{hook}): {refusal.Message}",
            refusal);

    private static InvalidOperationException Refused(string hook, string setting, string consequence)
        => new($"{nameof(KafkaAsyncResponseTransportOptions)}.{hook} sets {setting}, which this transport cannot run with: {consequence}.");

    /// <summary>A boolean client setting that is off, in any of the spellings librdkafka reads.</summary>
    private static bool IsOff(string? value)
        => value is not null
            && (value.Equals("false", StringComparison.OrdinalIgnoreCase) || value.Equals("f", StringComparison.OrdinalIgnoreCase) || value == "0");

    /// <summary>
    /// The Kafka client passes timeouts to librdkafka as 32-bit millisecond values
    /// (<c>Flush(TimeSpan)</c>, <c>Consume(TimeSpan)</c>, admin request timeouts); anything above
    /// int.MaxValue ms (~24.8 days) overflows there mid-operation.
    /// </summary>
    internal static void EnsureIntMilliseconds(TimeSpan value, string optionsName, string name)
    {
        if (value <= TimeSpan.Zero || value.TotalMilliseconds > int.MaxValue)
            throw new InvalidOperationException(
                $"{optionsName}.{name} must be positive and at most {TimeSpan.FromMilliseconds(int.MaxValue).TotalDays:0.#} days " +
                "(the Kafka client passes it to librdkafka as a 32-bit millisecond value).");
    }

    private static void EnsureDeadLetterNotLive(string deadLetterTopic, KafkaTransportTopicSchema topics)
    {
        if (StringComparer.Ordinal.Equals(deadLetterTopic, topics.WorkerTopic) ||
            StringComparer.Ordinal.Equals(deadLetterTopic, topics.ResponseTopic))
        {
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.DeadLetterTopic)} resolves to " +
                $"'{deadLetterTopic}', which is a live transport topic; dead-lettered messages republished into a consumed topic " +
                "are re-consumed instead of parked.");
        }
    }

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateCommon(KafkaAsyncResponseTransportOptions options)
    {
        _ = Required(options.BootstrapServers, nameof(options.BootstrapServers));
        _ = Required(options.TopicPrefix, nameof(options.TopicPrefix));
        _ = Required(options.WorkerConsumerGroup, nameof(options.WorkerConsumerGroup));
        _ = Required(options.ResponseConsumerGroup, nameof(options.ResponseConsumerGroup));
        _ = Required(options.CorrelationIdHeader, nameof(options.CorrelationIdHeader));
        _ = Required(options.DefaultReplyTargetName, nameof(options.DefaultReplyTargetName));

        if (options.DeadLetterEnabled && string.IsNullOrWhiteSpace(options.DeadLetterTopic))
            _ = Required(options.DeadLetterTopicSuffix, nameof(options.DeadLetterTopicSuffix));

        // Worker and response subscribers run distinct consumer groups, so a shared topic feeds
        // every message to BOTH: job envelopes complete real waiters through the response ingress
        // (the correlation-id header is stamped and trusted) while responses churn through the
        // worker dispatcher into the dead-letter topic. Compare the RESOLVED names, as the
        // queue-based siblings do, so an explicit value colliding with the other role's derived
        // default is caught too.
        var topics = new KafkaTransportTopicSchema(options);
        if (StringComparer.Ordinal.Equals(topics.WorkerTopic, topics.ResponseTopic))
        {
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.WorkerTopic)} and " +
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.ResponseTopic)} must resolve to distinct topics " +
                $"(both resolve to '{topics.WorkerTopic}') so worker and response subscribers do not consume each other's messages.");
        }

        if (options.DeadLetterEnabled)
        {
            // A dead-letter topic aimed at a LIVE transport topic re-feeds poison to a subscriber:
            // its own source topic loops the message forever, the other role's topic cross-routes
            // it. Derived names ({source}{suffix}) cannot collide with their source, but an
            // explicit DeadLetterTopic can.
            EnsureDeadLetterNotLive(topics.DeadLetterTopicFor(topics.WorkerTopic), topics);
            EnsureDeadLetterNotLive(topics.DeadLetterTopicFor(topics.ResponseTopic), topics);
        }

        if (options.WorkerTopicRetention is { } retention && retention < ShortestRetention)
        {
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.WorkerTopicRetention)} must be at least {ShortestRetention.TotalSeconds:0} second, " +
                "or null for a topic that deletes nothing by age (retention.ms = -1).");
        }

        if (options.FormerResponseConsumerGroups is null || options.FormerResponseConsumerGroups.Any(string.IsNullOrWhiteSpace))
        {
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.FormerResponseConsumerGroups)} must not contain a blank name; leave it empty when the group has always had its present name.");
        }

        if (options.OffsetCommitInterval <= TimeSpan.Zero || options.OffsetCommitInterval > MaxLibrdkafkaInterval)
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.OffsetCommitInterval)} must be positive and at most 1 day " +
                "(the librdkafka auto.commit.interval.ms range; larger values fail consumer construction).");
        EnsureIntMilliseconds(options.OperationTimeout, nameof(KafkaAsyncResponseTransportOptions), nameof(options.OperationTimeout));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishRetryBaseDelay, nameof(KafkaAsyncResponseTransportOptions), nameof(options.PublishRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishRetryMaxDelay, nameof(KafkaAsyncResponseTransportOptions), nameof(options.PublishRetryMaxDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.SubscriberRetryBaseDelay, nameof(KafkaAsyncResponseTransportOptions), nameof(options.SubscriberRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.SubscriberRetryMaxDelay, nameof(KafkaAsyncResponseTransportOptions), nameof(options.SubscriberRetryMaxDelay));

        if (options.PublishMaxAttempts <= 0)
            throw new InvalidOperationException($"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.PublishMaxAttempts)} must be positive.");

        if (options.PublishRetryBaseDelay > options.PublishRetryMaxDelay)
        {
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.PublishRetryBaseDelay)} cannot exceed " +
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.PublishRetryMaxDelay)}.");
        }

        if (options.SubscriberRetryBaseDelay > options.SubscriberRetryMaxDelay)
        {
            throw new InvalidOperationException(
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.SubscriberRetryBaseDelay)} cannot exceed " +
                $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.SubscriberRetryMaxDelay)}.");
        }

        if (options.TopicNumPartitions is not -1 and <= 0)
            throw new InvalidOperationException($"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.TopicNumPartitions)} must be positive or -1 (broker default).");

        if (options.TopicReplicationFactor is not (-1) and <= 0)
            throw new InvalidOperationException($"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.TopicReplicationFactor)} must be positive or -1 (broker default).");

        if (options.HostShutdownTimeout is { } hostShutdownTimeout && hostShutdownTimeout <= TimeSpan.Zero)
            throw new InvalidOperationException($"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(options.HostShutdownTimeout)} must be positive when set.");
    }
}
