using Confluent.Kafka;

namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// Options for the Apache Kafka AsyncResponse transport. Built on classic consumer groups: manual
/// offset management, in-process bounded retries (offsets cannot NACK a single message), and
/// dead-letter topics. Ordering is per partition, so a slow message delays the ones behind it in its
/// partition (head-of-line blocking), and <see cref="TopicNumPartitions"/> is the most messages a
/// consumer group handles at once. One replica handles short ones one at a time: see
/// <see cref="KafkaSubscriberOptions.DetachHandlerAfter"/>.
/// </summary>
public sealed class KafkaAsyncResponseTransportOptions
{
    public const string TransportName = "kafka";

    /// <summary>
    /// Comma-separated Kafka bootstrap servers (for example <c>broker-1:9092,broker-2:9092</c>).
    /// Required.
    /// </summary>
    public string? BootstrapServers { get; set; }

    /// <summary>
    /// Optional Kafka <c>client.id</c> applied to the producer, consumers, and admin client. When
    /// null, the package generates a stable process-local id containing machine name and process id.
    /// </summary>
    public string? ClientId { get; set; }

    /// <summary>
    /// Prefix used when a topic name is not explicitly configured. The default worker topic is
    /// <c>{TopicPrefix}.transport.worker</c> and the default response topic is
    /// <c>{TopicPrefix}.transport.response</c>. Use a unique prefix per app/environment when several
    /// deployments share one cluster — and unique <see cref="WorkerConsumerGroup"/>/<see cref="ResponseConsumerGroup"/>
    /// values too: the groups are NOT derived from the prefix, so deployments that change only the prefix
    /// still share both groups, and every member change in one of them (a deploy, a scale event, a crash)
    /// rebalances — revokes the partitions of — every consumer of the others.
    /// </summary>
    public string TopicPrefix { get; set; } = "asyncresponse";

    /// <summary>
    /// Kafka topic used by <see cref="KafkaWorkerTransport"/> to publish worker jobs. When null,
    /// <see cref="TopicPrefix"/> determines the topic name.
    /// </summary>
    public string? WorkerTopic { get; set; }

    /// <summary>
    /// How long the worker topic keeps a record, mirrored here: the topic's <c>retention.ms</c>. Kafka deletes a record
    /// at that age whether it has been handled or not. So a durable flow must not wait for longer than that under one
    /// wake-up. The wake-up would be gone when the process dies, and with it the jobs behind it in its partition. The
    /// value is advertised through <see cref="IWorkerTransportInFlightLimit.MaxInFlightDuration"/>, and the flow goes on
    /// waiting under a fresh wake-up in time. With <see cref="CreateTopics"/> the worker topic is created with this value.
    /// For a topic that exists already, set it to the topic's own value or less. The worker subscriber warns at its start
    /// when the topic keeps its records for a shorter time, if it may read the topic's configuration, and then goes by
    /// the topic. At least one second; <c>null</c> for a topic that deletes nothing by age. Default: <c>7 days</c>, the
    /// broker's own default.
    /// </summary>
    public TimeSpan? WorkerTopicRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Consumer group used by the hosted worker subscriber. A fixed default, not derived from
    /// <see cref="TopicPrefix"/>: give each deployment sharing a cluster its own group, or a member
    /// change in any of them rebalances the consumers of all. Choose it before the first start: a group that has
    /// committed nothing yet reads the topic from its beginning, so changing the name later runs every job again
    /// that the topic still holds, unless the old group's offsets are copied to the new one first.
    /// </summary>
    public string WorkerConsumerGroup { get; set; } = "asyncresponse-workers";

    /// <summary>Worker topic handling options.</summary>
    public KafkaSubscriberOptions WorkerSubscriber { get; } = new();

    /// <summary>
    /// Kafka topic remote systems can produce response payloads to. The hosted response-ingress
    /// subscriber reads this topic and forwards payloads into <see cref="IAsyncResponseIngress"/>.
    /// When null, <see cref="TopicPrefix"/> determines the topic name.
    /// </summary>
    public string? ResponseTopic { get; set; }

    /// <summary>
    /// Consumer group used by the hosted response-ingress subscriber. A fixed default, not derived
    /// from <see cref="TopicPrefix"/>: give each deployment sharing a cluster its own group, or a
    /// member change in any of them rebalances the consumers of all. Changing the name later handles every
    /// response again that the topic still holds (see <see cref="WorkerConsumerGroup"/>).
    /// </summary>
    public string ResponseConsumerGroup { get; set; } = "asyncresponse-responses";

    /// <summary>
    /// The names <see cref="ResponseConsumerGroup"/> has had before. A response that its channel refuses goes to the end of
    /// its partition as a copy for the group that has read it, and every other group skips that copy. So after a change of
    /// the name a copy that the group has left under its old name would be skipped, although nothing else is left of
    /// that response. The copies for a group named here are handled like the group's own. Name only groups that do not
    /// run any more: two groups that handle each other's copies both handle those responses. Default: none.
    /// </summary>
    public string[] FormerResponseConsumerGroups { get; set; } = [];

    /// <summary>Response topic handling options.</summary>
    public KafkaSubscriberOptions ResponseSubscriber { get; } = new();

    /// <summary>
    /// Creates the worker, response, and dead-letter topics on subscriber startup using
    /// <see cref="TopicNumPartitions"/> and <see cref="TopicReplicationFactor"/>, and the worker topic with
    /// <see cref="WorkerTopicRetention"/>. Existing topics are left untouched. The first job this process
    /// publishes, which can come before the subscriber has
    /// started, has the worker topic created as well, without waiting for that call. The producer then
    /// never lets the broker create a topic with its own defaults
    /// (<c>allow.auto.create.topics = false</c>). Disable when your infra team owns topic provisioning.
    /// </summary>
    public bool CreateTopics { get; set; } = true;

    /// <summary>
    /// Partition count used when <see cref="CreateTopics"/> provisions a missing topic. The messages
    /// of one partition are handled one after another, so this is the most that all replicas of a
    /// consumer group together handle at once; how many a single replica does depends on
    /// <see cref="KafkaSubscriberOptions.DetachHandlerAfter"/>. <c>-1</c> uses the broker default
    /// (<c>num.partitions</c>). Default: <c>8</c>.
    /// </summary>
    public int TopicNumPartitions { get; set; } = 8;

    /// <summary>
    /// Replication factor used when <see cref="CreateTopics"/> provisions a missing topic.
    /// <c>-1</c> uses the broker default (<c>default.replication.factor</c>), which is correct for
    /// single-broker development clusters and lets production clusters keep their own policy.
    /// </summary>
    public short TopicReplicationFactor { get; set; } = -1;

    /// <summary>
    /// Enables dead-lettering when a message exhausts
    /// <see cref="KafkaSubscriberOptions.MaxDeliveryAttempts"/> in-process retries, a background
    /// handler fails after early ACK, or a message cannot be parsed into a delivery. The failing
    /// message is produced to the dead-letter topic with failure-detail headers and its offset is
    /// committed so the partition keeps moving.
    /// </summary>
    public bool DeadLetterEnabled { get; set; } = true;

    /// <summary>
    /// Explicit dead-letter topic receiving poison messages from all subscribed topics. When null,
    /// each source topic dead-letters to <c>{sourceTopic}{DeadLetterTopicSuffix}</c>.
    /// </summary>
    public string? DeadLetterTopic { get; set; }

    /// <summary>
    /// Suffix appended to a source topic to derive its dead-letter topic when
    /// <see cref="DeadLetterTopic"/> is not configured. Default: <c>.deadletter</c>.
    /// </summary>
    public string DeadLetterTopicSuffix { get; set; } = ".deadletter";

    /// <summary>The logical reply target name used by <c>WithReplyTarget()</c>. Default: <c>default</c>.</summary>
    public string DefaultReplyTargetName { get; set; } = "default";

    /// <summary>
    /// Named reply targets exposed to Core through <see cref="IAsyncResponseReplyTargetProvider"/>.
    /// When empty, the resolved <see cref="ResponseTopic"/> becomes the default target.
    /// The transport's own response subscriber reads that one only. What is sent to any other target is for a consumer
    /// of your own, which has to pass it to <see cref="IAsyncResponseIngress.HandleResponseMessageAsync"/>; the start warns
    /// about such a target.
    /// </summary>
    public Dictionary<string, KafkaReplyTargetOptions> ReplyTargets { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Kafka message header carrying the AsyncResponse correlation id. Response messages may omit
    /// it when the id is present in the JSON body via <see cref="CorrelationIdJsonPaths"/>.
    /// </summary>
    public string CorrelationIdHeader { get; set; } = "correlationId";

    /// <summary>
    /// JSON paths inspected when a response message does not carry the correlation id in
    /// <see cref="CorrelationIdHeader"/>. Paths are case-insensitive and support nested JSON strings.
    /// </summary>
    public string[] CorrelationIdJsonPaths { get; set; } =
    [
        "CorrelationId",
        "CustomParameters",
        "CustomParameters.CorrelationId",
        "PubSubParams.CustomParameters",
        "PubSubParams.CustomParameters.CorrelationId",
        "DagJsonParameters.CorrelationId"
    ];

    /// <summary>
    /// How often stored offsets are auto-committed to the broker. Subscribers store an offset only
    /// once its message is fully resolved (handled, enqueued for early ACK, or dead-lettered), so a
    /// crash inside this window redelivers at-least-once rather than losing work. Maps to the
    /// consumer's <c>auto.commit.interval.ms</c>. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan OffsetCommitInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Timeout applied to administrative operations such as topic creation.</summary>
    public TimeSpan OperationTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Maximum attempts for Kafka produce calls. Set to 1 to disable publish retries.</summary>
    public int PublishMaxAttempts { get; set; } = 3;

    /// <summary>Initial delay before retrying a failed produce call.</summary>
    public TimeSpan PublishRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Maximum delay between produce retry attempts.</summary>
    public TimeSpan PublishRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Initial delay after a subscriber loop Kafka failure, and before a failed dead-letter produce
    /// is tried again in <see cref="KafkaAckMode.AckAfterHandlerCompletes"/> mode.
    /// </summary>
    public TimeSpan SubscriberRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Maximum delay after repeated subscriber loop Kafka failures, or repeated failures of one dead-letter produce.</summary>
    public TimeSpan SubscriberRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The hosting shutdown budget that must contain the
    /// <see cref="KafkaSubscriberOptions.BackgroundDrainTimeout"/> of a subscriber that uses
    /// <see cref="KafkaAckMode.AckAfterEnqueue"/> — of both subscribers together when both do,
    /// because the host stops them one after the other. The response subscriber is stopped first, and waits
    /// for its running handlers, and for its consumer to leave the group, only as long as the drain of an
    /// early-ACK worker subscriber leaves of it, counted from its own stop. Set to null when the budget is
    /// checked elsewhere: nothing is then checked at startup, and nothing kept for that drain.
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Optional last-chance hook over the producer configuration (compression, linger, batch size,
    /// security settings, …) after the package applies its defaults. The package sets
    /// <c>Acks = All</c> and <c>EnableIdempotence = true</c> so a producer-side retry can neither
    /// duplicate nor reorder a worker job. The client accepts another <c>Acks</c> only together with
    /// <c>EnableIdempotence = false</c>. A retried publish can then run its job twice, and with <c>Acks = Leader</c> a
    /// published job can be lost with its leader. The package also sets <c>MessageTimeoutMs</c> to 30 seconds, the time a
    /// publish waits for the brokers before it fails, and <c>SocketTimeoutMs</c> to 10 seconds, after which a request
    /// without an answer is sent again, to another broker if the partition has moved. The resulting
    /// <c>MessageMaxBytes</c> (default 1,048,588, as much as a broker takes by default) also sizes dead-letter copies: while
    /// <see cref="DeadLetterEnabled"/>, a worker job whose record plus the burial headers its copy
    /// would carry exceeds it is refused at publish, since a failed run of it could never be buried.
    /// Startup refuses settings that no producer can be built with, and those that switch the brokers' confirmation off
    /// (<c>EnableDeliveryReports = false</c>, <c>EnableBackgroundPoll = false</c>, <c>Acks = None</c>). A hook that throws
    /// does not fail the start: the first publish calls it again.
    /// </summary>
    public Action<ProducerConfig>? ConfigureProducer { get; set; }

    /// <summary>
    /// Optional last-chance hook over each subscriber's consumer configuration (fetch sizes,
    /// <c>max.poll.interval.ms</c>, security settings, …) after the package applies its defaults.
    /// The package relies on <c>enable.auto.commit=true</c>, a positive <c>auto.commit.interval.ms</c> and
    /// <c>enable.auto.offset.store=false</c> for its manual offset management, on
    /// <c>auto.offset.reset=earliest</c>, on the consumer group from <see cref="WorkerConsumerGroup"/> and
    /// <see cref="ResponseConsumerGroup"/>, and on the topic and the headers of what it receives; startup
    /// refuses to run without them, and with settings that no consumer can be built with. A <c>max.poll.interval.ms</c> set here replaces
    /// <see cref="KafkaSubscriberOptions.MaxPollInterval"/> for the poll-gap validation and the
    /// dead-letter budget too.
    /// </summary>
    public Action<ConsumerConfig>? ConfigureConsumer { get; set; }

    /// <summary>
    /// Optional last-chance hook over the configuration of the admin client, which creates the topics and reads how long the
    /// worker topic keeps its records.
    /// </summary>
    public Action<AdminClientConfig>? ConfigureAdminClient { get; set; }

    /// <summary>Adds or replaces a named Kafka reply target.</summary>
    public KafkaAsyncResponseTransportOptions AddReplyTarget(string name, string responseTopic)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(responseTopic);

        ReplyTargets[name] = new KafkaReplyTargetOptions { ResponseTopic = responseTopic };
        return this;
    }
}

/// <summary>Options for one named Kafka async-response reply target.</summary>
public sealed class KafkaReplyTargetOptions
{
    /// <summary>Kafka topic remote systems should produce response payloads to.</summary>
    public string? ResponseTopic { get; set; }

    /// <summary>Consumer group that receives responses for this target. Optional metadata.</summary>
    public string? ConsumerGroup { get; set; }

    /// <summary>Additional values copied to the transport-neutral reply target.</summary>
    public Dictionary<string, string> Properties { get; } = new(StringComparer.Ordinal);
}
