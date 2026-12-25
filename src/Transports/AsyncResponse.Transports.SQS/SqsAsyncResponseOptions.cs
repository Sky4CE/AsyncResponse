namespace AsyncResponse.Transports.SQS;

/// <summary>Options for the AWS SQS AsyncResponse transport.</summary>
public sealed class SqsAsyncResponseOptions
{
    /// <summary>The transport name reported to reply targets and startup validation.</summary>
    public const string TransportName = "AmazonSQS";

    /// <summary>
    /// Custom SQS endpoint, such as a LocalStack edge URL (<c>http://localhost:4566</c>). Leave
    /// <c>null</c> to use the standard AWS endpoint resolution for <see cref="Region"/>. Ignored when
    /// an <c>Amazon.SQS.IAmazonSQS</c> singleton is already registered in the service container.
    /// </summary>
    public string? ServiceUrl { get; set; }

    /// <summary>
    /// AWS region system name (<c>us-east-1</c>, …). Leave <c>null</c> to use the AWS SDK default
    /// region resolution (environment, profile, instance metadata).
    /// </summary>
    public string? Region { get; set; }

    /// <summary>
    /// Explicit AWS access key. Leave <c>null</c> (with <see cref="SecretKey"/>) to use the AWS SDK
    /// default credential chain. Both must be set together; useful for emulators such as LocalStack.
    /// </summary>
    public string? AccessKey { get; set; }

    /// <summary>Explicit AWS secret key paired with <see cref="AccessKey"/>.</summary>
    public string? SecretKey { get; set; }

    /// <summary>
    /// SQS queue used by <see cref="SqsWorkerTransport"/> to publish worker jobs. Accepts a queue
    /// name (resolved once via <c>GetQueueUrl</c>) or a full queue URL — not an ARN; a name that
    /// breaks the SQS naming rule fails startup. A name or URL ending in
    /// <c>.fifo</c> opts the worker path into FIFO publishing: the correlation id becomes the
    /// <c>MessageGroupId</c>, so jobs sharing a correlation id stay ordered, while every job without
    /// one — durable-flow jobs among them — shares <see cref="FifoMessageGroupIdFallback"/>, a single
    /// group SQS delivers strictly one at a time. Prefer a standard queue for durable flows.
    /// </summary>
    public string WorkerQueue { get; set; } = "asyncresponse-worker";

    /// <summary>Worker queue handling options.</summary>
    public SqsSubscriberOptions WorkerSubscriber { get; } = new();

    /// <summary>
    /// SQS queue consumed by the hosted response-ingress subscriber. Accepts a queue name or URL (not
    /// an ARN; a name that breaks the SQS naming rule fails startup) and must be distinct from
    /// <see cref="WorkerQueue"/>.
    /// </summary>
    public string ResponseQueue { get; set; } = "asyncresponse-response";

    /// <summary>Response queue handling options.</summary>
    public SqsSubscriberOptions ResponseSubscriber { get; } = new() { MaxConcurrency = 16 };

    /// <summary>The logical reply target name used by <c>WithReplyTarget()</c>. Default: <c>default</c>.</summary>
    public string DefaultReplyTargetName { get; set; } = "default";

    /// <summary>
    /// Named reply targets exposed to Core through <see cref="IAsyncResponseReplyTargetProvider"/>.
    /// When empty, <see cref="ResponseQueue"/> becomes the default reply target.
    /// The transport's own response subscriber reads that one only. What is sent to any other target is for a consumer
    /// of your own, which has to pass it to <see cref="IAsyncResponseIngress.HandleResponseMessageAsync"/>; the start warns
    /// about such a target.
    /// </summary>
    public Dictionary<string, SqsReplyTargetOptions> ReplyTargets { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// SQS message attribute that carries the AsyncResponse correlation id. Must be a valid SQS
    /// message-attribute name (at most 256 ASCII letters, digits, <c>_</c>, <c>-</c> and <c>.</c>;
    /// no leading, trailing or consecutive periods; no <c>AWS.</c>/<c>Amazon.</c> prefix), checked
    /// at startup. Default: <c>correlationId</c>.
    /// </summary>
    public string CorrelationIdAttribute { get; set; } = "correlationId";

    /// <summary>
    /// JSON paths inspected when a response message does not carry the correlation id as a message
    /// attribute. Paths are case-insensitive and support nested JSON strings, such as
    /// <c>CustomParameters</c> containing serialized JSON.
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
    /// Maximum messages requested from SQS in one <c>ReceiveMessage</c> call. SQS allows 1–10; default:
    /// <c>10</c>. SQS counts every received message toward the redrive policy — and starts its visibility
    /// clock — whether or not its handler ever starts, so a subscriber asks for no more than it can start at
    /// once: as many as it has free places (<see cref="SqsSubscriberOptions.MaxConcurrency"/>, so a worker
    /// with the default of <c>1</c> receives one at a time), or, in <see cref="SqsAckMode.AckAfterEnqueue"/>,
    /// as many as the background queue has room for. On a FIFO queue the worker always receives one at a time
    /// in <see cref="SqsAckMode.AckAfterHandlerCompletes"/>: one receive may bring several messages of a group.
    /// A response whose waiter is gone runs that
    /// correlation's recovery callbacks, retries included. Its visibility is renewed meanwhile
    /// (<see cref="SqsSubscriberOptions.VisibilityRenewalInterval"/>). With a visibility timeout of less than 20 seconds on
    /// the queue itself, set <see cref="SqsSubscriberOptions.VisibilityTimeout"/> on <see cref="ResponseSubscriber"/> to
    /// that, or the first renewal comes too late.
    /// </summary>
    public int MaxMessagesPerReceive { get; set; } = 10;

    /// <summary>
    /// The longest that a <c>ReceiveMessage</c> call waits for a message. SQS allows 0–20 seconds; the default of
    /// 20 seconds minimizes empty-receive billing. <c>0</c> is short polling:
    /// an empty receive returns at once, so the subscriber backs off on the subscriber retry
    /// schedule between empty receives instead of re-polling once per round trip.
    /// <para>
    /// Where messages come a call waits for one second only, and longer the longer nothing comes: 20 seconds after ten
    /// minutes. SQS goes on with a poll whose caller has gone and gives it the next message, which nobody sees then until its
    /// visibility timeout is over. A stop can wait for the end of a short poll, but not for that of a long one. With
    /// <c>1s</c> no stop can hide a message like that, at one request a second for each subscriber.
    /// </para>
    /// </summary>
    public TimeSpan ReceiveWaitTime { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Provision <see cref="WorkerQueue"/> and <see cref="ResponseQueue"/> (plus one dead-letter
    /// queue each, wired through a native redrive policy with <see cref="MaxReceiveCount"/>) on
    /// startup. Only queues configured by name are provisioned; queue URLs are assumed to exist. A dead-letter
    /// queue is created with the longest retention SQS allows, 14 days; one that exists keeps the one it has.
    /// Default: <c>false</c> — production queues are usually owned by infrastructure code.
    /// </summary>
    public bool CreateQueues { get; set; }

    /// <summary>
    /// Suffix appended to a provisioned queue's name to derive its dead-letter queue (before the
    /// <c>.fifo</c> suffix for FIFO queues). Default: <c>-dlq</c>.
    /// </summary>
    public string DeadLetterQueueSuffix { get; set; } = "-dlq";

    /// <summary>
    /// <c>maxReceiveCount</c> written into the redrive policy of provisioned queues: how many
    /// receives (tracked natively by SQS via <c>ApproximateReceiveCount</c>) a message survives
    /// before SQS moves it to the dead-letter queue. Default: <c>5</c>.
    /// </summary>
    public int MaxReceiveCount { get; set; } = 5;

    /// <summary>
    /// <c>MessageGroupId</c> used when publishing to a FIFO worker queue and the job carries no
    /// correlation id. Every such job — durable-flow start, resume and wake-up jobs among them,
    /// unless the flow was started inside a request scope — lands in this ONE group, which SQS
    /// delivers strictly one at a time across every consumer; FIFO also keeps flow timers in
    /// process, so one parked flow holds the group for all others (the worker subscriber warns at
    /// startup). Must be a valid <c>MessageGroupId</c>: 1–128 ASCII letters, digits and
    /// punctuation. Default: <c>asyncresponse</c>.
    /// </summary>
    public string FifoMessageGroupIdFallback { get; set; } = "asyncresponse";

    /// <summary>Maximum attempts for SQS send operations. Set to 1 to disable transport-level retries.</summary>
    public int PublishMaxAttempts { get; set; } = 3;

    /// <summary>
    /// Initial delay before retrying a failed send operation. Default: <c>500ms</c>, longer than on
    /// the other transports: the AWS SDK makes its own tries only milliseconds apart, so this delay
    /// is what lets a publish ride out an endpoint that refuses connections for a second or so.
    /// </summary>
    public TimeSpan PublishRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>Maximum delay between send retry attempts.</summary>
    public TimeSpan PublishRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Initial delay after a subscriber loop failure.</summary>
    public TimeSpan SubscriberRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Maximum delay after repeated subscriber loop failures.</summary>
    public TimeSpan SubscriberRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Bounds the subscriber's settlement steps that can stall against a degraded endpoint: joining the
    /// visibility renewal of a message that has ended; making a message visible again that never
    /// started, which runs alongside that join, and with renewal off as well; and a failed message's
    /// retry-delay update waiting out a renewal still in flight. Once the subscriber is stopping,
    /// settling what was in hand (its deletes, or its retry delays) is bounded as well, and all of it
    /// shares one <c>ShutdownTimeout</c>, counted from the return of the last handler. The receive that is
    /// under way when the stop begins has up to a second of it (at most half), so that what it brings can be
    /// given back: a stop that finds the queue idle takes that long. The rest completes in
    /// milliseconds when healthy; a call that does not is left running
    /// and no longer waited for, so keep this short — at shutdown one <c>ShutdownTimeout</c> counts
    /// against the host's budget in either ack mode (see <see cref="HostShutdownTimeout"/>).
    /// Default: <c>5s</c>.
    /// </summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The hosting shutdown budget the SQS stop path must fit, validated at startup for each
    /// subscriber: one <see cref="ShutdownTimeout"/> in
    /// <see cref="SqsAckMode.AckAfterHandlerCompletes"/>, and
    /// <see cref="SqsSubscriberOptions.BackgroundDrainTimeout"/> plus one
    /// <see cref="ShutdownTimeout"/> in <see cref="SqsAckMode.AckAfterEnqueue"/> — the SUM of both
    /// subscribers' when both use that mode, because the host stops them one after the other inside
    /// this one budget. It also bounds how
    /// long a delivery the durable-flow engine hands back at host stop stays invisible when its
    /// <see cref="SqsSubscriberOptions.VisibilityTimeout"/> is longer. Defaults to the Generic Host
    /// default of 30 seconds. Set to <c>null</c> only when this budget is validated externally (the
    /// hand-back bound then assumes the 30-second default).
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Adds or replaces a named SQS reply target.</summary>
    public SqsAsyncResponseOptions AddReplyTarget(string name, string queue)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);

        ReplyTargets[name] = new SqsReplyTargetOptions { Queue = queue };
        return this;
    }
}

/// <summary>Options for one named SQS async-response reply target.</summary>
public sealed class SqsReplyTargetOptions
{
    /// <summary>Queue (name or URL) remote systems should publish responses to.</summary>
    public string? Queue { get; set; }

    /// <summary>Additional values copied to the transport-neutral reply target.</summary>
    public Dictionary<string, string> Properties { get; } = new(StringComparer.Ordinal);
}
