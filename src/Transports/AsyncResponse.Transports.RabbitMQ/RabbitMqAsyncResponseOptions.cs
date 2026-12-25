namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Options for the RabbitMQ AsyncResponse transport.
/// </summary>
public sealed class RabbitMqAsyncResponseOptions
{
    public const string TransportName = "rabbitmq";

    /// <summary>The default of <see cref="WorkerExchange"/>, <see cref="WorkerQueue"/> and <see cref="WorkerRoutingKey"/>.</summary>
    internal const string DefaultWorkerName = "asyncresponse.worker";

    /// <summary>The default of <see cref="ResponseExchange"/>, <see cref="ResponseQueue"/> and <see cref="ResponseRoutingKey"/>.</summary>
    internal const string DefaultResponseName = "asyncresponse.response";

    /// <summary>The default <see cref="RabbitMqSubscriberOptions.MaxConcurrency"/> of <see cref="ResponseSubscriber"/>.</summary>
    internal const int DefaultResponseConcurrency = 16;

    /// <summary>The default <see cref="RabbitMqSubscriberOptions.PrefetchCount"/> of <see cref="ResponseSubscriber"/>.</summary>
    internal const ushort DefaultResponsePrefetchCount = 64;

    /// <summary>
    /// AMQP connection string. When set, it wins over the individual host/user/password settings.
    /// Default local RabbitMQ: <c>amqp://guest:guest@localhost:5672/</c>. An <c>amqps://</c> string
    /// turns TLS on, and is the only way to: the individual settings always connect without it. The
    /// broker's certificate must then carry the string's host name; one issued for another name, or
    /// one that does not list the alias or IP address used here, is refused. With or without TLS, an
    /// AMQP handshake step the broker does not answer within 10 seconds fails the connect attempt.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>RabbitMQ host name used when <see cref="ConnectionString"/> is not set.</summary>
    public string HostName { get; set; } = "localhost";

    /// <summary>RabbitMQ AMQP port used when <see cref="ConnectionString"/> is not set.</summary>
    public int Port { get; set; } = 5672;

    /// <summary>RabbitMQ virtual host used when <see cref="ConnectionString"/> is not set.</summary>
    public string VirtualHost { get; set; } = "/";

    /// <summary>RabbitMQ user name used when <see cref="ConnectionString"/> is not set.</summary>
    public string UserName { get; set; } = "guest";

    /// <summary>RabbitMQ password used when <see cref="ConnectionString"/> is not set.</summary>
    public string Password { get; set; } = "guest";

    /// <summary>Client-provided connection name shown in RabbitMQ management UI and logs.</summary>
    public string ClientProvidedName { get; set; } = "AsyncResponse";

    /// <summary>Enables the RabbitMQ client's automatic connection recovery. Default: <c>true</c>.</summary>
    public bool AutomaticRecoveryEnabled { get; set; } = true;

    /// <summary>Enables automatic topology recovery. Default: <c>true</c>.</summary>
    public bool TopologyRecoveryEnabled { get; set; } = true;

    /// <summary>
    /// How long the client waits between automatic recovery attempts. Must be strictly positive:
    /// the RabbitMQ client uses the value directly in its recovery loop. Default: 5 seconds. The
    /// hosted subscribers' own restart retries back off separately, governed by
    /// <see cref="SubscriberRetryBaseDelay"/>/<see cref="SubscriberRetryMaxDelay"/>.
    /// </summary>
    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Requested AMQP heartbeat interval.</summary>
    public TimeSpan RequestedHeartbeat { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Declares exchanges, queues, and bindings from this package before publish/consume. A worker job that finds its queue
    /// deleted is published once more after they have been declared again. Default: <c>true</c>.
    /// </summary>
    public bool DeclareTopology { get; set; } = true;

    /// <summary>
    /// RabbitMQ direct exchange used to publish worker jobs. The exchange, <see cref="WorkerRoutingKey"/> and
    /// <see cref="WorkerQueue"/> together belong to one deployment: a direct exchange copies a message to every
    /// queue bound with its routing key, so two deployments on one virtual host that differ in the queue name
    /// only both run every job, and two that share the queue take each other's jobs. The same holds for
    /// <see cref="ResponseExchange"/>, <see cref="ResponseRoutingKey"/> and <see cref="ResponseQueue"/>.
    /// </summary>
    public string WorkerExchange { get; set; } = DefaultWorkerName;

    /// <summary>
    /// Durable queue consumed by the worker subscriber hosted service. A name of its own does not separate two
    /// deployments; see <see cref="WorkerExchange"/>.
    /// </summary>
    public string WorkerQueue { get; set; } = DefaultWorkerName;

    /// <summary>Routing key used to bind and publish worker jobs.</summary>
    public string WorkerRoutingKey { get; set; } = DefaultWorkerName;

    /// <summary>Worker queue handling options.</summary>
    public RabbitMqSubscriberOptions WorkerSubscriber { get; } = new();

    /// <summary>RabbitMQ direct exchange remote systems publish response messages to.</summary>
    public string ResponseExchange { get; set; } = DefaultResponseName;

    /// <summary>
    /// Durable queue consumed by the response-ingress hosted service. A name of its own does not separate two
    /// deployments; see <see cref="WorkerExchange"/>.
    /// </summary>
    public string ResponseQueue { get; set; } = DefaultResponseName;

    /// <summary>Routing key used to bind and publish response messages.</summary>
    public string ResponseRoutingKey { get; set; } = DefaultResponseName;

    /// <summary>
    /// Response queue handling options. By default <see cref="RabbitMqSubscriberOptions.MaxConcurrency"/> is 16 here and
    /// <see cref="RabbitMqSubscriberOptions.PrefetchCount"/> 64: more than the places, so that responses go on while
    /// recovery callbacks wait.
    /// </summary>
    public RabbitMqSubscriberOptions ResponseSubscriber { get; } = new()
    {
        MaxConcurrency = DefaultResponseConcurrency,
        PrefetchCount = DefaultResponsePrefetchCount
    };

    /// <summary>
    /// Optional dead-letter exchange. When set (and <see cref="DeclareTopology"/> is enabled), the worker and response
    /// queues are declared with <c>x-dead-letter-exchange</c> so messages rejected without requeue (see
    /// <see cref="RabbitMqSubscriberOptions.MaxDeliveryAttempts"/>, whose default of 0 rejects none) are routed here
    /// instead of dropped. Set <see cref="DeadLetterQueue"/> as well, or bind a queue of your own: an exchange keeps
    /// nothing, and the broker drops what it has no queue for. A startup warning says so. Changing this on a queue that
    /// already exists requires recreating the queue (RabbitMQ rejects a redeclare with different arguments).
    /// </summary>
    public string? DeadLetterExchange { get; set; }

    /// <summary>
    /// Optional dead-letter queue declared and bound to <see cref="DeadLetterExchange"/>. Leave null to manage
    /// the dead-letter queue externally. It is declared only together with <see cref="DeadLetterExchange"/>:
    /// set on its own (a broker policy supplies the dead-letter exchange) it must already exist — it is still
    /// where a capped message is parked unless <see cref="ParkQueue"/> names another queue, and a park that
    /// finds no queue fails loudly and the delivery is requeued. Because it is bound to the dead-letter
    /// exchange it receives <em>every</em> dead-lettered message: when that exchange also feeds a TTL-retry
    /// queue, each retry hop leaves a copy here, including hops of messages that later succeed — use
    /// <see cref="ParkQueue"/> for that topology.
    /// </summary>
    public string? DeadLetterQueue { get; set; }

    /// <summary>
    /// Optional queue that receives only the messages the delivery cap parks (see
    /// <see cref="RabbitMqSubscriberOptions.MaxDeliveryAttempts"/>): a capped message that has already ridden
    /// the dead-letter cycle is published here through the default exchange and ACKed. The user therefore needs
    /// the <c>write</c> permission on <c>amq.default</c>, the default exchange's name in RabbitMQ's permissions,
    /// here as well as for a park in <see cref="DeadLetterQueue"/>. Declared durable and
    /// deliberately <em>unbound</em> when <see cref="DeclareTopology"/> is enabled — with or without a
    /// <see cref="DeadLetterExchange"/> — so, unlike <see cref="DeadLetterQueue"/>, it never collects the
    /// retry hops of a TTL-retry cycle. When null, capped messages are parked in <see cref="DeadLetterQueue"/>. Without a
    /// dead-letter exchange nothing ever gets here, and a startup warning says so.
    /// </summary>
    public string? ParkQueue { get; set; }

    /// <summary>
    /// Routing key used both for the <c>x-dead-letter-routing-key</c> argument and for binding
    /// <see cref="DeadLetterQueue"/>. When null, dead-lettered messages keep their original routing key and the
    /// dead-letter queue is bound with the source queue's routing key.
    /// </summary>
    public string? DeadLetterRoutingKey { get; set; }

    /// <summary>The logical reply target name used by <c>WithReplyTarget()</c>. Default: <c>default</c>.</summary>
    public string DefaultReplyTargetName { get; set; } = "default";

    /// <summary>
    /// Named reply targets exposed to Core through <see cref="IAsyncResponseReplyTargetProvider"/>.
    /// When empty, <see cref="ResponseExchange"/> + <see cref="ResponseRoutingKey"/> become the default target.
    /// The transport's own response subscriber reads <see cref="ResponseQueue"/> only. Bind the exchange and key of any
    /// other target to that queue yourself, and name it in <see cref="RabbitMqReplyTargetOptions.Queue"/>, or pass the
    /// messages to <see cref="IAsyncResponseIngress.HandleResponseMessageAsync"/> from a consumer of your own. The start
    /// warns about a target that this host does not read.
    /// </summary>
    public Dictionary<string, RabbitMqReplyTargetOptions> ReplyTargets { get; } = new(StringComparer.Ordinal);

    /// <summary>Message header that carries the AsyncResponse correlation id. Default: <c>correlationId</c>.</summary>
    public string CorrelationIdHeader { get; set; } = "correlationId";

    /// <summary>
    /// JSON paths inspected when a response message does not carry the correlation id as a
    /// message property/header. Paths are case-insensitive and support nested JSON strings.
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

    /// <summary>Initial delay after a subscriber loop failure.</summary>
    public TimeSpan SubscriberRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Maximum delay after repeated subscriber loop failures.</summary>
    public TimeSpan SubscriberRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The longest a publish may take: connecting, declaring the topology, sending, and the wait for the
    /// broker's confirm together. Past it the publish ends with a <see cref="TimeoutException"/> that says
    /// whether the job was not sent, or may have been accepted all the same: then a retry can run it twice.
    /// During a memory or disk alarm RabbitMQ stops reading from the connections that publish and takes what was
    /// written there when the alarm ends, so publishes are held back until then, each for at most this long. A
    /// capped message's park and an early-ACK dead-letter copy keep to the same limit while the host runs. Must
    /// be positive and at most the .NET timer ceiling. Default: <c>30s</c>.
    /// </summary>
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Bounds what a stop waits for from the broker: a subscriber's consumer cancel, then its channel
    /// and connection close together, and each close of the publishing transport. They complete in
    /// milliseconds when healthy; when they do not, the connection is abandoned anyway, so keep
    /// this short — a subscriber counts it twice against the host's shutdown budget. A connection or
    /// channel still being built when the stop comes is abandoned, not waited for; only the dispose of
    /// what exists of it is, within this bound. Must be positive and at most the .NET timer ceiling;
    /// the subscribers validate it at startup in both ack modes. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The hosting shutdown budget that must contain RabbitMQ channel shutdown plus
    /// <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/> when a subscriber uses
    /// <see cref="RabbitMqAckMode.AckAfterEnqueue"/>.
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The broker's <c>consumer_timeout</c>, mirrored here because the client cannot read it: RabbitMQ
    /// requeues a delivery that stays unacknowledged longer than that and ends its consumer (it closes
    /// the channel with <c>PRECONDITION_FAILED</c>, or from RabbitMQ 4.3 cancels the consumer), so a
    /// worker handler still running past it — in <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/>
    /// the delivery stays unacknowledged for the handler's whole run — has its job redelivered to
    /// another consumer mid-run. The broker starts that clock when it sends the delivery, so prefetched
    /// deliveries age while they wait their turn: half of the value (all of it with a
    /// <see cref="RabbitMqSubscriberOptions.PrefetchCount"/> of 1 on <see cref="WorkerSubscriber"/>, less where
    /// <see cref="RabbitMqSubscriberOptions.MaxWaitingJobs"/> makes flows wait one after the other) is advertised through
    /// <see cref="IWorkerTransportInFlightLimit.MaxInFlightDuration"/>, so durable-flow timers that wait
    /// in process plan their waits inside it. The wake-up of a flow that takes longer, in a wait or in one long
    /// step, is replaced by a copy at the end of the queue after three quarters of the value, before the broker takes it
    /// back; a plain job that runs is not. From RabbitMQ 4.3 it
    /// also tells why the broker cancelled a consumer: with a delivery held for about this long, the
    /// broker has taken all of them back, and those not started are dropped here; otherwise the queue
    /// was deleted, and everything received still runs here, because no other copy exists. Default:
    /// <c>30 minutes</c>, the broker's default. Keep it equal to (or below) the broker's setting; set
    /// <c>null</c> only when no timeout applies: the broker's <c>consumer_timeout</c> is disabled, or the
    /// worker queue is a classic queue on RabbitMQ 4.3 or later, where only quorum queues have one.
    /// Must be positive.
    /// </summary>
    public TimeSpan? BrokerConsumerTimeout { get; set; } = TimeSpan.FromMinutes(30);

    /// <summary>Adds or replaces a named RabbitMQ reply target.</summary>
    public RabbitMqAsyncResponseOptions AddReplyTarget(
        string name,
        string exchange,
        string routingKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(exchange);
        ArgumentException.ThrowIfNullOrWhiteSpace(routingKey);

        ReplyTargets[name] = new RabbitMqReplyTargetOptions
        {
            Exchange = exchange,
            RoutingKey = routingKey
        };

        return this;
    }
}

/// <summary>Options for one named RabbitMQ async-response reply target.</summary>
public sealed class RabbitMqReplyTargetOptions
{
    /// <summary>Exchange remote systems should publish responses to.</summary>
    public string? Exchange { get; set; }

    /// <summary>Routing key remote systems should publish responses with.</summary>
    public string? RoutingKey { get; set; }

    /// <summary>Queue that receives responses for this target. Optional; included as metadata for consumers.</summary>
    public string? Queue { get; set; }

    /// <summary>Additional values copied to the transport-neutral reply target.</summary>
    public Dictionary<string, string> Properties { get; } = new(StringComparer.Ordinal);
}
