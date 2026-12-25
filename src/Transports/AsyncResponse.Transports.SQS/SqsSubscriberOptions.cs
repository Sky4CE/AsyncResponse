namespace AsyncResponse.Transports.SQS;

/// <summary>Controls when an SQS message is deleted relative to AsyncResponse handling.</summary>
public enum SqsAckMode
{
    /// <summary>
    /// Delete the message only after the AsyncResponse handler completes successfully. Handler
    /// failures leave the message invisible until its visibility timeout expires (or shorten the
    /// wait via <see cref="SqsSubscriberOptions.RedeliveryDelay"/>); SQS then redelivers it, and the
    /// queue's redrive policy dead-letters it after <c>maxReceiveCount</c> receives.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// Delete the message immediately after it is accepted into a bounded in-process background
    /// queue. Handler failures are logged and reported through
    /// <see cref="SqsSubscriberOptions.OnBackgroundFailure"/> because SQS can no longer redeliver a
    /// deleted message.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>Describes a handler failure that happened after an SQS message was already deleted.</summary>
public sealed class SqsBackgroundFailureContext
{
    internal SqsBackgroundFailureContext(
        string queue,
        string subscriberRole,
        string messageId,
        int receiveCount,
        string? correlationId,
        string body,
        IReadOnlyDictionary<string, string> messageAttributes,
        Exception exception)
    {
        Queue = queue;
        SubscriberRole = subscriberRole;
        MessageId = messageId;
        ReceiveCount = receiveCount;
        CorrelationId = correlationId;
        Body = body;
        MessageAttributes = messageAttributes;
        Exception = exception;
    }

    /// <summary>The SQS queue the message came from.</summary>
    public string Queue { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The SQS message id of the already-deleted message.</summary>
    public string MessageId { get; }

    /// <summary>The SQS <c>ApproximateReceiveCount</c> observed when the message was received.</summary>
    public int ReceiveCount { get; }

    /// <summary>The AsyncResponse correlation id, when one was available.</summary>
    public string? CorrelationId { get; }

    /// <summary>
    /// The message body, as it was received: SQS has forgotten the message, so this is the only copy
    /// left to replay or to dead-letter. It is the application's own data and may be sensitive: keep it
    /// out of logs.
    /// </summary>
    public string Body { get; }

    /// <summary>The message attributes the message carried (string values only).</summary>
    public IReadOnlyDictionary<string, string> MessageAttributes { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }
}

/// <summary>Per-queue SQS subscriber behavior.</summary>
public sealed class SqsSubscriberOptions
{
    /// <summary>Controls when a message is deleted. Defaults to <see cref="SqsAckMode.AckAfterHandlerCompletes"/>.</summary>
    public SqsAckMode AckMode { get; set; } = SqsAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// Visibility timeout applied per receive. <c>null</c> (the default) uses the queue's configured
    /// visibility timeout. Must exceed the slowest expected handler in
    /// <see cref="SqsAckMode.AckAfterHandlerCompletes"/> so an in-flight message is not redelivered
    /// while still being handled.
    /// </summary>
    public TimeSpan? VisibilityTimeout { get; set; }

    /// <summary>
    /// When set, a failed handler shortens the message's remaining invisibility to this delay via
    /// <c>ChangeMessageVisibility</c>, scheduling a faster redelivery than waiting out the full
    /// visibility timeout. <c>null</c> (the default) lets the visibility timeout expire naturally.
    /// Redelivery accounting stays native either way: every receive increments
    /// <c>ApproximateReceiveCount</c>, and the queue's redrive policy dead-letters the message after
    /// <c>maxReceiveCount</c>.
    /// </summary>
    public TimeSpan? RedeliveryDelay { get; set; }

    /// <summary>
    /// Heartbeat cadence for extending the visibility of a received message in
    /// <see cref="SqsAckMode.AckAfterHandlerCompletes"/>, from its receive until it is deleted: while its
    /// handler runs, and while its durable flow waits in process. Each beat resets the message's
    /// invisibility to <see cref="VisibilityTimeout"/> via <c>ChangeMessageVisibility</c>, so neither a slow
    /// handler nor a long wait lets it become visible — and be delivered twice. SQS never keeps a message invisible
    /// for more than 12 hours from its receive: the heartbeat clamps its last extension to that
    /// ceiling, logs one warning and stops, and SQS then redelivers the message however alive its
    /// handler is. The heartbeat is not ended by the host stop: it ends when the handler has
    /// returned and its message has been deleted.
    /// Requires <see cref="VisibilityTimeout"/> to be set and must be shorter than it. A renewal that
    /// fails, or gets no answer within one interval, is logged and repeated after about a second, a little
    /// later each time, while processing continues; should the visibility lapse all the same, the message
    /// simply redelivers, preserving at-least-once semantics.
    /// <c>null</c> (the default) disables renewal on the worker subscriber: it is off by default because extending
    /// visibility silently changes redrive timing operators tune on the queue, and on FIFO queues an extended
    /// message keeps its whole message group blocked if the consumer wedges, delaying failover. Set it
    /// where durable flows wait for answers (<see cref="MaxWaitingJobs"/>).
    /// Ignored in <see cref="SqsAckMode.AckAfterEnqueue"/> (messages are already deleted).
    /// <para>
    /// On <see cref="SqsAsyncResponseOptions.ResponseSubscriber"/> a response is renewed in any case, because its recovery callback
    /// may wait for another one: with <c>null</c> after a quarter of <see cref="VisibilityTimeout"/> each time, or, where that is
    /// not set either, every 15 seconds for a minute.
    /// </para>
    /// </summary>
    public TimeSpan? VisibilityRenewalInterval { get; set; }

    /// <summary>
    /// How many messages this subscriber works on at once in
    /// <see cref="SqsAckMode.AckAfterHandlerCompletes"/>. At least <c>1</c>. Default: <c>1</c>, and
    /// <c>16</c> on <see cref="SqsAsyncResponseOptions.ResponseSubscriber"/>.
    /// <para>
    /// On the worker subscriber: raise it only when jobs may run beside each other in one process. One receive
    /// then asks for as many jobs as there are free places
    /// (<see cref="SqsAsyncResponseOptions.MaxMessagesPerReceive"/>). A
    /// durable flow that only waits does not count (<see cref="MaxWaitingJobs"/>). On the response
    /// subscriber: each response waits until its waiter has confirmed it, so this bounds how many
    /// responses per second one replica delivers to waiters elsewhere. Within one replica, responses
    /// with the same correlation id keep their order. Ignored in
    /// <see cref="SqsAckMode.AckAfterEnqueue"/>, where <see cref="BackgroundWorkerCount"/> decides.
    /// </para>
    /// </summary>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// How many durable flows may wait in process at once (for the answer to a step, for a timer, for the
    /// lease of their run) without keeping the worker subscriber from its next job, in
    /// <see cref="SqsAckMode.AckAfterHandlerCompletes"/>. At least <c>0</c>, with which every wait holds up
    /// the queue. Default: <c>256</c>. On the response subscriber it counts recovery callbacks that wait for
    /// another response.
    /// <para>
    /// A waiting flow keeps its message, because that is what wakes the run up again when the process
    /// dies. Set <see cref="VisibilityTimeout"/> and <see cref="VisibilityRenewalInterval"/> with it, so
    /// that the message stays invisible for as long as the flow waits (at most the 12 hours SQS allows).
    /// Past the limit the jobs behind still run, but only one at a time while waiting flows keep every other
    /// place, and each further one that waits holds them up for a second. A warning says so.
    /// </para>
    /// <para>
    /// On a FIFO queue a waiting flow blocks its message group, whatever this says, and without
    /// <see cref="VisibilityRenewalInterval"/> it holds up the jobs of the other groups too: its message
    /// would come back during the wait, use up its receives and end in the dead-letter queue.
    /// </para>
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 256;

    /// <summary>Number of background workers used by <see cref="SqsAckMode.AckAfterEnqueue"/>.</summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>Maximum number of deleted messages waiting in the background queue.</summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>Maximum time to wait for queued/running background handlers while stopping.</summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Optional callback invoked when a background handler fails after the message was already
    /// deleted, and for every deleted message a stop could not start any more. The context carries the
    /// message, so use it to publish to a dead-letter path or to replay the job, to increment
    /// operator-visible metrics, or to alert on already-ACKed work that SQS cannot redeliver.
    /// </summary>
    public Func<SqsBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>Explicitly opts this subscriber into delete-after-enqueue behavior.</summary>
    public SqsSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);
        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = SqsAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;
        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;
        return this;
    }
}
