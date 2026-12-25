namespace AsyncResponse;

/// <summary>
/// Transport-neutral ingress: wire your message broker subscriptions (Google Pub/Sub, RabbitMQ,
/// Kafka, an HTTP webhook, …) to these methods to feed inbound messages into AsyncResponse.
/// <para>
/// The ingress deliberately makes only a <em>transport-level</em> decision: a message that
/// parses as JSON is a response payload and is delivered through the channel's raw ingress path
/// untyped and uninterpreted — a payload whose domain state is failed is still a valid response
/// that active waiters consume through their <c>Until</c> predicates. A message that does not
/// parse carries no payload and is reported through <see cref="IAsyncResponsePublisher.SetException"/>.
/// Domain-state classification happens only in the lost-subscriber fallback, because "nobody is
/// listening" is only knowable after publishing.
/// </para>
/// <para>
/// <b>The ingress cannot tell who sent a message, so authenticate whoever calls it.</b> A webhook that feeds
/// it has to check its caller first (a signature, a token, mutual TLS): a response that names a correlation
/// id completes, fails or recovers that wait. Never expose <see cref="HandleWorkerMessageAsync"/> to callers
/// from outside. It runs the service method that the message names.
/// </para>
/// </summary>
public interface IAsyncResponseIngress
{
    /// <summary>
    /// Handles an inbound response message (raw JSON) for the given correlation id.
    /// Transient handling failures are retried in-process, then escalated through
    /// <see cref="IAsyncResponsePublisher.SetException"/> so the registered failure callback
    /// runs, keeping broker subscription loops alive; a failure no retry can fix (an unparseable
    /// body) escalates on the first attempt. A recovery resume callback that can never be wired
    /// up is settled on its own registration's failure callback by the lost-subscriber dispatch
    /// and never reaches this escalation. A body over <c>AsyncResponseOptions.MaxInboundMessageChars</c>
    /// is not dispatched either; its waiter is told so in the same way.
    /// <para>
    /// A throw means "do not acknowledge — redeliver", and it happens in exactly seven cases, none
    /// of which is escalated: the escalation itself failed (the response would otherwise be
    /// acknowledged while existing nowhere); a <c>RecoveryCallbackFailedException</c> — a
    /// lost-subscriber callback failed on all its attempts, and escalating would call the failure
    /// callback for a response that may be a success, or the one that has just given up once more;
    /// an <see cref="OperationCanceledException"/> of the publish itself, which is not a handler
    /// failure (the host is stopping, for one; a callback that ends in a cancellation has failed);
    /// a <see cref="RecoveryStateUnreadableException"/> — the recovery store holds registrations
    /// this build cannot interpret, or this process cannot read the response itself, so a build that
    /// can (the newer one a rolling upgrade is bringing up) must receive the response; any other
    /// failure for want of something in this process, such as memory or an assembly; a
    /// <see cref="RecoveryStateUnconfirmedException"/> — the store could not confirm its lookup
    /// (for example a replica-set majority barrier failed) or the channel could not tell whether a
    /// waiter is live, and escalating would fail the waiter, or run the failure callback, for a
    /// response that was produced successfully; or the channel's own infrastructure still being out
    /// of reach (a lost connection, a client timeout) — an escalation that got through just as it
    /// came back would do the same. The last four, and a resume callback that failed, still pass
    /// through the in-process retry ladder first, which paces the redelivery. The transport's
    /// redelivery/dead-letter policy then retries the delivery.
    /// </para>
    /// </summary>
    /// <param name="messageJson">The raw message body.</param>
    /// <param name="correlationId">
    /// The correlation id the calling adapter extracted from the message (attribute/header/body).
    /// It is nullable because extraction from an untrusted broker message can legitimately yield
    /// nothing — a <c>null</c> or blank id means the message is unroutable, so it is logged and
    /// skipped. There is no ambient fallback: pass the extracted id explicitly.
    /// </param>
    Task HandleResponseMessageAsync(string messageJson, string? correlationId);

    /// <summary>
    /// Handles an inbound worker-job message (a serialized <see cref="WorkerJobEnvelope"/>):
    /// restores the correlation context and executes the described service method via the DI
    /// container. For your own worker queue only, never for messages from outside. Execution
    /// failures are logged and then propagated — the transport dispatcher owns the
    /// retry/dead-letter decision, so swallowing here would acknowledge failed jobs as successes
    /// and disable redelivery.
    /// <para>
    /// The call lasts as long as the job, and that of a durable flow lasts as long as the flow waits in it, which can be days.
    /// Go on with other messages meanwhile, and keep your hold on this one (see <see cref="IWorkerTransport"/>).
    /// </para>
    /// <para>
    /// A <see cref="DurableFlowInterruptedException"/> is no failure: the host is stopping, and the job is
    /// a flow's that has to go on elsewhere. Hand the message back unsettled, and do not have it delivered
    /// to this process again (see <see cref="IWorkerTransport"/>).
    /// </para>
    /// <para>
    /// Nor is a <see cref="DurableFlowLeaseContendedException"/> with
    /// <see cref="DurableFlowLeaseContendedException.IsHeldByOwnJob"/> set: the broker has delivered the message again
    /// while an earlier call with it is still at work or waits. Do not acknowledge it, since it wakes the run up should that process
    /// die. Have it delivered again after a few minutes, without counting an attempt where you can.
    /// </para>
    /// </summary>
    /// <param name="messageJson">The raw message body.</param>
    Task HandleWorkerMessageAsync(string messageJson);

    /// <summary>
    /// Whether <paramref name="messageJson"/> exceeds
    /// <c>AsyncResponseOptions.MaxInboundMessageChars</c>. Adapters call this before doing any
    /// work on the body that the budget is meant to bound — above all, extracting a correlation id
    /// from the body, which parses the whole payload into a <c>JsonDocument</c>.
    /// <para>
    /// The ingress itself checks the size too late for that. A response without an id header
    /// carries its id in the body, so the adapter parses the body first, and by the time the
    /// ingress sees the message the allocation that the budget exists to prevent has been made. An
    /// over-budget message is still handed to <see cref="HandleResponseMessageAsync"/>, so that the
    /// rejection, its log line and its metric all stay in one place: with the id from its header,
    /// because the ingress tells the waiter, or with <c>null</c> when only the body has one.
    /// </para>
    /// <para>
    /// Phrased as "is it over?" rather than "is it within?" so that <c>false</c> — the value any
    /// implementation unaware of this method yields, the default below included — means "carry on".
    /// </para>
    /// <para>
    /// Defaulted rather than required: this interface is the documented seam for hand-written
    /// adapters (an HTTP webhook, a broker the library does not ship), and making it abstract would
    /// break every external implementation on upgrade for a guard that is an optimization at the
    /// call site — the ingress enforces the budget either way.
    /// </para>
    /// </summary>
    bool IsOverInboundBudget(string messageJson) => false;
}
