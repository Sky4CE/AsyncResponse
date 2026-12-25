using System.Text.Json.Serialization;

namespace AsyncResponse;

/// <summary>
/// A worker job offloaded for background execution: a serializable method-call description plus
/// the correlation context to restore before executing it.
/// </summary>
public sealed class WorkerJobEnvelope
{
    /// <summary>
    /// The wire schema version this job was written with. New jobs are always stamped with
    /// <see cref="WorkerJobEnvelopeSchema.Current"/>. The property is required on the wire; a missing
    /// or unsupported version is rejected so an incompatible producer cannot silently invoke the
    /// wrong method shape.
    /// </summary>
    [JsonRequired]
    public int SchemaVersion { get; set; } = WorkerJobEnvelopeSchema.Current;

    /// <summary>The service method to execute.</summary>
    public required ReflectionCallDto Call { get; set; }

    /// <summary>
    /// The correlation id captured when the job was enqueued; restored into
    /// <see cref="AsyncResponseContext"/> before execution so downstream publishes correlate.
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// The reply target captured when the job was enqueued; restored into
    /// <see cref="AsyncResponseContext"/> before execution so downstream remote requests can
    /// publish responses to the same generic ingress.
    /// </summary>
    public AsyncResponseReplyTarget? ReplyTarget { get; set; }

    /// <summary>
    /// Serialized application ambient context captured when the job was enqueued (see
    /// <see cref="IAsyncResponseContextPropagator"/>), restored before the job executes when it is
    /// delivered through a broker ingress. <c>null</c> when no context propagators are registered.
    /// </summary>
    public Dictionary<string, string>? Context { get; set; }

    /// <summary>
    /// UTC instant before which this job must not execute; <c>null</c> for ordinary immediate jobs.
    /// Stamped by delayed publishes (<see cref="IDelayedWorkerTransport"/>). The worker-job
    /// executor enforces it: a job delivered early — broker imprecision, or a chunked hop on a
    /// transport whose per-publish delay is capped — is re-published for the remaining delay
    /// instead of executed, so the due time holds on every transport. Whenever the library publishes a
    /// delivered job once more, for such a hop or as the wake-up of a durable flow, the copy carries a
    /// later instant than the message it replaces, by 100 nanoseconds at least and possibly one long
    /// past, and is told from it by that. Additive wire property: absent on jobs written before it existed.
    /// </summary>
    public DateTime? NotBeforeUtc { get; set; }

    /// <summary>
    /// The remaining delay observed the last time the worker-job executor re-published this job
    /// for a further hop of the <see cref="NotBeforeUtc"/> chunk chain; <c>null</c> until the
    /// first re-publish. Consecutive hops must shrink this value: when the due time was stamped
    /// by a different clock than the one gating delivery (client-computed schedule vs the broker
    /// clock), a skewed consumer would otherwise re-publish the same remainder forever — and each
    /// hop is a fresh message id, so delivery counters reset and the loop could never dead-letter.
    /// <see cref="RedelayStallCount"/> says what happens to a job whose hops make no progress.
    /// Additive wire property: absent on jobs written before it existed.
    /// </summary>
    public TimeSpan? LastRedelayRemaining { get; set; }

    /// <summary>
    /// How many consecutive re-publish hops were observed with a non-shrinking remainder (see
    /// <see cref="LastRedelayRemaining"/>). A single such hop can be a transient delivery anomaly
    /// and is re-published once more; on the second consecutive stall the executor concludes the
    /// stamping and delivery-gating clocks persistently disagree and runs the job early by the
    /// skew instead of re-publishing forever. Reset to zero whenever a hop makes progress.
    /// Additive wire property: absent (zero) on jobs written before it existed.
    /// </summary>
    public int RedelayStallCount { get; set; }

    /// <summary>
    /// Identity of this job, minted once when the job is first published and carried unchanged by
    /// every copy of it: a broker redelivery, a <see cref="NotBeforeUtc"/> re-publish hop, and a
    /// publisher-level retry all keep the id, while two independently enqueued jobs never share
    /// one. It lets a consumer tell "the broker redelivered the job a live handler is still
    /// executing" (an in-flight ceiling lapsed — see <see cref="IWorkerTransportInFlightLimit"/>)
    /// apart from "a second, genuinely redundant job": the durable-flow executor records it with
    /// the execution lease and never acknowledges a contending delivery that carries the lease
    /// holder's own id, because that delivery is the only copy of the wake-up the broker still
    /// has. Opaque; compare ordinally. Additive wire property: absent on jobs written before it
    /// existed. Without it the two cannot be told apart, and a delivery that finds its run executing
    /// on a live worker is acknowledged as redundant.
    /// </summary>
    public string? JobId { get; set; }

    /// <summary>
    /// The W3C <c>traceparent</c> of the span that enqueued this job, or <c>null</c> when there was none. The span of the
    /// job's execution is linked to it. Carried unchanged by every copy of the job, like <see cref="JobId"/>. For
    /// diagnostics only: nothing is decided by it. Additive wire property: left out while it is <c>null</c>, and passed
    /// over by builds that do not know it.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TraceParent { get; set; }

    /// <summary>
    /// The <c>tracestate</c> that belongs to <see cref="TraceParent"/>, unless it is longer than 512 characters. Additive
    /// wire property, like that one.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TraceState { get; set; }
}

/// <summary>
/// Publishes worker jobs for background execution. Implement this against your message broker
/// of choice for distributed execution (any consumer then feeds the message into
/// <see cref="IAsyncResponseIngress.HandleWorkerMessageAsync"/>), or register the built-in
/// in-memory queue (<c>AddAsyncResponse().WithInMemoryTransport()</c>) for development and
/// single-node deployments. Application hosts should select a full transport package rather than
/// raw-registering this interface directly.
/// <para>
/// A consumer of your own must stop taking worker messages at
/// <c>IHostApplicationLifetime.ApplicationStopping</c>, not only at its own stop, as the subscribers of the
/// transport packages do. While a host stops, the flow engine publishes the wake-ups of the runs that were
/// waiting there, for another host or the next process. A consumer that goes on taking messages gets them
/// straight back; the engine refuses them (see
/// <see cref="IAsyncResponseIngress.HandleWorkerMessageAsync"/>), and every round costs the wake-up a
/// delivery attempt.
/// </para>
/// <para>
/// <b>A message stays in hand for as long as a durable flow waits in it</b>, for an answer, a timer or the lease of its
/// run: for days if need be. A consumer that awaits one message before it takes the next stands still meanwhile, and what the
/// flow waits for may be one of the jobs behind it. So handle messages side by side, and keep your hold on each of them (its
/// lock, its lease, its visibility) until its call has ended. It is what wakes the run up again when the process
/// dies. Where the broker delivers a message again after a certain time, held or not, implement
/// <see cref="IWorkerTransportInFlightLimit"/> as well.
/// </para>
/// </summary>
public interface IWorkerTransport
{
    /// <summary>Publishes a worker job for asynchronous execution.</summary>
    Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default);
}

/// <summary>
/// Wire-schema version stamp for <see cref="WorkerJobEnvelope"/>. New jobs are stamped with
/// <see cref="Current"/>. The ingress loader rejects (dead-letters) any job whose version is
/// not explicitly supported: an unrecognized producer must never silently invoke an incompatible
/// method shape. The JSON property is required.
/// </summary>
public static class WorkerJobEnvelopeSchema
{
    /// <summary>The current wire schema version written by this build.</summary>
    public const int Current = 1;

    /// <summary>
    /// Returns <c>true</c> when a job with <paramref name="entryVersion"/> is safe to execute on
    /// this build. See <see cref="RecoveryStateSchema.IsReadable"/> for the policy.
    /// </summary>
    public static bool IsReadable(int entryVersion)
        => entryVersion == Current;
}
