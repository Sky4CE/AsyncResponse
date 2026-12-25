using System.Diagnostics.CodeAnalysis;

namespace AsyncResponse;

/// <summary>
/// Starts and manages durable flows (<see cref="IDurableFlow{TInput}"/>). Registered only when the
/// application explicitly selects an atomic flow-state store, for example with
/// <c>WithInMemoryDurableFlows()</c> or a provider-backed durable-flow package.
/// </summary>
public interface IDurableFlows
{
    /// <summary>
    /// Creates a flow run and enqueues its execution on the worker transport. Returns the flow id.
    /// The publish of the start job is the commit point: the job carries the initial ledger and its
    /// execution creates the run if the starter's own ledger write never happened, so a process that
    /// dies mid-start leaves either nothing or a run that executes — never a committed ledger that
    /// nothing will ever wake. Built-in stores validate deterministic creation constraints before
    /// publication. Normally the ledger exists when this method returns; after a transient store
    /// fault it may remain absent until the published job creates it.
    /// <para>
    /// Pass a non-empty <paramref name="flowId"/> to make the start idempotent: starting an id that
    /// already exists with the same flow type and semantically identical input re-enqueues the
    /// existing run (which skips completed steps). Reusing the id for different work is rejected —
    /// before anything is published when the existing ledger can be read up front.
    /// </para>
    /// <para>
    /// All runs share one namespace. Put a prefix of the application's own in front of an id that comes from
    /// outside, or its sender can name the runs of others.
    /// </para>
    /// <para>
    /// The publish of the start job is the start's commit point. Once it succeeded, a cancelled
    /// <paramref name="cancellationToken"/> no longer interrupts the method, and a store failure
    /// while creating or reading the ledger is logged, not thrown — the job creates and runs the
    /// flow when it is picked up — so the id is returned. Two outcomes still throw after the
    /// publish, because the published job will not run the flow either: a
    /// <see cref="DurableFlowIdConflictException"/> when the id turns out to be bound to different
    /// work only at the create that follows the publish (a concurrent start with other input won
    /// the race, or the up-front read failed; the job is dropped on the same test when it runs),
    /// and a deterministic rejection of the initial ledger by a store whose
    /// <see cref="IFlowStateStore.ValidateCreate"/> did not catch it before the publish
    /// (<see cref="FlowStateTooLargeException"/>, <see cref="ArgumentException"/>; the job fails
    /// the same way and is dead-lettered by the worker transport).
    /// </para>
    /// <para>
    /// Inside an ambient transaction (a <c>TransactionScope</c>) only the start job is written: it commits or
    /// rolls back with the caller's own writes on a transport that joins the transaction. A failed publish is
    /// not repeated, and the ledger does not exist until a worker has received the job. A start that turns out
    /// to be bound to different work only then is dropped by the worker, with an error in its log.
    /// </para>
    /// </summary>
    /// <typeparam name="TFlow">The flow class; must be registered in DI and resolvable by its persisted type name.</typeparam>
    /// <typeparam name="TInput">The flow input, persisted as JSON with the flow state.</typeparam>
    /// <exception cref="ArgumentException">
    /// <typeparamref name="TInput"/> is a value tuple or holds one, whose items JSON does not store; use a
    /// record with named properties. Or
    /// <paramref name="flowId"/> is empty or whitespace, or not portable across the stores: longer
    /// than 400 UTF-16 code units or the portable UTF-8 byte budget, ill-formed UTF-16, containing
    /// <c>/</c>, <c>\</c>, <c>?</c>, <c>#</c>, control characters, line or paragraph separators (U+2028, U+2029) or
    /// controls of the writing direction (such as U+200E), or beginning or ending with a space. Or it
    /// begins with <c>sched:</c>, which is reserved for the occurrences of scheduled flows.
    /// Rejected before anything is published.
    /// </exception>
    /// <exception cref="InvalidOperationException"><paramref name="flowId"/> already belongs to different work.</exception>
    /// <exception cref="DurableFlowNotDispatchedException">
    /// The start job could not be published to the worker transport, even after retries (or at the first
    /// attempt, inside an ambient transaction). Nothing
    /// was persisted — the publish is the start's commit point (the job carries the initial ledger
    /// and its execution creates the run), so no orphaned <see cref="FlowRunStatus.Running"/> ledger
    /// is left behind. <see cref="DurableFlowNotDispatchedException.FlowId"/> carries the id the
    /// start would have used (including a generated one) so a retry can stay idempotent:
    /// <code>
    /// try
    /// {
    ///     return await flows.StartAsync&lt;ProvisioningFlow, ProvisionRequest&gt;(request);
    /// }
    /// catch (DurableFlowNotDispatchedException ex)
    /// {
    ///     // Idempotent: if the publish did land after all, the same id dedupes against that run.
    ///     return await flows.StartAsync&lt;ProvisioningFlow, ProvisionRequest&gt;(request, ex.FlowId);
    /// }
    /// </code>
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the start job was published. It
    /// ends the publish retry ladder as a cancellation, not as
    /// <see cref="DurableFlowNotDispatchedException"/>. A cancellation that interrupts the publish
    /// is still ambiguous — the job may have landed — so the exception names the flow id in its
    /// message and carries it (including a generated one) in <c>Exception.Data["FlowId"]</c>:
    /// retry with that id and the start stays idempotent.
    /// </exception>
    /// <exception cref="FlowStateTooLargeException">
    /// The initial ledger exceeds the selected store's size budget. Built-in stores reject this
    /// before the start job is published. Keep large inputs in application storage and pass keys.
    /// </exception>
    /// <exception cref="WorkerJobTooLargeException">
    /// The start job — which carries the serialized initial ledger, input included — exceeds the
    /// ingress's <c>AsyncResponseOptions.MaxInboundMessageChars</c> budget; the consuming ingress
    /// would acknowledge it without ever executing it. Deterministic, so not retried and not
    /// wrapped; nothing was persisted. Shrink the input or pass a reference to it.
    /// </exception>
    Task<string> StartAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.Interfaces)] TFlow, TInput>(
        TInput input,
        string? flowId = null,
        CancellationToken cancellationToken = default)
        where TFlow : class, IDurableFlow<TInput>;

    /// <summary>
    /// Re-enqueues execution of an existing run — completed steps are skipped and the in-flight
    /// awaited step re-attaches — and lifts its suspension first, if it has one
    /// (<see cref="SuspendAsync"/>). No-op for runs that already succeeded or failed.
    /// <para>
    /// The status is written before the wake-up is published. When this throws for a suspended run, or the process
    /// ends in between, the run may read <see cref="FlowRunStatus.Running"/> with nothing queued for it: call it again.
    /// </para>
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// No ledger exists for <paramref name="flowId"/> (unknown or expired id). A ledger that exists but
    /// cannot be read throws <see cref="FlowStateUnreadableException"/> (also an
    /// <see cref="InvalidOperationException"/>): the run is still there, so do not treat it as gone.
    /// </exception>
    Task ResumeAsync(string flowId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets a run aside until <see cref="ResumeAsync"/>: its status becomes <see cref="FlowRunStatus.Suspended"/>, and
    /// nothing goes on with it. Wake-ups and failure signals are ignored meanwhile; the answer to a step that is
    /// waiting is stored in the ledger, and the run goes on from it once it is resumed.
    /// <para>
    /// An execution that is under way is not interrupted. One that waits for an answer gives up when it next looks
    /// at its ledger, within 15 minutes. One that is at work does so at its next checkpoint, which is refused: what it
    /// has done since its last one is done again after the resume.
    /// </para>
    /// <para>
    /// The ledger of a suspended run expires like that of an idle one, <c>DurableFlowOptions.StateExpiry</c> after its last
    /// write or later, where the wait it was in needs that.
    /// </para>
    /// <para>
    /// The write is never part of an ambient transaction. The default of this interface member throws
    /// <see cref="NotSupportedException"/>, for implementations of the application's that do not forward it.
    /// </para>
    /// </summary>
    /// <returns>
    /// Whether the run is suspended now, by this call or an earlier one. <c>false</c> when there is no such run, or it has
    /// succeeded or failed.
    /// </returns>
    /// <exception cref="FlowStateUnreadableException">
    /// A ledger exists for <paramref name="flowId"/> but cannot be read by this build: the run is not suspended.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// The run wrote its own checkpoints between each read and write of this call, several times in a row: call it again.
    /// </exception>
    Task<bool> SuspendAsync(string flowId, CancellationToken cancellationToken = default)
        => Task.FromException<bool>(new NotSupportedException($"This {nameof(IDurableFlows)} does not implement {nameof(SuspendAsync)}."));

    /// <summary>Loads a snapshot of the flow run's state, or <c>null</c> when unknown or expired.</summary>
    /// <exception cref="FlowStateUnreadableException">
    /// A ledger exists for <paramref name="flowId"/> but cannot be read by this build (for example a
    /// corrupt or newer-schema document): the run is still there, so do not treat it as gone.
    /// </exception>
    Task<FlowState?> GetStateAsync(string flowId, CancellationToken cancellationToken = default);
}
