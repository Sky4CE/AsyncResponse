namespace AsyncResponse;

/// <summary>
/// Persists durable-flow ledgers with the atomic operations required for safe multi-replica
/// execution. Implementations must provide insert-if-absent creation, revision-checked updates,
/// and renewable owner-fenced execution leases.
/// <para>
/// Members may be called concurrently, on one instance too, and while flow code is running. The lease is
/// renewed on a timer, for a store that is not a singleton through an instance from a scope of its own; a
/// ledger look during an awaited step, or a call the engine has stopped waiting for, can overlap the next call
/// on the execution's own instance. Do not keep a <c>DbContext</c> or an open connection in the store: take
/// an <c>IDbContextFactory</c>, or open one per call.
/// </para>
/// <para>
/// Every member has to end by itself, with an exception where the backend does not answer. The engine puts a
/// time limit on the renewal and the release of the lease only. A load or a checkpoint that never returns keeps
/// its execution open for as long as the process lives, and the renewals beside it keep every other replica from
/// taking the run over.
/// </para>
/// <para>
/// A store may choose its database by an ambient value that an <see cref="IAsyncResponseContextPropagator"/>
/// carries, such as the tenant. A run is looked up, and its lease held, under the context its worker job
/// brought along, which is that of whoever published the job. It is executed, and its checkpoints are written,
/// under the context captured at its start (<see cref="FlowState.Context"/>). Both must lead to the same
/// database: start, suspend and resume a run under its tenant, and do not change the tenant in flow code.
/// </para>
/// </summary>
public interface IFlowStateStore
{
    /// <summary>
    /// Checks deterministic creation constraints, including the serialized state-size budget,
    /// without writing state or contacting external infrastructure. The starter calls this before
    /// publishing its start job. Implementations must still validate actual writes; this is not a
    /// reservation. The default is a no-op for compatibility with application-owned stores.
    /// </summary>
    /// <exception cref="FlowStateTooLargeException">The initial state exceeds the store's budget.</exception>
    void ValidateCreate(string flowId, FlowState state, TimeSpan ttl) { }

    /// <summary>Atomically creates a new flow ledger; returns false when the id already exists.</summary>
    Task<bool> TryCreateAsync(
        string flowId,
        FlowState state,
        TimeSpan ttl,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Loads the state of one flow run, or <c>null</c> when the run is genuinely gone — unknown,
    /// pruned, or expired. A row that exists but cannot be interpreted — malformed JSON, an
    /// unknown schema version, a revision inside the JSON that disagrees with the stored one, a
    /// flow id inside the JSON that is not the key — is <em>not</em> absence and must throw
    /// <see cref="FlowStateUnreadableException"/>: callers acknowledge a wake-up on <c>null</c>,
    /// so reporting a live-but-unreadable ledger that way strands the run.
    /// <para>
    /// For the same reason <c>null</c> must be authoritative even in a store whose plain reads can
    /// miss a present ledger: such a store confirms absence (and expiry) before reporting it, and
    /// throws when it cannot. The Cosmos DB store asks the container's write path; the MongoDB store
    /// repeats the read with <c>linearizable</c> read concern. A load that finds a ledger may still be
    /// an older copy — the revision and lease fences correct that, and
    /// <see cref="LoadCurrentAsync"/> covers the decisions that have no fence behind them.
    /// </para>
    /// </summary>
    /// <exception cref="FlowStateUnreadableException">The ledger exists but is uninterpretable or inconsistent.</exception>
    Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Loads the state of one flow run like <see cref="LoadAsync"/>, guaranteed to reflect every
    /// write the store acknowledged before the call — including another process's. The engine asks
    /// for it where a load's answer lets it acknowledge a delivery WITHOUT writing: a recovered
    /// response that was not checkpointed — it matches no pending step, or the run reads finished —
    /// a failure signal that did not fail the run (no step pending on its correlation id, or a run
    /// that does not read <see cref="FlowRunStatus.Running"/>), a wake-up of a run that
    /// does not read <see cref="FlowRunStatus.Running"/>, <see cref="IDurableFlows.ResumeAsync"/> (another
    /// process may just have suspended the run), <see cref="IDurableFlows.SuspendAsync"/>, a
    /// re-attaching awaited step deciding that
    /// no recovery completed it, a parked child's ancestor walk deciding an ancestor needs no longer
    /// retention. A parent awaiting a child flow reads the CHILD through it too: the parent validates
    /// what it reads and memoizes a terminal child into its own ledger, and that write's fences cover
    /// the parent's ledger, not the child's. A decision that ends in a revision- or lease-fenced write is
    /// corrected by the fence when its read was stale; these have no fence behind them, and a stale
    /// copy drops the payload, the failure, the wake-up or the resume for good — or, for a child,
    /// settles the parent's step on the previous run's outcome. Terminal statuses
    /// are no exception: a finished run's id can be reused (its ledger deleted, a new run started
    /// under the same id), and an older copy then shows the previous run while the new one waits. A start
    /// job whose create reported an existing ledger also re-reads through it when its plain load
    /// finds no ledger or one bound to different work, so a lagging copy neither hides the starter's
    /// fresh create from it nor drops the start; and an execution whose caller cancelled a
    /// checkpoint mid-write reads through it once, before its next step, to settle whether that
    /// write committed.
    /// <para>
    /// One caller asks on a schedule: every awaited step that is waiting for its response, one minute
    /// into the wait and then at doubling gaps of at most fifteen minutes, to find a response that
    /// recovery checkpointed in another process, or a run that someone else ended. That is about a
    /// hundred of these reads a day for each step that waits that long.
    /// </para>
    /// <para>
    /// The default is <see cref="LoadAsync"/>, which is already current in every store whose reads
    /// cannot return an older copy of a present ledger (SQLite, DynamoDB with consistent reads). A
    /// store whose reads can lag behind another process's writes overrides it. The stores for a
    /// database server take the answer only from a server that takes writes, since a connection may
    /// have ended up on a standby; the Cosmos DB store confirms on the container's write path first,
    /// and the MongoDB store reads linearizably (a deposed primary can still serve a plain read that
    /// misses a majority-acknowledged write).
    /// </para>
    /// </summary>
    /// <exception cref="FlowStateUnreadableException">The ledger exists but is uninterpretable or inconsistent.</exception>
    Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadAsync(flowId, cancellationToken);

    /// <summary>
    /// Atomically replaces a ledger when its stored revision matches <paramref name="expectedRevision"/>.
    /// When <paramref name="leaseId"/> is supplied, that same unexpired execution lease must own
    /// the ledger. The supplied state's revision is the new revision to persist.
    /// <para>
    /// <c>false</c> means that somebody else's write came first. A store whose client library may send
    /// the write a second time, after a lost reply, answers <c>true</c> when the stored ledger is
    /// exactly the one this call sent: the engine takes <c>false</c> for a lost race and gives the
    /// execution up.
    /// </para>
    /// </summary>
    Task<bool> TryUpdateAsync(
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically acquires an execution lease that is expired or unowned, or that <paramref name="leaseId"/> owns
    /// already: the engine repeats an acquire whose answer was lost.
    /// </summary>
    Task<bool> TryAcquireLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    /// <summary>Renews an unexpired lease owned by <paramref name="leaseId"/>.</summary>
    Task<bool> TryRenewLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    /// <summary>Releases the lease when it is still owned by <paramref name="leaseId"/>.</summary>
    Task ReleaseLeaseAsync(
        string flowId,
        string leaseId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reports the execution lease currently persisted for <paramref name="flowId"/> — the raw
    /// owner and expiry, without judging whether it has lapsed. Returns
    /// <see cref="FlowLeaseObservation.Unheld"/> when no lease is held (or the ledger is absent),
    /// and <c>null</c> when this store cannot report leases at all, which is the default for
    /// compatibility with application-owned stores.
    /// <para>
    /// A wake-up that finds the lease held uses this to tell a live holder from a dead one: a
    /// lease whose owner or expiry changes while the wake-up waits was acquired or renewed by a
    /// live worker, so the wake-up is a duplicate — unless the lease records the wake-up's own job
    /// (a broker redelivering a job whose handler is still running), which is never acknowledged as
    /// one; a lease that never changes belongs to a dead holder and is waited out to its
    /// <em>persisted</em> expiry, whatever lease duration issued it. A store that returns
    /// <c>null</c> gives the engine no such evidence, so a wake-up that cannot acquire the lease
    /// within its own lease window is never acknowledged: it fails with
    /// <see cref="DurableFlowLeaseContendedException"/> and the worker transport redelivers it.
    /// </para>
    /// </summary>
    Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
        => Task.FromResult<FlowLeaseObservation?>(null);

    /// <summary>Deletes the state of one flow run; <c>true</c> when an entry was removed.</summary>
    Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default);
}
