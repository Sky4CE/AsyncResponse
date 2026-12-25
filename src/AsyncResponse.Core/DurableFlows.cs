using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Diagnostics.CodeAnalysis;

namespace AsyncResponse;

/// <inheritdoc cref="IDurableFlows" />
internal sealed class DurableFlowService : IDurableFlows
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IAsyncResponseBuilder _builder;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly DurableFlowOptions _options;
    private readonly ILogger<DurableFlowService> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly FlowLedgerWrites? _ledgerWrites;

    /// <summary>Creates the durable-flows starter.</summary>
    public DurableFlowService(
        IServiceScopeFactory scopeFactory,
        IAsyncResponseBuilder builder,
        AsyncResponseContextPropagation propagation,
        DurableFlowOptions options,
        ILogger<DurableFlowService> logger,
        TimeProvider? timeProvider = null,
        FlowLedgerWrites? ledgerWrites = null)
    {
        _ledgerWrites = ledgerWrites;
        _scopeFactory = scopeFactory;
        _builder = builder;
        _propagation = propagation;
        _options = options;
        FlowStateConcurrency.ValidateOptions(_options);
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public async Task<string> StartAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.Interfaces)] TFlow, TInput>(
        TInput input,
        string? flowId = null,
        CancellationToken cancellationToken = default)
        where TFlow : class, IDurableFlow<TInput>
    {
        // Before the first await: a scope without async flow is current on the caller's thread only.
        var callers = CallersTransaction.Current;

        ArgumentNullException.ThrowIfNull(input);
        if (ValueTupleGuard.FindIn(typeof(TInput)) is { } tuple)
            throw new ArgumentException(ValueTupleGuard.Refusal($"The input of flow '{typeof(TFlow).Name}'", tuple), nameof(input));

        cancellationToken.ThrowIfCancellationRequested();
        var explicitId = flowId is not null;
        if (flowId is null)
        {
            flowId = $"flow-{AsyncResponseContext.GenerateCorrelationId()}";
        }
        else
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
            if (!OccurrenceIds.MayStart(flowId))
            {
                throw new ArgumentException(
                    $"Flow id '{DiagnosticText.EscapedExcerpt(flowId)}' begins with '{OccurrenceIds.Prefix}', which is reserved for the occurrences of scheduled flows. " +
                    "A run under such an id would take the place of an occurrence. Start the flow under another id; ids that come from outside need a prefix of the application's own.",
                    nameof(flowId));
            }
        }

        // Every id is validated BEFORE anything is published: the publish below is the start's
        // commit point, and a job for an id every store would reject must never leave the process.
        FlowStateConcurrency.EnsurePortableFlowId(flowId);

        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var inputJson = AsyncResponseJson.Serialize(input);
        var state = new FlowState
        {
            FlowId = flowId,
            FlowTypeName = typeof(TFlow).FullName,
            InputTypeName = typeof(TInput).FullName,
            InputJson = inputJson,
            Status = FlowRunStatus.Running,
            LastMessage = "Flow started.",
            CreatedAtUtc = now,
            UpdatedAtUtc = now,
            Revision = 0,
            Context = _propagation.Capture()
        };

        // PUBLISH FIRST, then create. The worker job carries the whole initial ledger, and
        // IDurableFlowExecutor.CreateAndExecuteAsync creates the ledger itself (insert-if-absent)
        // before executing — so the publish is the single durable commit point of a start:
        //  - a crash before the publish leaves nothing behind (the caller sees a fault and retries);
        //  - a crash after the publish leaves a job whose execution creates and runs the flow.
        // The other order (create, then publish) has an unrecoverable gap: a process dying between
        // the two leaves a committed Running ledger with Attempts = 0 that nothing will ever
        // execute, and IFlowStateStore has no enumeration for a reconciler to go find it. The
        // publish runs the retry ladder the ingress uses, and a publish that fails for good surfaces
        // the id (DurableFlowNotDispatchedException) with nothing persisted.
        var id = flowId;
        var initialStateJson = FlowStateJson.Serialize(state);
        store.ValidateCreate(flowId, state, _options.StateExpiry);

        // A caller-chosen id already bound to different work is refused BEFORE anything is
        // published. Checked only after the publish, the conflict would reach the caller with its
        // start job already queued. If the old ledger expired before that job runs, the job would
        // create the run the caller has just been told was refused, and a caller that reacts by
        // retrying under another id would run the work twice. Best-effort: a read that fails
        // publishes anyway, and the post-publish check still covers the create race.
        if (explicitId)
        {
            // Outside the caller's transaction: it is about the runs that exist, and a read that fails inside
            // would abort the transaction, which swallowing the failure does not undo.
            await callers.RunOutsideAsync(async () =>
            {
                // A current read that finds no ledger (the older run expired) binds nothing: the start
                // proceeds like a fresh one.
                if (await TryLoadBeforePublishAsync(store, id, cancellationToken).ConfigureAwait(false) is { } bound
                    && await ConfirmDifferentStartAsync<TFlow, TInput>(store, bound, inputJson, id, cancellationToken).ConfigureAwait(false) is { } current)
                {
                    EnsureIdempotentStart<TFlow, TInput>(current, inputJson, id);
                }
            }).ConfigureAwait(false);
        }

        await PublishStartAsync(
            executor => executor.CreateAndExecuteAsync(id, initialStateJson),
            id,
            callers,
            cancellationToken).ConfigureAwait(false);

        // Inside the caller's transaction the job is all there is until that commits, so the starter does not
        // write the ledger itself: it would describe a run whose job may yet be rolled back, and losing
        // the create to a faster worker aborts the whole transaction on PostgreSQL, the caller's own writes with
        // it. The worker creates the ledger from the job.
        if (callers.Exists)
        {
            SafeLog.Try((Logger: _logger, FlowId: flowId, FlowType: typeof(TFlow).Name), static s => s.Logger.LogInformation(
                "Published the start of durable flow {FlowId} ({FlowType}) in the caller's transaction; the worker that receives the job creates the run.", s.FlowId, s.FlowType));
            return flowId;
        }

        // Normally the starter's own create makes state immediately queryable and reports an
        // explicit-id conflict to this caller. Losing the race to the executor or an identical
        // start is expected. After a transient store fault the published job creates the ledger;
        // a query can return null until it does. Deterministic size/argument rejection still
        // propagates, including from custom stores whose preflight uses the no-op default.
        //
        // Past the publish nothing is interruptible (CancellationToken.None) and no store failure
        // costs the caller the id: the run WILL execute, and a StartAsync that throws after its job
        // was published hands a caller retrying with a generated id a second, independent run. Nor
        // does a logging failure: every line from here on goes through SafeLog, because a provider
        // that throws (MEL's aggregate logger rethrows a provider's failure) would do exactly that.
        bool created;
        try
        {
            created = await FlowStateConcurrency.TryCreateAsync(
                store,
                flowId,
                state,
                _options.StateExpiry,
                CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (FlowStateTooLargeException or ArgumentException))
        {
            SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogWarning(
                s.Error,
                "Durable flow {FlowId} start job is published but the starter could not write the ledger; the executor creates it when the job is picked up.",
                s.FlowId));
            return flowId;
        }

        if (created)
        {
            SafeLog.Try((Logger: _logger, FlowId: flowId, FlowType: typeof(TFlow).Name), static s => s.Logger.LogInformation(
                "Started durable flow {FlowId} ({FlowType}).", s.FlowId, s.FlowType));
            return flowId;
        }

        FlowState? existing;
        try
        {
            existing = await store.LoadAsync(flowId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogWarning(
                s.Error,
                "Durable flow {FlowId} start job is published but the existing ledger could not be read to confirm it is the same start; the executor runs the job, or drops it loudly if the id is bound to different work.",
                s.FlowId));
            return flowId;
        }

        if (existing is null)
        {
            // Lost the create to a ledger that has since expired: the published job's create wins
            // the next time round. Nothing for the caller to do.
            SafeLog.Try((Logger: _logger, FlowId: flowId), static s => s.Logger.LogWarning(
                "Durable flow {FlowId} start job is published; the existing ledger is expired and the executor re-creates it.", s.FlowId));
            return flowId;
        }

        // Throws DurableFlowIdConflictException for different work; the executor drops the
        // already-published job on the same test — after a current read, and so does this: a
        // lagging plain load showing an older run must not refuse a start the executor executes.
        existing = await ConfirmDifferentStartAsync<TFlow, TInput>(store, existing, inputJson, flowId, CancellationToken.None).ConfigureAwait(false);
        if (existing is null)
        {
            // The lagging copy showed an older run, but the current ledger is gone: the executor
            // reads currently too, finds nothing, and creates and runs this start — refusing it here
            // would tell the caller "refused" for a run that executes.
            SafeLog.Try((Logger: _logger, FlowId: flowId), static s => s.Logger.LogWarning(
                "Durable flow {FlowId} start job is published; the existing ledger is expired and the executor re-creates it.", s.FlowId));
            return flowId;
        }

        EnsureIdempotentStart<TFlow, TInput>(existing, inputJson, flowId);

        // A semantically identical retry: the published job re-enqueues the existing run
        // (completed steps skip) instead of creating a duplicate.
        SafeLog.Try((Logger: _logger, FlowId: flowId), static s => s.Logger.LogInformation(
            "Durable flow {FlowId} already exists; the start job re-enqueues the existing run instead of creating a duplicate.", s.FlowId));
        return flowId;
    }

    /// <summary>
    /// The <see cref="Exception.Data"/> key under which a start cancelled by its caller during the
    /// publish carries the flow id (see <see cref="IDurableFlows.StartAsync{TFlow, TInput}"/>).
    /// </summary>
    internal const string StartCancelledFlowIdKey = "FlowId";

    /// <summary>
    /// Publishes a start job through the ingress's retry ladder. A publish that still fails
    /// surfaces as <see cref="DurableFlowNotDispatchedException"/> carrying the id: nothing was
    /// persisted, so the caller simply retries the start (idempotent with the same id). The
    /// caller's own cancellation surfaces as an <see cref="OperationCanceledException"/> that
    /// carries the id too (message and <c>Data["FlowId"]</c>).
    /// <para>
    /// Inside the caller's transaction there is one attempt. What failed there is the transaction's as much as
    /// the publish's: PostgreSQL refuses everything after an error, and SQL Server has rolled the
    /// transaction back when it picks a deadlock victim, so a second attempt would commit the job without
    /// the writes it belongs to. The caller repeats both together.
    /// </para>
    /// </summary>
    private async Task PublishStartAsync(
        System.Linq.Expressions.Expression<Func<IDurableFlowExecutor, Task>> job,
        string flowId,
        CallersTransaction callers,
        CancellationToken cancellationToken)
    {
        try
        {
            await AsyncResponseRetry.ExecuteAsync(
                async token =>
                {
                    await callers.RunInsideAsync(() => _builder.EnqueueWorkerAsync(job, token)).ConfigureAwait(false);
                    return true;
                },
                // Only the CALLER's cancellation ends the ladder. An OperationCanceledException
                // whose token is not the caller's is a transport or SDK timeout — brokers surface
                // those as TaskCanceledException all the time — and that is exactly the transient
                // shape this retry exists for: with the whole exception type excluded, the most
                // common recoverable publish failure would get zero retries. An envelope over the
                // ingress's size budget is deterministic (the same input serializes to the same
                // length): no attempt can succeed, so it is not retried either.
                isTransient: ex => ex is not WorkerJobTooLargeException
                    && (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested),
                maxAttempts: callers.Exists ? 1 : 4,
                baseDelay: TimeSpan.FromMilliseconds(250),
                maxDelay: TimeSpan.FromSeconds(2),
                cancellationToken,
                _timeProvider).ConfigureAwait(false);
        }
        catch (WorkerJobTooLargeException ex)
        {
            // Not a dispatch failure to retry: the start job carries the initial ledger, and this
            // input serializes past what the consuming ingress accepts — it would be acknowledged
            // there without ever executing. Surfaced as itself (nothing was persisted) so the
            // caller can shrink the input or move it behind a claim check. Logged through SafeLog
            // so that what the caller catches is this exception, not a logging provider's.
            SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogError(
                s.Error,
                "Durable flow {FlowId} could not be started: its start job ({SerializedLength} UTF-16 code units) exceeds the ingress budget of {Limit}. Nothing was persisted.",
                s.FlowId,
                s.Error.SerializedLength,
                s.Error.Limit));
            throw;
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
        {
            // The CALLER cancelled — the ladder stops on its token by design — which says nothing
            // about the transport, and the documented reading is a cancellation. Wrapped as
            // DurableFlowNotDispatchedException it would log a false Error here and slip past the
            // scheduler's stop-token filter, which would log a second one and queue a re-drive for
            // a loop that is stopping.
            //
            // It still carries the id: a publish the cancellation interrupted (or an earlier
            // attempt whose failure was ambiguous) may have landed — the case the not-dispatched
            // exception's FlowId exists for — and a GENERATED id the caller never saw is its only
            // handle to dedupe a retry against that run instead of starting a second one.
            var cancelled = new OperationCanceledException(
                $"Durable flow '{flowId}' start was cancelled by its caller while its worker job was being published; the job may have been published. " +
                "Retry the start with this same flow id — an identical start is idempotent, so a job that did land is not duplicated.",
                ex,
                cancellationToken);
            cancelled.Data[StartCancelledFlowIdKey] = flowId;
            throw cancelled;
        }
        catch (Exception ex)
        {
            // Through SafeLog: a failed attempt may have landed all the same, and the exception
            // below is the only thing that hands the caller the id to retry with — a logging
            // provider that throws here would replace it with its own.
            if (callers.Exists)
            {
                SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogError(
                    s.Error,
                    "Durable flow {FlowId} could not be started: its worker job was not published in the caller's transaction, where a publish is not repeated. Roll the transaction back and repeat the whole unit of work.",
                    s.FlowId));
                throw DurableFlowNotDispatchedException.InTransaction(flowId, ex);
            }

            SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogError(
                s.Error,
                "Durable flow {FlowId} could not be started: its worker job was not published after retries. Nothing was persisted; retry the start (idempotent with this id).",
                s.FlowId));
            throw new DurableFlowNotDispatchedException(flowId, ex);
        }
    }

    /// <inheritdoc />
    public async Task ResumeAsync(string flowId, CancellationToken cancellationToken = default)
    {
        // Before the first await (see StartAsync).
        var callers = CallersTransaction.Current;
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        // The run is read, and its suspension lifted, outside the caller's transaction. Read inside, the row could stay
        // locked against the write from outside for as long as that transaction is open.
        using var outside = DurableFlowContext.LeaveAmbientTransaction();
        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

        // Read currently: no write follows that would notice an older copy, which a plain load may serve (a Cosmos
        // session read from another process). One from before the run was suspended would leave it suspended behind a
        // wake-up that is ignored. One of the finished run that had this id before would drop the resume, with the run
        // left Running and nothing queued. A null look falls back to a plain load: a test double that mocks the
        // store (Moq answers the default interface member with null) must not make a run unknown.
        var state = await store.LoadCurrentAsync(flowId, cancellationToken).ConfigureAwait(false)
            ?? await store.LoadAsync(flowId, cancellationToken).ConfigureAwait(false);

        var status = state?.Status;
        var lifts = status is FlowRunStatus.Suspended;
        if (lifts)
            status = await ChangeStatusAsync(store, flowId, FlowRunStatus.Suspended, FlowRunStatus.Running, cancellationToken).ConfigureAwait(false);

        if (status is null)
            throw new InvalidOperationException($"No flow state found for '{flowId}' (unknown or expired).");

        if (status != FlowRunStatus.Running)
        {
            SafeLog.Try((Logger: _logger, FlowId: flowId, Status: status), static s => s.Logger.LogDebug(
                "Durable flow {FlowId} is already {Status}; ignoring resume.", s.FlowId, s.Status));
            return;
        }

        // Once the suspension is lifted, that stays, so the wake-up has to follow, whatever becomes of the caller's
        // transaction or token. Without one to lift, it is a job like any other.
        var id = flowId;
        Task WakeUpAsync()
            => _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(
                executor => executor.ExecuteAsync(id),
                lifts ? CancellationToken.None : cancellationToken);
        await (lifts ? WakeUpAsync() : callers.RunInsideAsync(WakeUpAsync)).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<bool> SuspendAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        // The answer is about the run, not about the caller's transaction. And a write that waited in one would hold up
        // the lease and the checkpoints of an execution that is under way.
        using var outside = DurableFlowContext.LeaveAmbientTransaction();
        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

        return await ChangeStatusAsync(store, flowId, FlowRunStatus.Running, FlowRunStatus.Suspended, cancellationToken).ConfigureAwait(false)
            is FlowRunStatus.Suspended;
    }

    /// <summary>
    /// Sets the run from one status to the other and returns the status it has then, which is another one still where it was
    /// not in <paramref name="from"/>; <c>null</c> when there is no such run. Written past the lease of an execution that is
    /// under way, whose next checkpoint is refused for it.
    /// </summary>
    private async Task<FlowRunStatus?> ChangeStatusAsync(
        IFlowStateStore store,
        string flowId,
        FlowRunStatus from,
        FlowRunStatus to,
        CancellationToken cancellationToken)
    {
        FlowRunStatus? status = null;
        var changed = false;

        // Read currently: that the run is in another status is concluded without a write.
        var found = await FlowStateConcurrency.MutateAsync(
            new CurrentReadFlowStateStore(store),
            flowId,
            _options.StateExpiry,
            _timeProvider,
            state =>
            {
                changed = state.Status == from;
                if (changed)
                    state.Status = to;
                status = state.Status;
                return changed;
            },
            cancellationToken,
            FlowStateConcurrency.MakeRoom).ConfigureAwait(false);
        if (!found)
            return null;

        if (changed)
        {
            // An execution that waits in this process looks at the ledger now, not at its next turn.
            _ledgerWrites?.Announce(flowId);
            SafeLog.Try((Logger: _logger, FlowId: flowId, From: from, To: to), static s => s.Logger.LogInformation(
                "Durable flow {FlowId} has been set from {From} to {To} through IDurableFlows.", s.FlowId, s.From, s.To));
        }

        return status;
    }

    /// <inheritdoc />
    public async Task<FlowState?> GetStateAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();
        return await store.LoadAsync(flowId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The ledger already under <paramref name="flowId"/>, or <c>null</c> when absent or unreadable (best-effort).</summary>
    private async Task<FlowState?> TryLoadBeforePublishAsync(IFlowStateStore store, string flowId, CancellationToken cancellationToken)
    {
        try
        {
            return await store.LoadAsync(flowId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogDebug(
                s.Error, "Durable flow {FlowId} could not be read before its start was published; publishing anyway.", s.FlowId));
            return null;
        }
    }

    /// <summary>
    /// A plain load that shows the id bound to different work may be a lagging copy
    /// (<see cref="IFlowStateStore.LoadCurrentAsync"/>): re-reads it currently before it is used to
    /// refuse the start. A failed current read keeps the plain answer; an empty one returns
    /// <c>null</c> — nothing is bound to the id any more (the executor's start path reads it the same way).
    /// </summary>
    private async Task<FlowState?> ConfirmDifferentStartAsync<TFlow, TInput>(
        IFlowStateStore store,
        FlowState existing,
        string requestedInputJson,
        string flowId,
        CancellationToken cancellationToken)
    {
        if (FlowStateConcurrency.IsSameStart(existing, typeof(TFlow).FullName, typeof(TInput).FullName, requestedInputJson, FlowStateJson.InputEquivalent<TInput>))
            return existing;

        try
        {
            return await store.LoadCurrentAsync(flowId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try((Logger: _logger, Error: ex, FlowId: flowId), static s => s.Logger.LogDebug(
                s.Error, "Durable flow {FlowId} could not be re-read currently before its start was judged against the existing ledger.", s.FlowId));
            return existing;
        }
    }

    private static void EnsureIdempotentStart<TFlow, TInput>(
        FlowState existing,
        string requestedInputJson,
        string flowId)
    {
        if (FlowStateConcurrency.IsSameStart(existing, typeof(TFlow).FullName, typeof(TInput).FullName, requestedInputJson, FlowStateJson.InputEquivalent<TInput>))
            return;

        throw new DurableFlowIdConflictException(
            $"Durable flow id '{flowId}' is already bound to a different flow type or input. " +
            "Idempotent retries must use the same TFlow, TInput, and semantically identical input value.");
    }

}
