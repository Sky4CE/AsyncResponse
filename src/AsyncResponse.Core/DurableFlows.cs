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

    /// <summary>Creates the durable-flows starter.</summary>
    public DurableFlowService(
        IServiceScopeFactory scopeFactory,
        IAsyncResponseBuilder builder,
        AsyncResponseContextPropagation propagation,
        DurableFlowOptions options,
        ILogger<DurableFlowService> logger,
        TimeProvider? timeProvider = null)
    {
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
            flowId = $"flow-{AsyncResponseContext.GenerateCorrelationId()}";
        else
            ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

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
        // The previous order (create, then publish) had an unrecoverable gap: a process dying
        // between the two left a committed Running ledger with Attempts = 0 that nothing would
        // ever execute, and IFlowStateStore has no enumeration for a reconciler to go find it.
        // The publish still runs the retry ladder the ingress uses, and a publish that fails for
        // good surfaces the id (DurableFlowNotDispatchedException) — now with nothing persisted.
        var id = flowId;
        var initialStateJson = FlowStateJson.Serialize(state);
        store.ValidateCreate(flowId, state, _options.StateExpiry);

        // A caller-chosen id already bound to different work is refused BEFORE anything is
        // published. Checked only after the publish, the conflict reached the caller while its start
        // job was already queued — and if the old ledger expired before that job ran, the job
        // created the run the caller had just been told was refused (a caller that reacted by
        // retrying under another id then ran the work twice). Best-effort: a read that fails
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
        // costs the caller the id: the run WILL execute, and a StartAsync that threw after its job
        // was published handed a caller retrying with a generated id a second, independent run.
        // Nor does a logging failure: every line from here on goes through SafeLog, because a
        // provider that throws (MEL's aggregate logger rethrows a provider's failure) did exactly
        // that — the start was published, the ledger created, and the caller got the logger's
        // exception instead of the id.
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
                // shape this retry exists for. Excluding the whole exception type meant the most
                // common recoverable publish failure got zero retries. An envelope over the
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
            // about the transport: wrapped as DurableFlowNotDispatchedException it logged a false
            // Error here, and the scheduler, whose stop-token filter it slipped past, logged a
            // second one and queued a re-drive for a loop that was stopping. The documented
            // reading is a cancellation.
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
            // provider that throws here replaced it with its own.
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
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

        var state = await store.LoadAsync(flowId, cancellationToken).ConfigureAwait(false);

        // Ignoring the resume writes nothing, so no fence corrects a stale read behind it (the
        // executor's ResumeAsync does the same): a store whose loads can serve an older copy of a
        // present ledger (Cosmos session reads from another process) may still show the Suspended
        // run an operator has just set back to Running — the documented un-park is exactly this
        // call — and the resume was dropped with the run left Running and nothing queued. A null
        // look falls back to the first read: a ledger that vanished in between makes ignoring the
        // resume harmless, and a test double mocking the store (Moq answers the default interface
        // member with null) keeps ignoring a finished run instead of reporting it unknown.
        if (state is not null && state.Status != FlowRunStatus.Running)
            state = await store.LoadCurrentAsync(flowId, cancellationToken).ConfigureAwait(false) ?? state;

        if (state is null)
            throw new InvalidOperationException($"No flow state found for '{flowId}' (unknown or expired).");

        if (state.Status != FlowRunStatus.Running)
        {
            SafeLog.Try((Logger: _logger, FlowId: flowId, state.Status), static s => s.Logger.LogDebug(
                "Durable flow {FlowId} is already {Status}; ignoring resume.", s.FlowId, s.Status));
            return;
        }

        var id = flowId;
        await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(
            executor => executor.ExecuteAsync(id),
            cancellationToken).ConfigureAwait(false);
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
