using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;

namespace AsyncResponse;

/// <summary>
/// Executes durable flow runs. Its methods are the durable targets behind every flow: worker jobs
/// carry <see cref="ExecuteAsync"/>, and awaited steps register <see cref="RecoverAsync"/> /
/// <see cref="FailAsync(string, System.Exception, string)"/> as their lost-subscriber callbacks — invoked by whichever process
/// receives a late response, possibly a different deployment.
/// <para>
/// <b>Naming contract:</b> like all recovery callbacks, these targets are persisted as
/// interface/method name strings and live in stores for up to the configured expiry. The
/// interface and method names must stay stable across deployments.
/// </para>
/// </summary>
public interface IDurableFlowExecutor
{
    /// <summary>
    /// Runs the flow body for <paramref name="flowId"/> from the top: completed steps skip via
    /// their checkpoints, the in-flight awaited step re-attaches. No-op for terminal runs.
    /// </summary>
    Task ExecuteAsync(string flowId);

    /// <summary>
    /// Start target: the job <see cref="IDurableFlows.StartAsync{TFlow,TInput}"/> publishes. Creates
    /// the ledger from the serialized initial state the job carries when no ledger exists yet
    /// (insert-if-absent), then runs <see cref="ExecuteAsync"/>. The publish of this job — not the
    /// starter's own ledger write — is the start's commit point: a process that dies after the
    /// publish leaves a job whose execution creates the run, never a committed ledger that nothing
    /// will ever execute. An existing ledger for the same flow type and semantically identical
    /// input is executed as an idempotent re-start; one bound to different work is logged and the
    /// job dropped (the starter already reported the conflict to its caller, unless it started the flow
    /// inside a transaction). A start job whose
    /// carried state was created longer ago than <c>DurableFlowOptions.StateExpiry</c> and that
    /// finds no ledger is a replay of a run that has finished and expired: it is logged at Error
    /// and dropped rather than re-created, which would re-execute every completed step.
    /// The carried state must be that of a new run: one that claims attempts, steps, values, a parent flow
    /// or another status than <see cref="FlowRunStatus.Running"/> is refused with an exception.
    /// </summary>
    Task CreateAndExecuteAsync(string flowId, string initialStateJson);

    /// <summary>
    /// Lost-subscriber resume target: re-enqueues <see cref="ExecuteAsync"/> on the worker
    /// transport (never runs the flow inline on a publisher's dispatch path).
    /// </summary>
    Task ResumeAsync(string flowId);

    /// <summary>
    /// Lost-subscriber success target: checkpoints the terminal payload into the matching pending
    /// step before re-enqueueing execution, so recovery does not wait for a consumed correlation id.
    /// A step that already faulted on <paramref name="correlationId"/> (it timed out, or its wait
    /// failed) is not pending on it any more: the late payload is not checkpointed into it — flow
    /// code may already have caught the fault and moved on — and the step restarts fresh instead.
    /// </summary>
    Task RecoverAsync(string flowId, object payload, string correlationId);

    /// <summary>Lost-subscriber failure target: marks the run terminally <see cref="FlowRunStatus.Failed"/>.</summary>
    Task FailAsync(string flowId, Exception exception);

    /// <summary>
    /// Correlation-scoped lost-subscriber failure target: marks the run terminally
    /// <see cref="FlowRunStatus.Failed"/> only while a step is still pending on
    /// <paramref name="correlationId"/>. A failure for a correlation id the flow has since settled
    /// or superseded (a dead worker's registration outliving the replacement's, a late error for a
    /// step that already restarted fresh, or one that already faulted on that id — timed out and
    /// caught by a best-effort flow, or about to restart from the transport's retry) is stale and
    /// is ignored — the same scoping <see cref="RecoverAsync"/> applies to the success target.
    /// </summary>
    Task FailAsync(string flowId, Exception exception, string correlationId);
}

/// <inheritdoc cref="IDurableFlowExecutor" />
internal sealed class DurableFlowExecutor : IDurableFlowExecutor
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IAsyncResponseBuilder _builder;
    private readonly IAsyncResponseSubscriber _subscriber;
    private readonly IRecoverableAsyncResponseSubscriber? _recoverableSubscriber;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly DurableFlowOptions _options;
    private readonly ILogger<DurableFlowExecutor> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly IDurableFlowExecutionObserver[] _observers;
    private readonly IWorkerTransport? _workerTransport;
    private readonly TimeSpan? _channelDefaultWaitTimeout;
    private readonly Dictionary<(string FlowType, string? InputType), DurableFlowRegistration> _registrations;
    private readonly IServiceScopeFactory? _renewalScopes;
    private readonly CancellationToken _hostStopping;
    private readonly CancellationToken _handOverDue;

    // The runs that this process has left to the next one at its stop, before their step had sent its request.
    private readonly ConcurrentDictionary<string, bool> _leftAtStop = new(StringComparer.Ordinal);

    // Shared with whoever else in the process writes a ledger from outside its execution.
    private readonly FlowLedgerWrites _ledgerWrites;

    // The deliveries of this process that wait for a flow store which is away.
    private readonly DeliveriesWithoutStore _withoutStore;

    // The leases whose holder is known to be executing the very job that was delivered here once more. On some brokers
    // that is one delivery every few minutes for each flow that waits.
    private readonly OncePerKey _reportedHolders = new(capacity: 4096);

    // The wake-ups that this process has published once more while their run was held, by the latest copy of each.
    private readonly JobCopies _copies = new(capacity: 4096);

    /// <summary>Creates the flow executor.</summary>
    public DurableFlowExecutor(
        IServiceScopeFactory scopeFactory,
        IAsyncResponseBuilder builder,
        IAsyncResponseSubscriber subscriber,
        IRecoverableAsyncResponseSubscriber? recoverableSubscriber,
        AsyncResponseContextPropagation propagation,
        DurableFlowOptions options,
        ILogger<DurableFlowExecutor> logger,
        IEnumerable<DurableFlowRegistration>? registrations = null,
        Microsoft.Extensions.Hosting.IHostApplicationLifetime? hostLifetime = null,
        TimeProvider? timeProvider = null,
        IEnumerable<IDurableFlowExecutionObserver>? observers = null,
        TimeSpan? hostShutdownTimeout = null,
        TimeSpan? handlerStopWait = null,
        IWorkerTransport? workerTransport = null,
        TimeSpan? channelDefaultWaitTimeout = null,
        bool storeIsSingleton = false,
        FlowLedgerWrites? ledgerWrites = null)
    {
        _ledgerWrites = ledgerWrites ?? new FlowLedgerWrites();
        _workerTransport = workerTransport;
        // One singleton serves every caller at once anyway; any other store may be tied to the execution's
        // scope, which the flow's own code is using while the lease is renewed (see FlowExecutionLease).
        _renewalScopes = storeIsSingleton ? null : scopeFactory;
        _channelDefaultWaitTimeout = channelDefaultWaitTimeout;
        _scopeFactory = scopeFactory;
        _builder = builder;
        _subscriber = subscriber;
        _recoverableSubscriber = recoverableSubscriber;
        _propagation = propagation;
        _options = options;
        FlowStateConcurrency.ValidateOptions(_options);
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _withoutStore = new DeliveriesWithoutStore(_logger, _timeProvider);
        _handOverDue = HandOverDue(hostLifetime?.ApplicationStopping ?? CancellationToken.None, hostShutdownTimeout ?? DefaultHostShutdownTimeout, handlerStopWait, _timeProvider);
        _observers = observers?.ToArray() ?? [];
        _hostStopping = hostLifetime?.ApplicationStopping ?? CancellationToken.None;
        _registrations = [];
        foreach (var registration in registrations ?? [])
        {
            // Last registration wins, matching DI's usual override semantics. Keyed by type
            // identity (TypeNameIdentity): a generic flow class persisted by a build whose argument
            // assemblies carried another version still finds its registration. And by the input type, because a
            // class may accept several, and the registration for one of them cannot execute a run that has another.
            // The entry without one is for ledgers that do not record their input type.
            var flowType = TypeNameIdentity.Normalize(registration.FlowTypeFullName)!;
            _registrations[(flowType, TypeNameIdentity.Normalize(registration.InputTypeFullName))] = registration;
            _registrations[(flowType, null)] = registration;
        }
    }

    /// <summary>
    /// The registration for exactly this flow class and input type, or <c>null</c>: the run is then executed by
    /// reflection, which has its own check of whether the class takes the input.
    /// </summary>
    private DurableFlowRegistration? FindRegistration(FlowState state)
        => state.FlowTypeName is { } flowTypeName
            ? _registrations.GetValueOrDefault((TypeNameIdentity.Normalize(flowTypeName)!, TypeNameIdentity.Normalize(state.InputTypeName)))
            : null;

    /// <summary>
    /// A flow id or correlation id as it may appear in a log line or a message. It arrives as an argument of
    /// a job, so whoever can write to the worker stream chooses it: raw, it could end the line and write
    /// another, or fill the log with megabytes. An ordinary id reads as it is.
    /// </summary>
    private static string Quoted(string? id)
        => id is null ? string.Empty : DiagnosticText.EscapedExcerpt(id, DurableFlowOptions.MaxFlowIdLength);

    /// <inheritdoc />
    public Task ExecuteAsync(string flowId)
        => KeepingAMessageAsync(flowId, delivery => ExecuteCoreAsync(flowId, delivery));

    /// <summary>One delivery of a wake-up or a start, for as long as it is in hand.</summary>
    private sealed class Delivery(DateTime startedUtc)
    {
        /// <summary>
        /// When its handler started, before any lease-contention wait, so an in-process timer can tell how much of the broker's
        /// in-flight ceiling the delivery has already used.
        /// </summary>
        public DateTime StartedUtc => startedUtc;

        /// <summary>The ledger of its run, once that is in hand as well.</summary>
        public FlowState? Run { get; set; }
    }

    /// <summary>
    /// Works on a wake-up or a start, and sees to it that the run is not left without a message. Some brokers drop one at some
    /// age, in whosever hands it is (<see cref="DeliverySlot.MessageEndsUtc"/>). A delivery that fails after that does not come
    /// back, and nobody hears of it: the run would stand still for good, with the answer in its ledger perhaps that this process
    /// has held for a flow store which was away. So a copy takes the place of a message that has ended in hand, under the same
    /// rule as every other (<see cref="MayHaveFreshMessage"/>). One that had ended before says that a clock is wrong, and is
    /// given back like any other.
    /// </summary>
    private async Task KeepingAMessageAsync(string flowId, Func<Delivery, Task> handle)
    {
        var delivery = new Delivery(_timeProvider.GetUtcNow().UtcDateTime);
        try
        {
            await handle(delivery).ConfigureAwait(false);
        }
        catch (Exception failure) when (failure is not DurableFlowGivenUpException
            && WorkerJobScope.Current is { } job && AsyncResponseContextPropagation.IsJobFor(job, flowId)
            && DeliverySlot.Current?.MessageEndsUtc is { } endsUtc && endsUtc > delivery.StartedUtc && endsUtc <= _timeProvider.GetUtcNow().UtcDateTime)
        {
            Exception? refused = null;
            var isReplaced = delivery.Run is null || MayHaveFreshMessage(delivery.Run);
            try
            {
                if (isReplaced)
                    await PublishAnewAsync(job, flowId).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                (isReplaced, refused) = (false, ex);
            }

            SafeLog.Try(
                (Logger: _logger, Error: refused, FlowId: flowId, EndsUtc: endsUtc, What: isReplaced
                    ? "A copy has taken its place, and the run goes on under that. Have the broker keep the messages of the worker queue for longer if this happens again."
                    : "No copy has taken its place, and nothing continues the run unless an answer to it comes. Call IDurableFlows.ResumeAsync once the cause of its last failure is gone."),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "The message that had woken durable flow {FlowId} up came to its end in the broker at {EndsUtc:O}, while this process still had it. {What}",
                    Quoted(s.FlowId), s.EndsUtc, s.What));
            throw;
        }
    }

    private async Task ExecuteCoreAsync(string flowId, Delivery delivery)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        // Read here: the run itself executes outside the context of this job.
        var slot = DeliverySlot.Current;

        // First in, last out: the store may need it for every call made here, the lease's included.
        using var jobContext = _propagation.EnterFlowJob(flowId);
        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = WaitingForAnOutage(scope.ServiceProvider.GetRequiredService<IFlowStateStore>(), flowId, slot);

        await using var lease = await AcquireExecutionLeaseWithRetryAsync(store, flowId, jobContext, slot).ConfigureAwait(false);
        if (lease is null)
            return;

        // Nothing of the run has begun, so it only waits as yet, for its store if need be.
        using var beginning = lease.BeginWait();

        // A null load means the run is genuinely gone (unknown, pruned, expired), which is the one
        // case where returning — and so acknowledging the wake-up — is correct. A ledger that exists
        // but cannot be read throws FlowStateUnreadableException instead and propagates to the
        // transport's retry/dead-letter policy: acknowledging THAT would abandon a Running flow whose
        // only remaining wake-up is this message.
        var state = await store.LoadAsync(flowId).ConfigureAwait(false);
        if (state is null)
        {
            // Every log line in this executor is guarded (SafeLog): each one sits between a
            // decision already made — often a durable write or publish already committed — and the
            // work or acknowledgement that must follow it. A throwing logging provider (MEL's
            // aggregate logger rethrows a provider's failure) would turn an ack into a retried
            // delivery, a committed park into a failure, a Succeeded run into a "failed attempt".
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId),
                static s => s.Logger.LogWarning("Durable flow {FlowId} has no state (unknown, pruned, or expired); nothing to execute.", Quoted(s.FlowId)));
            return;
        }

        if (state.Status != FlowRunStatus.Running)
            state = await ConfirmNotRunningAsync(store, flowId, state).ConfigureAwait(false);

        if (state.Status != FlowRunStatus.Running)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, state.Status),
                static s => s.Logger.LogDebug("Durable flow {FlowId} is already {Status}; skipping execution.", s.FlowId, s.Status));
            await NotifyEndedAsync(state, jobContext).ConfigureAwait(false);
            return;
        }

        if (slot is not null
            && _workerTransport is not InMemoryWorkerTransport
            && HasGoneOnElsewhere(state, delivery.StartedUtc, store.LeaseAskedAt)
            && MayHaveFreshMessage(state))
        {
            await HandOverAsync(lease, flowId, _hostStopping).ConfigureAwait(false);
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId),
                static s => s.Logger.LogInformation(
                    "Durable flow {FlowId} has gone on elsewhere while this delivery waited to take it up, perhaps under this very message. It goes on under a fresh one; acknowledging this delivery.",
                    s.FlowId));
            return;
        }

        if (slot is not null)
            slot.ExecutesRun = true;
        delivery.Run = state;

        // The execution that began a wait stays in the count while that lasts, or a step that fails every time would never come
        // to a limit. But the run has got to its wait, so that one is not held against it.
        if (slot?.AttemptLimit is { } limit && state.AttemptsWithoutProgress is { } count
            && (count > limit || (count == limit && !IsWaiting(state))))
        {
            await GiveUpAsync(lease, state).ConfigureAwait(false);
        }

        // In a full ledger the counts take their room from the message (see MakeRoom): a run that cannot be
        // executed cannot end either.
        state.Attempts++;
        // A count that the engine cannot have written goes to the end of the range and stays there: one more or less must not
        // bring it back to where a run may have a fresh message (see MayHaveFreshMessage).
        state.AttemptsWithoutProgress = state.AttemptsWithoutProgress is < 0 or int.MaxValue
            ? int.MaxValue
            : state.AttemptsWithoutProgress.GetValueOrDefault() + 1;
        await lease.SaveAsync(state, _options.StateExpiry, makeRoom: FlowStateConcurrency.MakeRoom).ConfigureAwait(false);

        // The store was away in between, and the place is somebody else's.
        if (slot is { OnlyWaits: true } && await TakeTurnAsync(slot, lease, flowId).ConfigureAwait(false) is null)
            return;

        // From here on flow code is at work.
        beginning.Dispose();
        lease.ThrowIfLost();
        await jobContext.RunOutsideAsync(() => RunAsync(scope, store.Inner, flowId, state, lease, delivery.StartedUtc, slot)).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether somebody else has had the run while this delivery waited in hand, for the store or for the lease. That may have been
    /// under this very message: a broker that takes one back gives it to another worker, and with the end of that delivery it is gone.
    /// An execution without a message of its own is not woken up again when its process ends, and other wake-ups that find it
    /// alive are acknowledged because it is supposed to have one (<see cref="FlowLeaseContentionVerdict.AcknowledgeDuplicate"/>).
    /// <para>
    /// Told by the time of the last write to the ledger. Somebody else's clock may be off, and it may have been a write without the
    /// lease: a wrong answer costs a message, or leaves things as they were.
    /// </para>
    /// </summary>
    private static bool HasGoneOnElsewhere(FlowState state, DateTime deliveryStartedUtc, LeaseTermStart? leaseAskedAt)
        => leaseAskedAt is not null
            && leaseAskedAt.Utc.UtcDateTime - deliveryStartedUtc > SureOfItsMessage
            && state.UpdatedAtUtc is { } writtenAt
            && WorkerJobExecutor.AsUtc(writtenAt) > deliveryStartedUtc;

    /// <summary>
    /// For how long a delivery can have waited and still be sure of its message. Within so short a time a broker hardly takes one
    /// back, and somebody else is hardly done with it. Without this limit a clock that is a little fast would cost every new run a message.
    /// </summary>
    private static readonly TimeSpan SureOfItsMessage = TimeSpan.FromSeconds(10);

    /// <summary>The store for the calls with which a delivery begins (see <see cref="PatientFlowStateStore"/>).</summary>
    private PatientFlowStateStore WaitingForAnOutage(IFlowStateStore store, string flowId, DeliverySlot? slot)
        => new(store, flowId, _options, slot, _withoutStore, _timeProvider, _hostStopping);

    /// <summary>Whether the ledger has a step that waits: for its time, for an answer, or for its child flow.</summary>
    private static bool IsWaiting(FlowState state)
        => state.Steps is { } steps && steps.Values.Any(static step => step is { Completed: false, Faulted: false }
            and ({ WakeAtUtc: not null } or { PendingCorrelationId: not null } or { ChildFlowId: not null }));

    /// <summary>
    /// Gives a wake-up up whose run gets no further (see <see cref="DeliverySlot.AttemptLimit"/>). The count begins anew first:
    /// a run that somebody wakes up again, once its cause is found, must not be given up unseen. Always throws.
    /// </summary>
    private async Task GiveUpAsync(FlowExecutionLease lease, FlowState state)
    {
        var givenUp = new DurableFlowGivenUpException(state.FlowId!, state.AttemptsWithoutProgress.GetValueOrDefault());
        state.AttemptsWithoutProgress = null;
        state.LastMessage = givenUp.Message;
        await lease.SaveAsync(state, _options.StateExpiry, makeRoom: FlowStateConcurrency.MakeRoom).ConfigureAwait(false);
        throw givenUp;
    }

    /// <summary>
    /// Executes the run that <see cref="ExecuteCoreAsync"/> has found and leased. Outside the context of the job
    /// that woke it (see <see cref="FlowJobContext"/>): the flow, its checkpoints, its events and the wake-ups it
    /// publishes have the context its ledger captured at the start, or none.
    /// </summary>
    private async Task RunAsync(
        FlowServiceScope scope,
        IFlowStateStore store,
        string flowId,
        FlowState state,
        FlowExecutionLease lease,
        DateTime deliveryStartedUtc,
        DeliverySlot? slot)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.flow.execute");
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.flow_id", flowId);
        activity?.SetTag("asyncresponse.flow_type", AsyncResponseTypeResolution.DescribeForDiagnostics(state.FlowTypeName));

        // The run may be resumed by a different deployment than the one that started it: restore
        // the ambient context captured at start before any flow code runs.
        using var ambientScope = _propagation.Restore(state.Context);

        // From before the run can wait: a write between its last look at the ledger and its wait is not missed then.
        using var ledgerWatch = _ledgerWrites.WatchFor(flowId);
        DurableFlowContext? context = null;
        try
        {
            context = CreateContext(store, state, lease, deliveryStartedUtc, () => scope.ServiceProvider.GetService<IRecoveryStateStore>(), slot, ledgerWatch);
            var suspended = await InvokeFlowAsync(scope.ServiceProvider, state, context).ConfigureAwait(false);
            if (suspended)
            {
                // The context persisted the suspended state BEFORE enqueueing the child; saving here
                // could overwrite newer checkpoints written by a parent re-execution the child has
                // already triggered on another worker. The park is committed (its wake-up is
                // published, its lease released): a throwing logger must not reach the general catch
                // below, which would fail the delivery and save through the released lease.
                SafeLog.Try(
                    (Logger: _logger, FlowId: flowId, state.LastMessage),
                    static s => s.Logger.LogDebug("Durable flow {FlowId} suspended: {Message}", s.FlowId, s.LastMessage));
                return;
            }

            // The outcome is applied when the write has its turn, here and in the catches below: a
            // progress report flow code left running may still be ahead of it, and would put its own
            // text over the outcome's.
            var messageBefore = state.LastMessage;
            try
            {
                await lease.SaveAsync(state, _options.StateExpiry, makeRoom: FlowStateConcurrency.MakeRoom, prepare: () =>
                {
                    messageBefore = state.LastMessage;
                    state.Status = FlowRunStatus.Succeeded;
                    state.LastMessage = "Flow completed.";
                    state.AttemptsWithoutProgress = null;
                    return true;
                }).ConfigureAwait(false);
            }
            catch
            {
                // The terminal save was rejected (lease lost, store fault), so the run has not
                // succeeded: the ledger still reads Running, and so must the attempt-failed event the
                // catches below raise, or an observer that counts by status would count a success.
                state.Status = FlowRunStatus.Running;
                state.LastMessage = messageBefore;
                throw;
            }

            // Nothing after the terminal save stays inside this try: an exception from here on
            // would enter the general catch below and rewrite a Succeeded ledger's message with
            // its own, report the attempt failed, and fail the delivery. The success line is
            // logged after the try/catch, once the outcome is settled.
        }
        catch (DurableFlowSuspendedException ex)
        {
            // Same as the IsSuspended return above: the suspended state is already persisted, and a
            // save here races the child-triggered parent re-execution.
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, ex.Message),
                static s => s.Logger.LogDebug("Durable flow {FlowId} suspended: {Message}", s.FlowId, s.Message));
            return;
        }
        catch (DurableFlowInterruptedException ex)
        {
            // Host stop handed the delivery back — an in-process wait met on a stopping host,
            // or a hand-over that could not commit — and the transport redelivers it after the
            // restart. Nothing failed, so nothing of the failure path below: no error span, and no
            // save. A save could throw and replace the hand-back's TYPE, which is all a transport
            // tells a hand-back from a failure by, and it would put the interruption's message over
            // the ledger's "sleeping until". (A breadcrumb already persisted stays as it is; a timer
            // handed back before its first save has none, and its redelivery sets the due time.)
            // Before the lost-lease catch too, so a lease lapsing in the same instant does not
            // turn it into a failure either. Observers still hear that the attempt ended: a step
            // it reported waiting is not parked here any more.
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, ex.Message),
                static s => s.Logger.LogDebug("Durable flow {FlowId} handed its delivery back to the worker transport: {Message}", s.FlowId, s.Message));
            await NotifyRunAttemptFailedAsync(state).ConfigureAwait(false);
            throw;
        }
        catch (DurableFlowFailedException ex)
        {
            // Terminal by declaration: mark failed and swallow so the transport acks the job.
            var failure = FlowLedgerText.Describe(ex);
            try
            {
                await lease.SaveAsync(state, _options.StateExpiry, cause: ex, makeRoom: FlowStateConcurrency.MakeRoom, prepare: () =>
                {
                    state.Status = FlowRunStatus.Failed;
                    state.LastMessage = failure;
                    return true;
                }).ConfigureAwait(false);
            }
            catch (Exception) when (context is { HasEndedRun: true })
            {
                // Refused, since the lease went with the response that could not be stored, and not needed:
                // the ledger says so already. The delivery can end here, with the news still to be told.
                state.Status = FlowRunStatus.Failed;
                state.LastMessage = failure;
            }
            catch (Exception saveError)
            {
                // The terminal save was rejected (lease lost, store fault): the attempt ended
                // without a terminal outcome like every other failed attempt — observers hear it
                // and the span carries the error before the save's exception propagates. The
                // ledger still reads Running, and so does the event, which names the failure.
                state.Status = FlowRunStatus.Running;
                state.LastMessage = failure;
                LogFailedAttempt(state, context, saveError);
                AsyncResponseDiagnostics.SetError(activity, saveError);
                await NotifyRunAttemptFailedAsync(state).ConfigureAwait(false);
                throw;
            }

            AsyncResponseDiagnostics.SetError(activity, ex);
            // Guarded: the terminal Failed save above is committed; a throw here would fail the
            // delivery and leave the run-finished and parent notifications below to a redelivery,
            // which does not come once the attempts have run out.
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId: flowId),
                static s => s.Logger.LogWarning(s.Error, "Durable flow {FlowId} failed terminally: {Message}", s.FlowId, s.Error.Message));
        }
        catch (Exception ex) when (lease.LostToken.IsCancellationRequested)
        {
            LogFailedAttempt(state, context, ex);
            AsyncResponseDiagnostics.SetError(activity, ex);
            await NotifyRunAttemptFailedAsync(state).ConfigureAwait(false);
            throw;
        }
        catch (Exception ex)
        {
            var replaced = state.LastMessage?.Length ?? 0;
            var failure = FlowLedgerText.Describe(ex);
            state.LastMessage = failure;
            LogFailedAttempt(state, context, ex);
            AsyncResponseDiagnostics.SetError(activity, ex);

            // Before the save: a rejected checkpoint below must not lose the notification (the
            // attempt ended either way, and any step it parked is no longer parked).
            await NotifyRunAttemptFailedAsync(state).ConfigureAwait(false);

            // The run goes on after this, and needs what room its ledger has. So where the store refuses the
            // whole text, the ledger gets no more of it than it had of the message before.
            bool NoLongerThanBefore(FlowState ledger)
            {
                if (failure.Length <= replaced || FlowLedgerText.Cut(failure, replaced) is not { } beginning)
                    return false;

                ledger.LastMessage = failure = beginning;
                return true;
            }

            try
            {
                await lease.SaveAsync(state, _options.StateExpiry, cause: ex, isNote: true, makeRoom: NoLongerThanBefore, prepare: () =>
                {
                    // Again: a report written since then has put its own text there.
                    state.LastMessage = failure;
                    if (slot is { IsLastAttempt: true })
                        state.AttemptsWithoutProgress = null;
                    return true;
                }).ConfigureAwait(false);

                // The failure's message can be the write that takes the ledger past a warning band.
                // Judged like the context's own saves — against the band seeded from the ledger as
                // this execution loaded it — so the redeliveries that fail the same way and write the
                // same message back do not warn again. Guarded: the attempt's failure propagates.
                if (context is not null)
                    SafeLog.Try(context, static c => c.WarnIfLedgerLargeAfterExecutorSave());
            }
            catch (FlowStateTooLargeException)
            {
                // No room for any of it. The transport and the log still get the failure itself.
            }

            // Retriable: propagate so the worker transport redelivers the run with bounded
            // attempts and dead-letters it when they are exhausted — the "run is stuck" alarm.
            throw;
        }

        // The terminal outcome is persisted above; notify OUTSIDE the try/catch so a throwing
        // observer (throwing is the documented crash-injection contract) cannot re-enter those
        // catches and rewrite a Succeeded run as Failed — or overwrite a terminal ledger message
        // with a telemetry error — "the run's outcome is never at stake". A throw from here
        // propagates for redelivery; the replay sees the terminal status, RE-NOTIFIES (so the
        // event that just failed is not lost), and acks.
        if (state.Status == FlowRunStatus.Succeeded)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, state.Attempts),
                static s => s.Logger.LogInformation("Durable flow {FlowId} completed successfully (attempt {Attempts}).", s.FlowId, s.Attempts));
        }

        await NotifyRunFinishedAsync(state).ConfigureAwait(false);
        await NotifyParentAsync(state).ConfigureAwait(false);
    }

    /// <summary>
    /// Says that an attempt of a run has failed, and where: only here are the step and the number of the attempt known. A
    /// Warning, because the run is tried again as often as the transport delivers its job. The transport's line is an Error
    /// when that is over, or when it cannot know. The exception goes on to the transport, marked as logged.
    /// </summary>
    private void LogFailedAttempt(FlowState state, DurableFlowContext? context, Exception failure)
    {
        SafeLog.Try(
            (Logger: _logger, State: state, Step: context?.FailedStep, Error: failure),
            static s =>
            {
                var flowType = AsyncResponseTypeResolution.DescribeForDiagnostics(s.State.FlowTypeName);
                if (s.Step is null)
                {
                    s.Logger.LogWarning(
                        s.Error, "Attempt {Attempts} of durable flow {FlowId} ({FlowType}) has failed.", s.State.Attempts, Quoted(s.State.FlowId), flowType);
                }
                else
                {
                    s.Logger.LogWarning(
                        s.Error,
                        "Attempt {Attempts} of durable flow {FlowId} ({FlowType}) has failed in step '{Step}'.",
                        s.State.Attempts, Quoted(s.State.FlowId), flowType, DiagnosticText.EscapedExcerpt(s.Step, 256));
                }
            });
        LoggedFailures.Add(failure);
    }

    /// <summary>
    /// Tells the observers and the parent that a run has ended, under the run's own context, when it did not
    /// end in this execution: a failure signal ended it, or this delivery finds it ended. The latter is a
    /// repetition: the ORIGINAL delivery's run-finished notification may itself have thrown and caused this
    /// redelivery — skipping here would lose the terminal event forever. Observer delivery is at-least-once
    /// by contract; implementations tolerate duplicates.
    /// </summary>
    private Task NotifyEndedAsync(FlowState state, FlowJobContext jobContext)
        => jobContext.RunOutsideAsync(async () =>
        {
            using var ambientScope = _propagation.Restore(state.Context);
            if (state.Status is FlowRunStatus.Succeeded or FlowRunStatus.Failed)
                await NotifyRunFinishedAsync(state).ConfigureAwait(false);
            await NotifyParentAsync(state).ConfigureAwait(false);
        });

    /// <summary>
    /// The authoritative look behind a wake-up that is about to be acknowledged because the run
    /// does not read <see cref="FlowRunStatus.Running"/>. Skipping the execution writes nothing, so
    /// no revision or lease fence corrects a stale read behind it (see
    /// <see cref="IFlowStateStore.LoadCurrentAsync"/>): under a reused id a lagging copy can still
    /// show the previous run's terminal ledger while the new run's only wake-up is this delivery.
    /// A <c>null</c> look falls back to <paramref name="read"/> — a ledger that vanished in between
    /// makes skipping harmless, and a test double mocking the store (Moq answers the default
    /// interface member with <c>null</c>) keeps skipping a finished run.
    /// </summary>
    private static async Task<FlowState> ConfirmNotRunningAsync(IFlowStateStore store, string flowId, FlowState read)
        => await store.LoadCurrentAsync(flowId).ConfigureAwait(false) ?? read;

    private readonly FlowLeaseReleases _leaseReleases = new();

    /// <summary>
    /// Deliveries asleep in the lease-contention poll below — a wait on the engine clock, not user
    /// code (AsyncResponse.Testing's quiescence probe). Counted only once the poll's timer exists.
    /// </summary>
    internal int LeaseContentionWaits => _leaseReleases.Asleep;

    /// <summary>
    /// Acquires the execution lease for <paramref name="flowId"/>, retrying while the current
    /// holder's lease window elapses. Returns <c>null</c> when this delivery is safe to ack without
    /// executing (flow terminal/absent, the lease is held by a demonstrably live worker, or a fresh
    /// wake-up has taken over, see <see cref="TakeTurnAsync"/>).
    /// <para>
    /// A held lease alone is NOT proof this delivery is a duplicate: the holder may have died
    /// inside its unexpired lease window, and acking would drop the only wake-up the flow has —
    /// wake-ups would silently become at-most-once and the <see cref="FlowRunStatus.Running"/> run
    /// would strand. Neither is a lease that outlasts THIS host's lease window: the lease in the
    /// way may have been issued by another deployment with a longer
    /// <see cref="DurableFlowOptions.ExecutionLeaseDuration"/>. Going by its own window, a successor
    /// with a shorter one would give up — and ack — before the dead holder's lease has even expired.
    /// </para>
    /// <para>
    /// Proof therefore comes from the store, not from elapsed local configuration
    /// (<see cref="IFlowStateStore.ObserveLeaseAsync"/>): a lease whose owner or expiry changes
    /// while this delivery waits was acquired or renewed by a live worker in the meantime; a lease
    /// that never changes is a dead holder's, and is waited out to its PERSISTED expiry. When the
    /// wait ends with neither proof nor the lease, the delivery is not acknowledged —
    /// <see cref="DurableFlowLeaseContendedException"/> hands it back to the transport.
    /// </para>
    /// <para>
    /// A live holder makes this delivery redundant only when the holder's OWN job is a different
    /// one: that job stays unacknowledged at the broker and is redelivered if the holder dies. A
    /// broker with an in-flight ceiling (Pub/Sub <c>MaxTotalAckExtension</c>, RabbitMQ
    /// <c>consumer_timeout</c>, the SQS 12-hour visibility cap, a Kafka rebalance) redelivers the
    /// holder's own job while its handler is still running, and THAT delivery is the last copy of
    /// the wake-up: acknowledging it leaves nothing to redeliver when the holder's process ends.
    /// The lease records the job that drives it (<see cref="FlowLeaseContention"/>), so such a
    /// delivery is recognised and never acknowledged as a duplicate — it is re-published as the
    /// same job, delayed past the lease, where the transport can delay (at the first look, since the
    /// answer is the same for a dead holder), and otherwise kept with the transport.
    /// </para>
    /// <para>
    /// On a broker that counts every delivery, a wake-up that has been delivered before does not wait
    /// here for a dead holder's lease: it is published anew and ends. For a holder that may live it
    /// waits first (<see cref="MayBeAlive"/>).
    /// </para>
    /// <para>
    /// Every such copy begins with a delivery count of one, so none is made for a run that gets no
    /// further (<see cref="MayHaveFreshMessage"/>).
    /// </para>
    /// </summary>
    private async Task<FlowExecutionLease?> AcquireExecutionLeaseWithRetryAsync(PatientFlowStateStore store, string flowId, FlowJobContext jobContext, DeliverySlot? slot)
    {
        // The job driving this execution (null for a direct call, tag-less for a job written
        // before WorkerJobEnvelope.JobId existed): recorded with the lease on acquire, compared
        // with the lease in the way on contention.
        var ownJob = WorkerJobScope.Current;
        var ownJobTag = FlowLeaseContention.JobTag(ownJob?.JobId);

        var lease = await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(
            store,
            flowId,
            _options,
            _logger,
            _timeProvider,
            jobTag: ownJobTag,
            renewalScopes: _renewalScopes,
            releases: _leaseReleases).ConfigureAwait(false);
        if (lease is not null)
            return lease;

        // This host's lease window bounds the wait only until the store says otherwise: the first
        // observation of the lease in the way moves the deadline to a full window past ITS expiry.
        // The 2s poll delay is capped by the renew interval so short test-sized leases still get polled.
        var window = _options.ExecutionLeaseDuration + _options.ExecutionLeaseRenewInterval;
        var startedWaitingUtc = _timeProvider.GetUtcNow().UtcDateTime;
        var deadline = FlowStateRetention.AddSaturating(startedWaitingUtc, window);
        var awayBefore = store.AwayFor;

        // The store-driven extension below follows DATA this host does not control. A store clock
        // hours ahead of this one, or an expiry column read back shifted, would move the deadline
        // as far out as the bad value says (saturating at DateTime.MaxValue, i.e. never): the
        // delivery would poll the store every pollDelay for good, and the contention exception whose
        // message says "check for clock skew" would be unreachable in exactly the case it names.
        // MaxLeaseContentionWait bounds the extension — never this host's own window above, which
        // is always waited.
        var extensionCeiling = FlowStateRetention.AddSaturating(startedWaitingUtc, _options.MaxLeaseContentionWait);
        var extensionCapped = false;
        var pollDelay = _options.ExecutionLeaseRenewInterval < TimeSpan.FromSeconds(2)
            ? _options.ExecutionLeaseRenewInterval
            : TimeSpan.FromSeconds(2);
        FlowLeaseObservation? baseline = null;
        var storeReportsLeases = true;

        // Only a wake-up of the engine's own is published once more on suspicion: a job of the application would run
        // twice from its beginning.
        var isOwnWakeUp = ownJob is not null && AsyncResponseContextPropagation.IsJobFor(ownJob, flowId);

        // Whether this delivery may still be ended in favour of a fresh one (see DeliverySlot.IsRedelivery).
        var mayBePublishedAnew = isOwnWakeUp && slot is { IsRedelivery: true };

        // MaxPublishDelay <= zero: the capability is unavailable in the current
        // configuration (an SQS FIFO worker queue) — same as not implementing it.
        var redelay = _workerTransport is IDelayedWorkerTransport delayedTransport
            && delayedTransport.MaxPublishDelay > TimeSpan.Zero
                ? delayedTransport
                : null;

        // Whether it may still be put off past a lease that is held for its own job.
        var mayBePutOff = isOwnWakeUp && redelay is not null;

        // Whether its run may have a fresh message, by the ledger as it was read last.
        var mayHaveFreshMessage = false;

        // The ledger is re-read on the first poll, on the poll after the lease was seen to change
        // (or to have no holder), and otherwise every ~30 s — not on every poll. Only its status and
        // its attempts without progress are needed, and a full-ledger load per 2 s poll would cost
        // every wake-up behind a dead holder about seventy whole-ledger reads while it waits the lease
        // out. While the lease does not change, only a lease-less writer (a recovery failure signal,
        // an operator) can turn the run terminal, and the periodic re-read notices that. With a store
        // that reports no leases, the ledger is re-read on every poll.
        var ledgerRereadEvery = Math.Max(1, (int)(TimeSpan.FromSeconds(30).Ticks / Math.Max(1, pollDelay.Ticks)));
        var pollsSinceLedgerRead = ledgerRereadEvery;
        FlowLeaseObservation? previousObservation = null;
        using var release = _leaseReleases.WatchFor(flowId);

        while (true)
        {
            if (pollsSinceLedgerRead >= ledgerRereadEvery)
            {
                pollsSinceLedgerRead = 0;

                // Between attempts, look at the state itself: a terminal or absent flow needs no
                // execution, and reporting it accurately beats a misleading "already executing" log.
                var state = await store.LoadAsync(flowId).ConfigureAwait(false);
                if (state is null)
                {
                    SafeLog.Try(
                        (Logger: _logger, FlowId: flowId),
                        static s => s.Logger.LogWarning("Durable flow {FlowId} has no state (unknown, expired, or unreadable); nothing to execute.", Quoted(s.FlowId)));
                    return null;
                }

                if (state.Status != FlowRunStatus.Running)
                    state = await ConfirmNotRunningAsync(store, flowId, state).ConfigureAwait(false);

                // A run that is only suspended can be let go before the execution that waits in it has noticed. The message of
                // that very execution is then what continues the run should its process end, so it is kept for as long as
                // that has the run.
                if (state.Status != FlowRunStatus.Running
                    && !(state.Status is FlowRunStatus.Suspended && await IsHeldForAsync(store, flowId, ownJobTag).ConfigureAwait(false)))
                {
                    SafeLog.Try(
                        (Logger: _logger, FlowId: flowId, state.Status),
                        static s => s.Logger.LogDebug("Durable flow {FlowId} is already {Status}; skipping duplicate delivery.", s.FlowId, s.Status));
                    await NotifyEndedAsync(state, jobContext).ConfigureAwait(false);
                    return null;
                }

                mayHaveFreshMessage = MayHaveFreshMessage(state);
            }

            pollsSinceLedgerRead++;
            release.Reset();
            lease = await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(
                store,
                flowId,
                _options,
                _logger,
                _timeProvider,
                jobTag: ownJobTag,
                renewalScopes: _renewalScopes,
                releases: _leaseReleases).ConfigureAwait(false);
            if (lease is not null)
                return slot is null ? lease : await TakeTurnAsync(slot, lease, flowId).ConfigureAwait(false);

            var observed = storeReportsLeases
                ? await store.ObserveLeaseAsync(flowId).ConfigureAwait(false)
                : null;
            if (observed?.LeaseId is null
                || previousObservation is null
                || !string.Equals(observed.LeaseId, previousObservation.LeaseId, StringComparison.Ordinal)
                || observed.ExpiresAtUtc != previousObservation.ExpiresAtUtc)
            {
                pollsSinceLedgerRead = ledgerRereadEvery;
            }

            previousObservation = observed;

            // Held for this very job. Whether its holder lives or not, the answer is the same: come back after the lease.
            // Kept in hand meanwhile, the message lapses on a queue that does not renew it, and every look at it would
            // publish a copy of its own.
            if (mayBePutOff
                && mayHaveFreshMessage
                && IsHeldFor(observed, ownJobTag)
                && EndsAsItSays(observed!, window))
            {
                if (await IsTakenAsync(RepublishOwnJobPastLeaseAsync(redelay!, ownJob!, observed!, flowId), flowId).ConfigureAwait(false))
                {
                    AsyncResponseDiagnostics.RecordFlowOwnJobRedelivery("redelayed");
                    return null;
                }

                mayBePutOff = false;
            }

            if (observed is null)
            {
                storeReportsLeases = false;
            }
            else if (observed.LeaseId is not null)
            {
                if (baseline is null)
                {
                    baseline = observed;
                    if (observed.ExpiresAtUtc is { } persistedExpiry)
                    {
                        // A dead holder's lease is acquirable once ITS expiry passes, whichever
                        // deployment's lease duration issued it; the extra window absorbs clock
                        // skew between this host and the store before the wait is declared stuck.
                        var persistedDeadline = FlowStateRetention.AddSaturating(persistedExpiry, window);
                        if (persistedDeadline > extensionCeiling)
                        {
                            persistedDeadline = extensionCeiling;
                            extensionCapped = true;
                        }

                        if (persistedDeadline > deadline)
                            deadline = persistedDeadline;
                    }
                }
                else
                {
                    switch (FlowLeaseContention.Judge(baseline, observed, ownJobTag))
                    {
                        case FlowLeaseContentionVerdict.AcknowledgeDuplicate:
                            // Only a worker that acquired or renewed the lease AFTER this delivery
                            // started waiting can have written that, and the job driving it is
                            // not this one. The premise that makes the ack safe: the holder's OWN
                            // job — a different job — is still unacknowledged at the broker, so
                            // if that holder crashes later the broker redelivers it. The retry
                            // loop exists to cover deliveries that arrive inside a DEAD holder's
                            // unexpired lease window, which broker redelivery alone cannot cover.
                            // When either side carries no job identity (a job or a lease written
                            // before WorkerJobEnvelope.JobId existed, mid rolling upgrade), the two
                            // cannot be told apart, and the live holder alone decides: this delivery
                            // is acknowledged.
                            SafeLog.Try(
                                (Logger: _logger, FlowId: flowId, Evidence: string.Equals(observed.LeaseId, baseline.LeaseId, StringComparison.Ordinal) ? "renewed" : "taken over"),
                                static s => s.Logger.LogDebug(
                                    "Durable flow {FlowId} is executing on another live worker (its lease was {Evidence} while this delivery waited); skipping duplicate delivery.",
                                    s.FlowId,
                                    s.Evidence));
                            return null;

                        case FlowLeaseContentionVerdict.HolderOwnJobRedelivered:
                            // The live holder is executing THIS job: the broker handed it out a
                            // second time while its handler was still running, which only happens
                            // once an in-flight ceiling has lapsed. The first delivery can no
                            // longer be settled, so this one is the last copy of the wake-up —
                            // acknowledging it would leave nothing to redeliver when the holder's
                            // process ends, and the run would stay Running forever.
                            var comesBackAfterTheLease = mayHaveFreshMessage && redelay is not null;

                            // Where the holder cannot take its message back, being looked at would use up the
                            // deliveries of a wake-up whose flow is alive.
                            var goesOnAsACopy = comesBackAfterTheLease
                                || (mayHaveFreshMessage && mayBePublishedAnew && slot!.EarlierHoldIsGone
                                    && await IsTakenAsync(PublishAnewAsync(ownJob!, flowId), flowId).ConfigureAwait(false));
                            AsyncResponseDiagnostics.RecordFlowOwnJobRedelivery(goesOnAsACopy ? "redelayed" : "waiting");
                            SafeLog.Try(
                                (Logger: _logger, FlowId: flowId, Resolution: comesBackAfterTheLease
                                    ? "it is re-published as the same job, delayed past the holder's lease"
                                    : goesOnAsACopy
                                        ? "it has been published anew as the same job"
                                        : "it is handed back to the transport, which looks at it again later",
                                    Level: _reportedHolders.IsFirst(observed.LeaseId) ? LogLevel.Warning : LogLevel.Debug),
                                static s => s.Logger.Log(
                                    s.Level,
                                    "Durable flow {FlowId} wake-up is a redelivery of the job its live lease holder is still executing: a broker in-flight ceiling lapsed under the running handler " +
                                    "(Google Pub/Sub MaxTotalAckExtension, RabbitMQ consumer_timeout, the SQS visibility timeout or its 12-hour cap, a Kafka rebalance), as it does when a flow waits for longer than that. " +
                                    "It is the only copy of the wake-up the broker still has and is not acknowledged as a duplicate; {Resolution}. Further ones for the same execution are logged at Debug.",
                                    s.FlowId,
                                    s.Resolution));

                            if (comesBackAfterTheLease)
                            {
                                // Publish BEFORE the ack this return causes; a failed publish
                                // propagates and the delivery stays with the transport.
                                await RepublishOwnJobPastLeaseAsync(redelay!, ownJob!, observed, flowId).ConfigureAwait(false);
                                return null;
                            }

                            if (goesOnAsACopy)
                                return null;

                            if (redelay is not null)
                            {
                                throw new DurableFlowLeaseContendedException(
                                    flowId,
                                    $"the lease '{observed.LeaseId}' is held by a live execution of this same worker job, and the last {MaxAttemptsWithoutProgress} executions of the run or more have led nowhere. " +
                                    "Every further copy of the wake-up would begin with a delivery count of one, so none is made: a run that gets no further has to reach the delivery limit of the transport");
                            }

                            // The holder lives, and it is executing this delivery's own job, so the proof
                            // is no licence to ack. Nor is there more to learn here: the transport keeps
                            // the wake-up and looks at it again after a pause of its own.
                            throw new DurableFlowLeaseContendedException(
                                flowId,
                                $"the lease '{observed.LeaseId}' is held by a live execution of this same worker job: the broker redelivered a job whose handler is still running, so a broker in-flight ceiling lapsed under it " +
                                "(Google Pub/Sub MaxTotalAckExtension, RabbitMQ consumer_timeout, the SQS 12-hour visibility cap, or a Kafka rebalance re-fetching an unstored offset). " +
                                "This delivery is the only copy of the wake-up the broker still has, so it is never acknowledged as a duplicate, and the registered worker transport cannot re-publish it delayed past the holder's lease; " +
                                "keep a single in-process wait shorter than the broker's in-flight ceiling, or raise the ceiling")
                            {
                                IsHeldByOwnJob = true
                            };
                    }
                }
            }

            // Of a holder that is dead already, while this delivery still has its place: the job that gets it next may be
            // the one that kills the process, and a wait costs an attempt then.
            if (mayBePublishedAnew && mayHaveFreshMessage && !MayBeAlive(observed, startedWaitingUtc, pollDelay))
            {
                mayBePublishedAnew = false;
                if (await IsTakenAsync(PublishAnewAsync(ownJob!, flowId), flowId).ConfigureAwait(false))
                    return null;
            }

            // Less the time the store was away: a lease that has run out meanwhile could not be taken.
            if (_timeProvider.GetUtcNow().UtcDateTime - (store.AwayFor - awayBefore) >= deadline)
                break;

            // An engine timer (see EngineGuardTimers): the test harness counts this wait through
            // LeaseContentionWaits.
            using var awake = CancellationTokenSource.CreateLinkedTokenSource(_hostStopping);
            var poll = EngineGuardTimers.Delay(pollDelay, _timeProvider, awake.Token);
            slot?.Leave(); // the next job may run meanwhile
            try
            {
                await release.SleepAsync(poll).ConfigureAwait(false);
                awake.Cancel();
            }
            catch (OperationCanceledException ex)
            {
                // Host shutdown must not leave this delivery parked in the poll — but acking it
                // would silently drop the flow's only wake-up. Propagate as the engine's
                // hand-back signal so the transport treats the job as not executed and redelivers
                // it after restart. The TYPE is the signal: ApplicationStopping fires before any
                // hosted service stops, so the worker subscriber's own token is usually still
                // live here, and a plain cancellation would read as a handler failure — a NAK, a
                // retry ladder, a dead-lettered wake-up.
                throw new DurableFlowInterruptedException(
                    $"Host is stopping; durable flow '{flowId}' wake-up is abandoned for redelivery.", ex);
            }
        }

        // No lease and no proof of a live holder: the lease may be a dead holder's, issued under a
        // longer configuration. Acknowledging the wake-up would strand the run; the transport keeps it.
        throw new DurableFlowLeaseContendedException(
            flowId,
            !storeReportsLeases
                ? $"the flow state store does not report leases ({nameof(IFlowStateStore)}.{nameof(IFlowStateStore.ObserveLeaseAsync)} returned null), and the lease stayed held through this host's whole lease window of {window}"
                : baseline is null
                    ? $"the lease stayed unacquirable through this host's whole lease window of {window} although the store reports no holder"
                    : extensionCapped
                        ? $"the lease held by '{baseline.LeaseId}' (persisted expiry {baseline.ExpiresAtUtc:O}) neither changed nor became acquirable within {nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.MaxLeaseContentionWait)} ({_options.MaxLeaseContentionWait}), and its persisted expiry lies further out than that budget lets one delivery wait; raise the budget if a deployment legitimately issues leases that long, otherwise check for clock skew between this host and the store"
                        : $"the lease held by '{baseline.LeaseId}' (persisted expiry {baseline.ExpiresAtUtc:O}) neither changed nor became acquirable within a full lease window past that expiry; check for clock skew between this host and the store");
    }

    /// <summary>
    /// From how many executions in a row that have led nowhere a wake-up keeps its message. About as many as a transport
    /// delivers a message by default, so a run that ends its process every time does so about twice as often as that.
    /// </summary>
    internal const int MaxAttemptsWithoutProgress = 5;

    /// <summary>
    /// The rule for every place that publishes a wake-up anew, here and in <see cref="DurableFlowContext"/>. The fresh
    /// message begins with a delivery count of one, which a run may have that only waits, and not one that gets no
    /// further: it would never reach the limit of its transport (see <see cref="FlowState.AttemptsWithoutProgress"/>).
    /// Nor one whose count is below zero: the engine writes none like that, and it would be long in coming to the limit.
    /// </summary>
    internal static bool MayHaveFreshMessage(FlowState ledger) => ledger.AttemptsWithoutProgress is null or (>= 0 and < MaxAttemptsWithoutProgress);

    /// <summary>Whether <paramref name="lease"/> is held for the job with <paramref name="jobTag"/>, dead or alive.</summary>
    private static bool IsHeldFor(FlowLeaseObservation? lease, string? jobTag)
        => jobTag is not null && string.Equals(FlowLeaseContention.JobTagOf(lease?.LeaseId), jobTag, StringComparison.Ordinal);

    private static async Task<bool> IsHeldForAsync(IFlowStateStore store, string flowId, string? jobTag)
        => jobTag is not null && IsHeldFor(await store.ObserveLeaseAsync(flowId).ConfigureAwait(false), jobTag);

    /// <summary>
    /// Whether the holder of <paramref name="lease"/> may be alive, by when it was renewed last: the expiry less this host's
    /// own lease duration. A living holder renews within an interval, and gets the time of one poll on top for that to be
    /// seen. Its heartbeat keeps the message of its job by itself; a fresh copy would come round for as long as the flow waits.
    /// <para>
    /// A lease issued with another duration is misjudged, and a longer one would look alive until it ends. So nobody is
    /// taken for alive who has not renewed for that long since <paramref name="watchedSinceUtc"/>. A wrong answer costs
    /// time or one copy, never the wake-up.
    /// </para>
    /// </summary>
    private bool MayBeAlive(FlowLeaseObservation? lease, DateTime watchedSinceUtc, TimeSpan pollDelay)
    {
        if (lease is not { LeaseId: not null, ExpiresAtUtc: { } expiresAtUtc })
            return false;

        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;
        var patience = _options.ExecutionLeaseRenewInterval + pollDelay;
        return nowUtc - expiresAtUtc + _options.ExecutionLeaseDuration < patience && nowUtc - watchedSinceUtc < patience;
    }

    /// <summary>
    /// Whether <paramref name="lease"/> can be expected to end when it says: no further out than a wake-up waits for a lease
    /// (<see cref="DurableFlowOptions.MaxLeaseContentionWait"/>, or <paramref name="window"/> if that is longer), and not
    /// gone by for a whole <paramref name="window"/> while the store still holds on to it. Otherwise a clock is wrong, and
    /// copies would come back to the same lease for ever, without a word. A delivery that waits in hand gives up on it and
    /// says so.
    /// </summary>
    private bool EndsAsItSays(FlowLeaseObservation lease, TimeSpan window)
    {
        if (lease.ExpiresAtUtc is not { } expiresAtUtc)
            return false;

        var left = expiresAtUtc - _timeProvider.GetUtcNow().UtcDateTime;
        return left > -window && (left <= window || left <= _options.MaxLeaseContentionWait);
    }

    /// <summary>
    /// Publishes <paramref name="job"/> once more, so that this delivery can end instead of waiting for the lease of its run, or
    /// because its message has come to its end.
    /// The fresh message waits in its place, with a count of one. It is the same job by its id, so a lease that is held for
    /// this job is still recognised.
    /// </summary>
    private async Task PublishAnewAsync(WorkerJobEnvelope job, string flowId)
    {
        if (IsReplaced(job, flowId))
            return;

        var copy = CopyOf(job);
        copy.NotBeforeUtc = JobCopies.StampOf(job, DateTime.UnixEpoch);
        await _workerTransport!.PublishAsync(copy).ConfigureAwait(false);
        NoteCopy(copy, flowId);
        SafeLog.Try(
            (Logger: _logger, FlowId: flowId),
            static s => s.Logger.LogDebug(
                "Durable flow {FlowId} wake-up has been published anew as the same job, and the fresh message takes the place of this delivery's.",
                s.FlowId));
    }

    /// <summary>
    /// Whether the broker has taken <paramref name="copy"/>. If not, this delivery waits, as on any other broker: a dead
    /// holder's lease ends without a publish, and an attempt that failed over one would be back before that.
    /// </summary>
    private async Task<bool> IsTakenAsync(Task copy, string flowId)
    {
        try
        {
            await copy.ConfigureAwait(false);
            return true;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId: flowId),
                static s => s.Logger.LogDebug(s.Error, "Durable flow {FlowId} wake-up could not be published anew; this delivery waits for the lease of the run.", s.FlowId));
            return false;
        }
    }

    /// <summary>
    /// Waits, with <paramref name="lease"/> held, until it is this wake-up's turn among the jobs of its subscriber,
    /// whose place it has given away while it waited for that lease. Meanwhile the renewed lease tells other wake-ups
    /// of the run that this one is going to execute it, which is true for as long as its delivery is open.
    /// <para>
    /// For <see cref="DurableFlowContext.TurnLimit"/> at most. The job that has the place can take hours, and no other
    /// replica can go on with the run while its lease is held here. So the run is handed over then
    /// (<see cref="HandOverAsync"/>). Handed back, the delivery would use up an attempt each time.
    /// </para>
    /// </summary>
    /// <returns>
    /// The lease once it is this wake-up's turn, and also when it has been lost: the first write that needs it then
    /// fails the attempt, before any flow code. <c>null</c> when the run has been handed over.
    /// </returns>
    /// <exception cref="DurableFlowInterruptedException">
    /// The host stops. Nothing of the run has begun, and it would go on without a place, beside the job that has it.
    /// </exception>
    private async Task<FlowExecutionLease?> TakeTurnAsync(DeliverySlot slot, FlowExecutionLease lease, string flowId)
    {
        // The in-memory transport goes on with what it has accepted while the host stops, and a job that is handed back
        // to it is gone. There the wake-up waits for its turn through the drain.
        var hostStopping = _workerTransport is InMemoryWorkerTransport ? CancellationToken.None : _hostStopping;
        using var waiting = lease.BeginWait();
        using (var giveUp = CancellationTokenSource.CreateLinkedTokenSource(hostStopping, lease.LostToken))
        {
            var turn = slot.ReturnAsync(giveUp.Token);
            try
            {
                await EngineGuardTimers.WaitAsync(turn, DurableFlowContext.TurnLimit, _timeProvider).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // The turn may come at this very moment. The slot knows.
                giveUp.Cancel();
                await turn.ConfigureAwait(false);
            }
        }

        if (slot.State is not DeliverySlotState.Without)
        {
            if (!lease.IsInDoubt)
                return lease;

            // The store was away for longer than the lease meanwhile. The turn is of no use until it says whose the run is.
            await lease.SettledAsync().ConfigureAwait(false);
            return await TakeTurnAsync(slot, lease, flowId).ConfigureAwait(false);
        }

        if (hostStopping.IsCancellationRequested)
        {
            await lease.DisposeAsync().ConfigureAwait(false);
            throw new DurableFlowInterruptedException(
                $"Host is stopping; durable flow '{flowId}' wake-up is abandoned for redelivery before its turn has come.");
        }

        await lease.SettledAsync().ConfigureAwait(false);
        if (lease.IsLost)
            return lease;

        await HandOverAsync(lease, flowId, hostStopping).ConfigureAwait(false);
        SafeLog.Try(
            (Logger: _logger, FlowId: flowId),
            static s => s.Logger.LogWarning(
                "Durable flow {FlowId} could go on, but for {Waited} no place among the running jobs of this subscriber has become free. The run goes on under a fresh delivery, on whichever replica takes it. " +
                "A job that takes longer than that has the place, or one that hangs. Raise the subscriber's MaxConcurrency or add replicas if this happens often.",
                s.FlowId,
                DurableFlowContext.TurnLimit));
        return null;
    }

    /// <summary>
    /// Has a fresh wake-up take over from this delivery, which has waited for too long to take the run up itself, and gives
    /// <paramref name="lease"/> back. An idle replica gets on with the run at once; without one the wake-up waits in the queue. Nothing
    /// of the run has begun here, so there is nothing to store.
    /// <para>
    /// A hand-over that fails is a failed attempt like any other. Only a host that stops hands the delivery back: some
    /// subscribers take no further job after the first <see cref="DurableFlowInterruptedException"/>.
    /// </para>
    /// </summary>
    private async Task HandOverAsync(FlowExecutionLease lease, string flowId, CancellationToken hostStopping)
    {
        await using (lease.ConfigureAwait(false))
        {
            try
            {
                // In the order of a park, and for its reason: the fresh wake-up takes a lease that changes for that of a
                // live execution, and acknowledges itself (see FlowExecutionLease.PauseRenewalAsync).
                if (!await lease.PauseRenewalAsync().ConfigureAwait(false))
                {
                    throw new InvalidOperationException(
                        $"Durable flow '{flowId}' could not be handed over to a fresh delivery: " +
                        "the flow state store has not answered a renewal of its execution lease. Nothing was published; the delivery is retried.");
                }

                using var outside = DurableFlowContext.LeaveAmbientTransaction();
                await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(flowId)).ConfigureAwait(false);
            }
            catch (Exception ex) when (hostStopping.IsCancellationRequested)
            {
                throw new DurableFlowInterruptedException(
                    $"Host is stopping; durable flow '{flowId}' wake-up could not be handed over and is abandoned for redelivery.", ex);
            }
        }
    }

    /// <summary>
    /// Re-publishes <paramref name="job"/> — the job this delivery AND the lease holder both
    /// carry — so that it comes back about when the holder's lease would lapse if the holder died
    /// now. The copy keeps the <see cref="WorkerJobEnvelope.JobId"/>: a fresh id would read as a
    /// different, redundant job at its next contention and be acknowledged on the holder's
    /// renewal, which is the loss this exists to prevent. The hop repeats at lease cadence while
    /// the holder lives; it finds a terminal ledger and acks once the holder finishes, or an
    /// expired lease it takes over once the holder dies.
    /// </summary>
    private async Task RepublishOwnJobPastLeaseAsync(
        IDelayedWorkerTransport transport,
        WorkerJobEnvelope job,
        FlowLeaseObservation holderLease,
        string flowId)
    {
        if (IsReplaced(job, flowId))
            return;

        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;

        // One renew interval past the persisted expiry, so a holder that is still alive has
        // visibly renewed by the time the hop lands. The expiry is store data this host does not
        // control (see MaxLeaseContentionWait above): bounded by that budget and by what the
        // transport can delay in one publish. Coming back early costs one more hop, never the run.
        var delay = (holderLease.ExpiresAtUtc is { } expiresAtUtc && expiresAtUtc > nowUtc
                ? expiresAtUtc - nowUtc
                : TimeSpan.Zero)
            + _options.ExecutionLeaseRenewInterval;
        if (delay > _options.MaxLeaseContentionWait)
            delay = _options.MaxLeaseContentionWait;
        if (delay > transport.MaxPublishDelay)
            delay = transport.MaxPublishDelay;

        var hop = CopyForRedelay(job, JobCopies.StampOf(job, FlowStateRetention.AddSaturating(nowUtc, delay)));
        await transport.PublishAsync(hop, delay).ConfigureAwait(false);
        NoteCopy(hop, flowId);

        // Guarded: the copy is published. A throw here would fail (NAK) this delivery while its copy
        // already exists. Both carry the holder's JobId, so neither is ever acknowledged as a
        // duplicate, and a provider that keeps throwing would double them at every lease cadence.
        SafeLog.Try(
            (Logger: _logger, FlowId: flowId, hop.NotBeforeUtc, Delay: delay),
            static s => s.Logger.LogInformation(
                "Durable flow {FlowId} wake-up re-published as the same job, due {NotBeforeUtc:O} ({Delay} from now, past the holder's lease); acknowledging this delivery.",
                s.FlowId,
                s.NotBeforeUtc,
                s.Delay));
    }

    /// <summary>
    /// Whether this process has published a later copy of <paramref name="job"/> already, so that this message, back because its
    /// acknowledgement was lost, can go without another one (see <see cref="JobCopies"/>).
    /// </summary>
    private bool IsReplaced(WorkerJobEnvelope job, string flowId)
    {
        if (KeyOf(job, flowId) is not { } key
            || !_copies.HasLater(key, job.NotBeforeUtc is { } stamp ? WorkerJobExecutor.AsUtc(stamp) : null))
        {
            return false;
        }

        SafeLog.Try(
            (Logger: _logger, FlowId: flowId),
            static s => s.Logger.LogDebug(
                "Durable flow {FlowId} wake-up has been delivered again although a later copy of it is under way already; acknowledging this delivery.",
                s.FlowId));
        return true;
    }

    /// <summary>The broker has taken <paramref name="copy"/>.</summary>
    private void NoteCopy(WorkerJobEnvelope copy, string flowId)
    {
        if (KeyOf(copy, flowId) is { } key)
            _copies.Note(key, copy.NotBeforeUtc!.Value);
    }

    private static string? KeyOf(WorkerJobEnvelope wakeUp, string flowId)
        => FlowLeaseContention.JobTag(wakeUp.JobId) is { } tag ? $"{tag}/{flowId}" : null;

    /// <summary>
    /// The same job with a new due time. The stall counters are left behind on purpose — they
    /// belong to the due-time chain that ended with this delivery.
    /// </summary>
    internal static WorkerJobEnvelope CopyForRedelay(WorkerJobEnvelope job, DateTime notBeforeUtc)
    {
        var copy = CopyOf(job);
        copy.NotBeforeUtc = notBeforeUtc;
        copy.LastRedelayRemaining = null;
        copy.RedelayStallCount = 0;
        return copy;
    }

    /// <summary>
    /// The same job, to be published once more. A copy, not the delivered instance: the transport
    /// still owns that one (the in-memory transport retries it as-is), and what is stamped on it
    /// would outlive a failed publish.
    /// </summary>
    internal static WorkerJobEnvelope CopyOf(WorkerJobEnvelope job) => new()
    {
        SchemaVersion = job.SchemaVersion,
        Call = job.Call,
        CorrelationId = job.CorrelationId,
        ReplyTarget = job.ReplyTarget,
        Context = job.Context,
        NotBeforeUtc = job.NotBeforeUtc,
        LastRedelayRemaining = job.LastRedelayRemaining,
        RedelayStallCount = job.RedelayStallCount,
        JobId = job.JobId,
        TraceParent = job.TraceParent,
        TraceState = job.TraceState
    };

    /// <inheritdoc />
    public Task CreateAndExecuteAsync(string flowId, string initialStateJson)
        => KeepingAMessageAsync(flowId, delivery => CreateAndExecuteCoreAsync(flowId, initialStateJson, delivery));

    private async Task CreateAndExecuteCoreAsync(string flowId, string initialStateJson, Delivery delivery)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentException.ThrowIfNullOrWhiteSpace(initialStateJson);

        // The carrier is the ledger wire format itself. A carrier this build cannot read is
        // deterministic: FlowStateUnreadableException propagates to the transport's retry and
        // dead-letter policy, which is the alarm — the same treatment an unreadable stored ledger
        // gets in ExecuteAsync, and for the same reason (acknowledging it would lose the start).
        var initial = FlowStateJson.Deserialize(initialStateJson, Quoted(flowId));
        if (!string.Equals(initial.FlowId, flowId, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"The start job for durable flow '{DiagnosticText.EscapedExcerpt(flowId)}' carries initial state for '{DiagnosticText.EscapedExcerpt(initial.FlowId ?? string.Empty)}'; refusing to create a ledger under the wrong id.");
        }

        if (ProgressClaimedBy(initial) is { } claim)
        {
            throw new InvalidOperationException(
                $"The start job for durable flow '{Quoted(flowId)}' is refused: the ledger it carries {claim}, so it is not that of a new run, and the flow would skip work nobody did. " +
                $"{nameof(IDurableFlows)}.{nameof(IDurableFlows.StartAsync)} never publishes such a job; find out who else writes to the worker stream.");
        }

        using (_propagation.EnterFlowJob(flowId))
        await using (var scope = new FlowServiceScope(_scopeFactory, flowId, _logger))
        {
            var store = WaitingForAnOutage(scope.ServiceProvider.GetRequiredService<IFlowStateStore>(), flowId, DeliverySlot.Current);
            var registered = FindRegistration(initial);
            var serviceProvider = scope.ServiceProvider;

            bool IsSameStart(FlowState existing)
            {
                Func<string?, string, bool> inputEquivalent = registered is not null
                    ? registered.InputEquivalent
                    : (persisted, requested) => ReflectedInputEquivalent(serviceProvider, existing, persisted, requested);
                return FlowStateConcurrency.IsSameStart(existing, initial.FlowTypeName, initial.InputTypeName, initial.InputJson, inputEquivalent);
            }

            // A start job outlives the run it started: a dead-letter replay, or a Kafka consumer
            // group rewound past it, delivers it again long after the run finished and its ledger
            // expired. Insert-if-absent then succeeds, and the "new" run re-executes every step —
            // and every side effect — of work that completed weeks ago. A start older than the
            // ledger lifetime with NO ledger behind it is that replay (or a start that never ran
            // and whose ledger would itself have expired by now, which an ExecuteAsync wake-up
            // would equally find gone): dropped, loudly. Checked only when the ledger is absent —
            // a live run past StateExpiry (a long park keeps its ledger through the retention
            // floor) still owns this job as its wake-up and takes the ordinary path below.
            for (var createAttempt = 1; ; createAttempt++)
            {
                if (StartedBeyondStateExpiry(initial, out var age)
                    && await store.LoadAsync(flowId).ConfigureAwait(false) is null)
                {
                    SafeLog.Try(
                        (Logger: _logger, FlowId: flowId, initial.FlowTypeName, Age: age, StateExpiry: _options.StateExpiry),
                        static s => s.Logger.LogError(
                            "Durable flow {FlowId} ({FlowType}) start job dropped: the start is {Age} old — past {StateExpiryOption} ({StateExpiry}) — and no ledger exists, so the run it started has finished and expired (or never ran within its ledger's lifetime). Re-creating it would re-execute completed work; start the flow again if it is still wanted.",
                            Quoted(s.FlowId), AsyncResponseTypeResolution.DescribeForDiagnostics(s.FlowTypeName), s.Age, $"{nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.StateExpiry)}", s.StateExpiry));
                    return;
                }

                // An id that a new run must not have may be that of a run which is stored: an older build has accepted it, and
                // this job is the run's wake-up. So the store is asked before the id is refused.
                var isStored = FlowStateConcurrency.FlowIdNotPortable(flowId) is not null
                    && string.Equals((await store.LoadCurrentAsync(flowId).ConfigureAwait(false))?.FlowId, flowId, StringComparison.Ordinal);
                if (!isStored && await FlowStateConcurrency.TryCreateAsync(store, flowId, initial, _options.StateExpiry).ConfigureAwait(false))
                {
                    // The starter died (or has not got there yet) between its publish and its own
                    // create: the job is the durable record of the start, so the ledger comes from it.
                    // Guarded: the ledger is created. A throw that repeats would dead-letter the start
                    // job and leave a Running, never-executed ledger that nothing wakes — the orphan
                    // that publishing first exists to prevent.
                    SafeLog.Try(
                        (Logger: _logger, FlowId: flowId, initial.FlowTypeName),
                        static s => s.Logger.LogInformation("Durable flow {FlowId} ({FlowType}) ledger created from its start job.", s.FlowId, AsyncResponseTypeResolution.DescribeForDiagnostics(s.FlowTypeName)));
                    break;
                }

                // A plain load decides the common case — StartAsync publishes before its own
                // create, so this job's create normally loses to the starter's — and executing ends
                // in lease- and revision-fenced writes. Only an answer that keeps the job from
                // executing is checked with a current read: a store whose loads can lag behind another
                // process's writes (Cosmos session reads) may not show this process the starter's
                // fresh create yet, and after MaxStartCreateAttempts misses a good start would go back
                // to the transport. Or it may still show an older run under a reused id, and the drop
                // below writes nothing for a fence to correct.
                var existing = await store.LoadAsync(flowId).ConfigureAwait(false);
                if (existing is null || !IsSameStart(existing))
                    existing = await store.LoadCurrentAsync(flowId).ConfigureAwait(false);

                if (existing is null)
                {
                    // The create lost to a ledger that is gone by the time it is read: a previous
                    // run under a reused id expiring (or being pruned) right between the two calls —
                    // every store has that window, and some widen it. Acknowledging here would lose the
                    // new run outright (the starter, for its part, leaves the create to this job),
                    // so the create is simply tried again; a start that has meanwhile aged past the
                    // ledger lifetime is still dropped above. Bounded: a store that keeps answering
                    // "exists" for a row it cannot load is a store fault, and the transport's retry
                    // and dead-letter policy is the alarm for it.
                    if (createAttempt < MaxStartCreateAttempts)
                    {
                        SafeLog.Try(
                            (Logger: _logger, FlowId: flowId, Attempt: createAttempt + 1),
                            static s => s.Logger.LogDebug(
                                "Durable flow {FlowId} start job lost its create to a ledger that is already expired or gone; creating again (attempt {Attempt}).",
                                s.FlowId, s.Attempt));
                        continue;
                    }

                    throw new InvalidOperationException(
                        $"The start job for durable flow '{flowId}' could neither create its ledger nor load the one the store reports as existing, " +
                        $"on each of {MaxStartCreateAttempts} attempts; the start is handed back to the worker transport.");
                }

                if (!IsSameStart(existing))
                {
                    // The id was reused for different work. The starter that published this job
                    // saw the same conflict on its own create and threw DurableFlowIdConflictException
                    // to its caller (a caller-chosen id already bound is refused before anything is
                    // published at all; only a start inside a transaction can miss both, and this line is
                    // all that is said of it then); executing the EXISTING run here would wake a flow nobody
                    // asked to wake, and a second one cannot live under the same id. Drop the job,
                    // loudly.
                    SafeLog.Try(
                        (Logger: _logger, FlowId: flowId, Existing: existing.FlowTypeName, Requested: initial.FlowTypeName),
                        static s => s.Logger.LogError(
                            "Durable flow {FlowId} start job dropped: the id is already bound to flow type {ExistingFlowType} with different input, not {RequestedFlowType}. Idempotent retries must use the same flow type, input type, and semantically identical input.",
                            s.FlowId,
                            AsyncResponseTypeResolution.DescribeForDiagnostics(s.Existing),
                            AsyncResponseTypeResolution.DescribeForDiagnostics(s.Requested)));
                    return;
                }

                // Same start, ledger already there (the starter's own create won, or this is a
                // redelivery / an idempotent re-start of a live run): fall through and execute it.
                break;
            }
        }

        await ExecuteCoreAsync(flowId, delivery).ConfigureAwait(false);
    }

    /// <summary>
    /// What <paramref name="initial"/>, the ledger a start job carries, claims to have behind it already, or
    /// <c>null</c> for a new run. The ledger is stored as it comes and its completed steps are skipped, so a message
    /// written by hand could start a payment flow whose authorization was already done. A child never comes
    /// this way: its parent writes its ledger and wakes it with <see cref="ExecuteAsync"/>. The names of steps
    /// and values are the message's content and are not repeated.
    /// </summary>
    private static string? ProgressClaimedBy(FlowState initial)
    {
        if (initial.Status != FlowRunStatus.Running)
            return $"is not {nameof(FlowRunStatus.Running)}";
        if (initial.Attempts != 0 || initial.AttemptsWithoutProgress is not null)
            return "has been executed before";
        if (initial.Steps is { Count: > 0 })
            return "has steps";
        if (initial.Values is { Count: > 0 })
            return "has values";
        if (initial.ParentFlowId is not null || initial.ParentStepName is not null)
            return "belongs to a parent flow";
        return initial.RetainUntilUtc is not null ? "is held for a wait" : null;
    }

    /// <summary>
    /// How often a start job tries its create when each attempt loses to a ledger that is gone by
    /// the time it is read (see <see cref="CreateAndExecuteAsync"/>).
    /// </summary>
    internal const int MaxStartCreateAttempts = 3;

    /// <summary>
    /// Whether the start job's carried ledger was stamped longer ago than a ledger lives
    /// (<see cref="DurableFlowOptions.StateExpiry"/> — every save, the terminal one included,
    /// retains it for at least that long past <see cref="FlowState.CreatedAtUtc"/>). A carrier
    /// without the stamp is never judged: there is nothing to measure.
    /// </summary>
    private bool StartedBeyondStateExpiry(FlowState initial, out TimeSpan age)
    {
        age = TimeSpan.Zero;
        if (initial.CreatedAtUtc is not { } createdAt)
            return false;

        var createdAtUtc = createdAt.Kind == DateTimeKind.Local ? createdAt.ToUniversalTime() : createdAt;
        age = _timeProvider.GetUtcNow().UtcDateTime - createdAtUtc;
        return age > _options.StateExpiry;
    }

    /// <inheritdoc />
    public async Task ResumeAsync(string flowId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        using var jobContext = _propagation.EnterFlowJob(flowId);
        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

        var state = await store.LoadAsync(flowId).ConfigureAwait(false);

        // Ignoring the resume writes nothing, so no fence corrects a stale read behind it: a store
        // whose loads can serve an older copy of a present ledger (Cosmos session reads from
        // another process) may still show the Suspended run an operator has just set back to
        // Running. Look again, authoritatively, before dropping the resume.
        if (state is not null && state.Status != FlowRunStatus.Running)
            state = await store.LoadCurrentAsync(flowId).ConfigureAwait(false);

        if (state is null)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId),
                static s => s.Logger.LogWarning("Durable flow {FlowId} cannot resume: no state (unknown, expired, or unreadable).", Quoted(s.FlowId)));
            return;
        }

        if (state.Status != FlowRunStatus.Running)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, state.Status),
                static s => s.Logger.LogDebug("Durable flow {FlowId} is already {Status}; ignoring resume.", s.FlowId, s.Status));
            return;
        }

        SafeLog.Try(
            (Logger: _logger, FlowId: flowId),
            static s => s.Logger.LogDebug("Durable flow {FlowId} resuming via worker transport.", s.FlowId));
        await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(flowId)).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task RecoverAsync(string flowId, object payload, string correlationId)
    {
        // The payload is checkpointed for good, so the wake-up has to stay too, whatever becomes of a
        // transaction that the caller has open.
        using var outside = DurableFlowContext.LeaveAmbientTransaction();
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentNullException.ThrowIfNull(payload);
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);

        using var jobContext = _propagation.EnterFlowJob(flowId);
        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();
        if (payload is UnreadableResponse unreadable)
        {
            await SettleUnreadableAsync(store, flowId, unreadable, correlationId).ConfigureAwait(false);
            return;
        }

        var checkpointed = false;
        var running = false;
        var lastStatus = FlowRunStatus.Running;
        string? recoveredStep = null;
        FlowState? checkpointedState = null;
        long sizeBefore = 0;

        bool CheckpointRecovered(FlowState state)
        {
            checkpointed = false;
            recoveredStep = null;
            checkpointedState = null;
            lastStatus = state.Status;
            running = state.Status == FlowRunStatus.Running;

            // Suspended runs still CHECKPOINT the recovered terminal payload — the response
            // exists nowhere else once this callback returns — but are never woken (see
            // below): suspension means an operator took manual control, and ResumeAsync
            // continues from the checkpoint instead of re-running the remote step.
            var checkpointable = running || state.Status == FlowRunStatus.Suspended;
            if (!checkpointable || state.Steps is null)
                return false;

            // A step that FAULTED on this id is not pending on it (see
            // DurableFlowContext.IsAwaitingResponse): the engine restarts it fresh, and flow code may
            // already have caught the fault and moved on. Completed here, the step would rewrite that
            // history, and the next replay would take the other branch. Such a response falls through
            // to the no-pending-step path below, like any other stale one.
            var pending = state.Steps.FirstOrDefault(pair => DurableFlowContext.IsAwaitingResponse(pair.Value, correlationId));
            if (pending.Value is null)
                return false;

            sizeBefore = FlowStateSize.Take(state);
            pending.Value.Completed = true;
            pending.Value.ResultJson = SerializeRecoveredResult(payload, pending.Value.PendingPayloadTypeFullName);
            pending.Value.PendingCorrelationId = null;
            pending.Value.PendingPayloadTypeFullName = null;
            pending.Value.Faulted = false;
            pending.Value.Message = "Terminal response recovered after subscriber loss.";
            pending.Value.CompletedAtUtc = _timeProvider.GetUtcNow().UtcDateTime;
            state.AttemptsWithoutProgress = null;
            state.LastMessage = $"Step '{pending.Key}' recovered after subscriber loss.";
            checkpointed = true;
            recoveredStep = pending.Key;
            checkpointedState = state;
            return true;
        }

        // Too large for the ledger, it is that at every redelivery. So it ends the run, as it does for a step
        // that is still waiting (see DurableFlowContext.HeldOutcome). But not for want of room for the engine's
        // own sentence about it, which gives way.
        FlowStateTooLargeException? tooLarge = null;
        async Task<bool> CheckpointAsync(IFlowStateStore target)
        {
            try
            {
                return await FlowStateConcurrency.MutateAsync(target, flowId, _options.StateExpiry, _timeProvider, CheckpointRecovered, makeRoom: FlowStateConcurrency.MakeRoom).ConfigureAwait(false);
            }
            catch (FlowStateTooLargeException ex) when (lastStatus is FlowRunStatus.Running)
            {
                // Not for a suspended run, which nothing but an operator ends: that response goes back to the
                // transport, which keeps it.
                tooLarge = ex;
                return true;
            }
        }

        var found = await CheckpointAsync(store).ConfigureAwait(false);

        // Nothing was checkpointed. That conclusion writes NOTHING — no revision fence stands
        // behind it to correct a stale read — and the callback is acknowledged with the payload
        // gone. A store whose loads can serve an older copy of a present ledger (Cosmos session
        // reads from a process that never received the holder's session token) may simply not show
        // this process the breadcrumb yet: look again, authoritatively, before concluding.
        //
        // Whatever status the first look reported, terminal ones included. A finished run's id can
        // be reused — its ledger deleted, a new run started under the same id — and a lagging copy
        // then still shows the PREVIOUS run, Succeeded or Failed, while the new one waits on this
        // very response. Trusting that copy would consume the response against the wrong generation
        // of the ledger: the registration would be deleted, and the new run stay pending until its
        // timeout.
        if (found && !checkpointed)
        {
            found = await CheckpointAsync(new CurrentReadFlowStateStore(store)).ConfigureAwait(false);
        }

        if (tooLarge is not null && recoveredStep is not null)
        {
            SafeLog.Try(
                (Logger: _logger, Error: tooLarge, FlowId: flowId, Step: recoveredStep, CorrelationId: correlationId),
                static s => s.Logger.LogError(
                    s.Error,
                    "Durable flow {FlowId} has received a response for step '{Step}' (correlationId {CorrelationId}) that can never be stored. The run ends as failed: sending the request again would repeat the remote operation and bring the same response.",
                    s.FlowId, s.Step, s.CorrelationId));
            await FailCoreAsync(
                flowId,
                new DurableFlowFailedException(DurableFlowContext.NeverStorable(recoveredStep, tooLarge), tooLarge),
                correlationId).ConfigureAwait(false);
            return;
        }

        if (!found)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, CorrelationId: correlationId),
                static s => s.Logger.LogWarning("Durable flow {FlowId} cannot recover response {CorrelationId}: no state found.", Quoted(s.FlowId), Quoted(s.CorrelationId)));
            return;
        }

        if (!checkpointed)
        {
            if (!running)
            {
                SafeLog.Try(
                    (Logger: _logger, FlowId: flowId, Status: lastStatus, CorrelationId: correlationId),
                    static s => s.Logger.LogDebug("Durable flow {FlowId} is {Status}; ignoring recovered correlationId {CorrelationId}.", s.FlowId, s.Status, Quoted(s.CorrelationId)));
                return;
            }

            // Still Running with no matching pending step: a previous delivery may have crashed
            // between checkpointing this response and enqueueing the run, making this redelivery
            // the only remaining wake-up. Re-enqueue instead of dropping — it is idempotent, and
            // worst case the job finds a live holder's lease and acks as a duplicate.
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, CorrelationId: correlationId),
                static s => s.Logger.LogDebug("Durable flow {FlowId} has no pending step for recovered correlationId {CorrelationId}; re-enqueueing execution to cover a checkpoint/enqueue crash window.", s.FlowId, Quoted(s.CorrelationId)));
            // An execution that waits in this process may not have been told then, either.
            _ledgerWrites.Announce(flowId);
            await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(flowId)).ConfigureAwait(false);
            return;
        }

        // A recovered response can be the write that takes the ledger past a warning band, and no
        // context saw it: the next execution seeds its warning above the ledger's new size.
        // Self-guarding: the checkpoint is committed, and the step-completed event and wake-up
        // below must follow it.
        DurableFlowContext.WarnIfWriteCrossedLedgerWarning(_logger, _options, checkpointedState!, sizeBefore);

        // The completion recorded here is the ONLY chance observers get to see this step finish:
        // the replayed execution short-circuits the now-memoized step without notifying. Notified
        // before the wake-up is enqueued so observers (e.g. the Testing probe's step waiters) see
        // the completion before the resumed run races past it. Best-effort by necessity: once the
        // checkpoint settles, the pending correlation id is gone, and a redelivered RecoverAsync
        // can no longer tell which step this response completed — an observer that throws here
        // loses the event (unlike run-finished, which re-derives from the persisted status).
        await jobContext.RunOutsideAsync(() => NotifyStepCompletedAsync(checkpointedState!, recoveredStep!, correlationId)).ConfigureAwait(false);

        // An execution that waits for this very answer in this process takes it from the ledger now. After the observers,
        // like the wake-up, and whatever becomes of that: it only finds this execution at work.
        _ledgerWrites.Announce(flowId);

        if (!running)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, CorrelationId: correlationId),
                static s => s.Logger.LogInformation(
                    "Durable flow {FlowId} checkpointed recovered correlationId {CorrelationId} while Suspended; not waking the run — ResumeAsync continues from the checkpoint.",
                    s.FlowId, Quoted(s.CorrelationId)));
            return;
        }

        SafeLog.Try(
            (Logger: _logger, FlowId: flowId, CorrelationId: correlationId),
            static s => s.Logger.LogDebug("Durable flow {FlowId} checkpointed recovered correlationId {CorrelationId}; resuming.", s.FlowId, Quoted(s.CorrelationId)));
        await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(flowId)).ConfigureAwait(false);
    }

    /// <summary>
    /// <see cref="RecoverAsync"/> for a response that this process cannot read. Throws its refusal while a step waits for it, and
    /// returns when the run has no use for it any more: after a deploy that has dropped a step together with its payload type,
    /// every late answer to that step would otherwise come back until its registration expires.
    /// </summary>
    private async Task SettleUnreadableAsync(IFlowStateStore store, string flowId, UnreadableResponse response, string correlationId)
    {
        // The answer "no" writes nothing that would correct it, so a copy that lags behind must not give it.
        var state = await store.LoadAsync(flowId).ConfigureAwait(false);
        if (!IsAwaited())
            state = await store.LoadCurrentAsync(flowId).ConfigureAwait(false);
        if (IsAwaited())
            throw response.Refusal;

        SafeLog.Try(
            (Logger: _logger, FlowId: flowId, CorrelationId: correlationId, State: state),
            static s => s.Logger.LogWarning(
                "Durable flow {FlowId} has no use for the response to correlationId {CorrelationId} any more, {Reason}. This process cannot read that response. It is acknowledged, and its recovery registration removed.",
                Quoted(s.FlowId),
                Quoted(s.CorrelationId),
                s.State switch
                {
                    null => "because there is no ledger of the run",
                    { Status: FlowRunStatus.Running or FlowRunStatus.Suspended } => "because none of its steps waits for that",
                    { Status: var status } => $"because the run is {status}"
                }));

        // It may be the only wake-up that is left, as for a response that can be read.
        if (state is { Status: FlowRunStatus.Running })
            await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(flowId)).ConfigureAwait(false);

        // A suspended run takes the answer as well (see RecoverAsync).
        bool IsAwaited() => state is { Status: FlowRunStatus.Running or FlowRunStatus.Suspended, Steps: { } steps }
            && steps.Values.Any(step => DurableFlowContext.IsAwaitingResponse(step, correlationId));
    }

    private async Task NotifyStepCompletedAsync(FlowState state, string stepName, string correlationId)
    {
        if (_observers.Length == 0)
            return;

        using var ambientScope = _propagation.Restore(state.Context);
        var stepEvent = new DurableFlowStepEvent(state.FlowId!, stepName, DurableFlowStepKind.Awaited, correlationId, WakeAtUtc: null);
        foreach (var observer in _observers)
            await observer.OnStepCompletedAsync(stepEvent).ConfigureAwait(false);
    }

    /// <summary>
    /// Serializes a recovered terminal payload for the step checkpoint AS THE STEP'S DECLARED
    /// response type (recorded at await time): replay deserializes the checkpoint as that declared
    /// type, and the recovered payload's runtime type may be a <c>[JsonPolymorphic]</c> derived
    /// whose runtime-type serialization omits the discriminator — breaking every replay against an
    /// abstract declared base, or silently truncating against a concrete one. Falls back to the
    /// runtime type when the recorded name is absent (ledgers written before it existed) or no
    /// longer resolves to a compatible type.
    /// </summary>
    private static string SerializeRecoveredResult(object payload, string? declaredTypeFullName)
    {
        var declaredType = declaredTypeFullName is null
            ? null
            : PayloadRecoveryClassifier.ResolvePayloadType(declaredTypeFullName);

        return declaredType is not null && declaredType.IsInstanceOfType(payload)
            ? AsyncResponseJson.Serialize(payload, declaredType)
            : AsyncResponseJson.Serialize(payload, payload.GetType());
    }

    /// <inheritdoc />
    public Task FailAsync(string flowId, Exception exception)
        => FailCoreAsync(flowId, exception, correlationId: null);

    public Task FailAsync(string flowId, Exception exception, string correlationId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        return FailCoreAsync(flowId, exception, correlationId);
    }

    private async Task FailCoreAsync(string flowId, Exception exception, string? correlationId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentNullException.ThrowIfNull(exception);

        using var jobContext = _propagation.EnterFlowJob(flowId);
        await using var scope = new FlowServiceScope(_scopeFactory, flowId, _logger);
        var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

        FlowState? updated = null;
        var failedNow = false;
        var stale = false;
        bool MarkFailed(FlowState state)
        {
            updated = state;
            failedNow = false;
            stale = false;
            if (state.Status != FlowRunStatus.Running)
                return false;

            // A correlation-scoped failure only counts against the step still pending on
            // that id (RecoverAsync parity): a dead worker's registration outlives the
            // replacement's, so a late error for a superseded or already-settled correlation
            // id must not fail a run that is live on another one. Nor one whose step FAULTED on
            // that id (DurableFlowContext.IsAwaitingResponse): the breadcrumb outlives the fault,
            // but the engine restarts the step fresh. A flow that caught the fault (a best-effort
            // step) has already moved on, and a late remote failure would end a healthy run; a flow
            // that did not catch it is in the transport's retry backoff, about to restart the step.
            if (correlationId is not null
                && (state.Steps is null
                    || !state.Steps.Values.Any(step => DurableFlowContext.IsAwaitingResponse(step, correlationId))))
            {
                stale = true;
                return false;
            }

            state.Status = FlowRunStatus.Failed;
            state.LastMessage = FlowLedgerText.Describe(exception);
            failedNow = true;
            return true;
        }

        // The message gives way where the ledger has no room for it: refused for its own text, this record would be
        // refused at every redelivery of the signal.
        var found = await FlowStateConcurrency.MutateAsync(store, flowId, _options.StateExpiry, _timeProvider, MarkFailed, makeRoom: FlowStateConcurrency.MakeRoom)
            .ConfigureAwait(false);

        // Ignoring the signal is concluded without a write, so nothing fences it: a store whose
        // loads can serve an older copy of a present ledger may not show this process the step now
        // pending on this id (RecoverAsync parity). Look again, authoritatively, before ignoring
        // the failure. Likewise a run that reads Suspended — an operator may just have set it back
        // to Running, and a lagging copy would drop the failure its resumed run still waits on —
        // and one that reads Succeeded or Failed: under a reused id that copy can be the PREVIOUS
        // run's. Acting on it would drop the failure the new run waits on, and notify observers and
        // the parent again of an outcome that belongs to a ledger already deleted.
        if (found && !failedNow)
        {
            var confirmed = await FlowStateConcurrency.MutateAsync(
                    new CurrentReadFlowStateStore(store), flowId, _options.StateExpiry, _timeProvider, MarkFailed, makeRoom: FlowStateConcurrency.MakeRoom)
                .ConfigureAwait(false);

            // A ledger that is gone by the second look leaves a terminal first look standing: the
            // run did finish, and the at-least-once re-notify below is all that is left to do for
            // it. It also keeps a test double mocking the store — Moq answers the default
            // interface member with null — re-notifying a finished run instead of reporting it
            // unknown. Not when the second pass marked the run failed and then lost the ledger
            // under its write (failedNow): that status was never persisted, and notifying it would
            // tell observers and the parent of a failure that exists nowhere.
            found = confirmed
                || (!failedNow && updated is { Status: FlowRunStatus.Succeeded or FlowRunStatus.Failed });
        }

        if (!found || updated is null)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId),
                static s => s.Logger.LogWarning("Durable flow {FlowId} cannot be failed: no state (unknown, expired, or unreadable).", Quoted(s.FlowId)));
            return;
        }

        if (stale)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, CorrelationId: correlationId),
                static s => s.Logger.LogDebug("Durable flow {FlowId} has no step pending on correlationId {CorrelationId}; ignoring stale failure signal.", s.FlowId, Quoted(s.CorrelationId)));
            return;
        }

        if (!failedNow)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId: flowId, updated.Status),
                static s => s.Logger.LogDebug("Durable flow {FlowId} is already {Status}; ignoring failure signal.", s.FlowId, s.Status));
            // At-least-once re-notify, as in ExecuteAsync: the prior delivery of this failure
            // signal may have marked the run and then died in its own run-finished notification.
            await NotifyEndedAsync(updated, jobContext).ConfigureAwait(false);
            return;
        }

        // An execution that waits in this process has nothing to wait for any more, and gives the run up.
        _ledgerWrites.Announce(flowId);

        // Run-finished observers BEFORE the parent wake-up, matching ExecuteAsync and the
        // already-terminal branch above: enqueueing the parent first would let it resume and
        // finish before this run's terminal event is recorded, and an observer throw after the
        // parent was already notified would re-enqueue the parent a second time on redelivery.
        await NotifyEndedAsync(updated, jobContext).ConfigureAwait(false);

        // Guarded: everything the signal had to do is done; a throw here would turn it into a
        // RecoveryCallbackFailedException, a redelivered signal, and a second parent wake-up.
        SafeLog.Try(
            (Logger: _logger, Error: exception, FlowId: flowId),
            static s => s.Logger.LogWarning(s.Error, "Durable flow {FlowId} failed via lost-subscriber routing: {Message}", s.FlowId, s.Error.Message));
    }

    /// <summary>The Generic Host's default stop budget, assumed when the transport's options do not say.</summary>
    private static readonly TimeSpan DefaultHostShutdownTimeout = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan MaxHandOverGrace = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Cancelled a moment after the host has begun to stop: when an awaited step hands its wait over to a
    /// fresh delivery. An answer in that moment still completes the step here. With nobody waiting for it, it
    /// goes through lost-subscriber recovery, where a refusal that the flow would have dealt with itself ends
    /// the run. The moment is a sixth of the stop budget and five seconds at most, which leaves the hand-over
    /// and everything else that drains the rest, and it counts from the stop, not from each wait.
    /// <para>
    /// It is also at most half of <paramref name="handlerStopWait"/>, where the transport's stop does not wait
    /// for a running handler until the host gives up. With the transport gone before the moment is over, the wait
    /// would never be handed over, and the delivery would come back with one more attempt. Where it does not wait
    /// at all there is no moment.
    /// </para>
    /// </summary>
    internal static CancellationToken HandOverDue(CancellationToken hostStopping, TimeSpan hostShutdownTimeout, TimeSpan? handlerStopWait, TimeProvider clock)
    {
        var grace = MaxHandOverGrace;
        if (hostShutdownTimeout / 6 < grace)
            grace = hostShutdownTimeout / 6;
        if (handlerStopWait is { } wait && wait / 2 < grace)
            grace = wait / 2;
        if (!hostStopping.CanBeCanceled || grace <= TimeSpan.Zero)
            return hostStopping;

        var due = new CancellationTokenSource();
        hostStopping.UnsafeRegister(_ => _ = CancelLaterAsync(), null);
        return due.Token;

        async Task CancelLaterAsync()
        {
            await EngineGuardTimers.Delay(grace, clock, CancellationToken.None).ConfigureAwait(false);
            due.Cancel();
        }
    }

    private DurableFlowContext CreateContext(
        IFlowStateStore store,
        FlowState state,
        FlowExecutionLease lease,
        DateTime deliveryStartedUtc,
        Func<IRecoveryStateStore?> recoveryStates,
        DeliverySlot? slot,
        FlowSignals.Watch ledgerWatch)
        => new(
            state,
            store,
            _builder,
            _propagation,
            _options,
            _subscriber,
            _recoverableSubscriber,
            _logger,
            lease,
            _timeProvider,
            _observers,
            _workerTransport,
            _channelDefaultWaitTimeout,
            _hostStopping,
            deliveryStartedUtc,
            recoveryStates,
            _handOverDue,
            _leftAtStop,
            slot,
            ledgerWatch,
            _withoutStore);

    private async Task<bool> InvokeFlowAsync(
        IServiceProvider serviceProvider,
        FlowState state,
        DurableFlowContext context)
    {
        // Statically-typed path for flows registered via WithDurableFlow<TFlow, TInput>(): no
        // type-name resolution, no MakeGenericType, no MethodInfo.Invoke — the path trimmed and
        // Native AOT apps rely on. Only for the input type registered: parsed as another one, the old
        // payload's renamed or added members would silently become defaults, and the remaining steps would
        // run against wrong input. A run with any other input is judged by the reflection path, which
        // executes what the class accepts and refuses the rest.
        if (FindRegistration(state) is { } registration)
        {
            var flow = ResolveFlowFromDi(serviceProvider, registration.FlowType);
            var input = state.InputJson is null ? null : registration.DeserializeInput(state.InputJson);
            try
            {
                await context.RunAsync(() => registration.ExecuteAsync(flow, context, input)).ConfigureAwait(false);
            }
            catch (Exception ex) when (context.IsSuspended && ex is not DurableFlowSuspendedException)
            {
                throw ParkOutranConversion(state, ex);
            }
            catch (Exception ex) when (context.Interruption is { } interruption && ex is not DurableFlowInterruptedException)
            {
                InterruptionOutranConversion(state, ex);
                interruption.Throw();
                throw;
            }
            catch (DurableFlowFailedException ex) when (context.EngineFailure is { SourceException: not DurableFlowFailedException } failure)
            {
                EngineFailureOutranConversion(state, ex, failure.SourceException);
                failure.Throw();
                throw;
            }

            await context.FlushProgressAsync().ConfigureAwait(false);
            return context.IsSuspended;
        }

        return await InvokeFlowByReflectionAsync(serviceProvider, state, context).ConfigureAwait(false);
    }

    /// <summary>
    /// A park committed — its wake-up is published and its lease released — and flow code then
    /// turned the park's cancellation into another exception (<c>catch (OperationCanceledException)
    /// { throw new DurableFlowFailedException(...); }</c> around a context call, or a wrapping
    /// rethrow). Taken at face value, that would fail the run terminally with its child still
    /// running, or retry a delivery whose continuation is already queued, and save through a lease
    /// the park has released. So the park stands: the conversion is logged and the execution ends
    /// suspended.
    /// </summary>
    private DurableFlowSuspendedException ParkOutranConversion(FlowState state, Exception converted)
    {
        // Guarded: this builds the exception that REPLACES the conversion. A throwing logging
        // provider's exception would take its place, and the committed park would read as a failed
        // delivery — retried and parked again, with another wake-up published each time.
        SafeLog.Try(
            (Logger: _logger, Error: converted, state.FlowId),
            static s => s.Logger.LogWarning(
                s.Error,
                "Durable flow {FlowId} parked (its wake-up is already published), but flow code converted the park's cancellation into {ExceptionType}; the run stays parked. Let DurableFlowInterruptedException — an OperationCanceledException — propagate from context calls.",
                s.FlowId,
                s.Error.GetType().FullName));
        return new DurableFlowSuspendedException(state.LastMessage ?? $"Flow {state.FlowId} is suspended.");
    }

    /// <summary>
    /// Reports that a failure of the engine's own work (<see cref="DurableFlowContext.EngineFailure"/>)
    /// overrules the terminal one that flow code has made of it: the store did not answer for a child's or
    /// a parent's ledger, a wake-up could not be published, an observer threw, or a trigger was about to suspend the run.
    /// The step it hit is undecided. Flow code that takes it for a failed one would end the run for good over a
    /// fault that a retry or a corrected flow gets past. Only a terminal failure is overruled; whatever else
    /// flow code throws is retried anyway.
    /// </summary>
    private void EngineFailureOutranConversion(FlowState state, Exception converted, Exception failure)
        => SafeLog.Try(
            (Logger: _logger, Error: failure, state.FlowId, Converted: converted),
            static s => s.Logger.LogWarning(
                s.Error,
                "Durable flow {FlowId} is retried although flow code failed it ({FlowFailure}): what it reacted to, attached here, is no failure of a step.",
                s.FlowId,
                s.Converted.Message));

    /// <summary>
    /// The host-stop counterpart of <see cref="ParkOutranConversion"/>: an in-process wait was
    /// interrupted and handed back — no wake-up exists, the delivery must be redelivered — and flow
    /// code turned the interruption into another exception. Taken at face value, a
    /// <see cref="DurableFlowFailedException"/> would fail the run terminally on a deploy. Any other
    /// type would read as a handler failure, cost the wake-up a broker delivery attempt, and in the end
    /// dead-letter it. The caller rethrows the interruption itself, which the transport recognises as a
    /// hand-back.
    /// </summary>
    private void InterruptionOutranConversion(FlowState state, Exception converted)
        // Guarded: the caller rethrows the interruption next — its TYPE is the hand-back signal,
        // and a throwing logging provider's exception would escape in its place.
        => SafeLog.Try(
            (Logger: _logger, Error: converted, state.FlowId),
            static s => s.Logger.LogWarning(
                s.Error,
                "Durable flow {FlowId} was interrupted by host stop (its delivery is handed back for redelivery), but flow code converted the interruption into {ExceptionType}; the delivery is still handed back. Let DurableFlowInterruptedException — an OperationCanceledException — propagate from context calls.",
                s.FlowId,
                s.Error.GetType().FullName));

    /// <summary>
    /// The fallback for a flow and input type without a registration. In a trimmed app it fails closed with
    /// guidance to register the flow; nothing is silently misexecuted.
    /// </summary>
    private async Task<bool> InvokeFlowByReflectionAsync(
        IServiceProvider serviceProvider,
        FlowState state,
        DurableFlowContext context)
    {
        // The TYPES are checked before anything is resolved from DI: the ledger's FlowTypeName is store data,
        // and resolving first would construct (and later dispose) whatever DI service it names. Any
        // registered type's constructor would then run on flow-store content before the check rejects it,
        // the same exposure the input type is bounded against below. The instance check is for
        // registrations whose factory returns something other than the service type.
        var reflected = ReflectedFlowContract.Resolve(state.FlowTypeName, state.InputTypeName);
        var flow = ResolveFlowFromDi(serviceProvider, reflected.FlowType);
        if (!reflected.Contract.IsInstanceOfType(flow))
            throw ReflectedFlowContract.Mismatch(state.FlowTypeName, state.InputTypeName);

        // Deserialize only AFTER the contract check above has passed: the ledger's InputTypeName is
        // attacker-controlled to anyone who can write the flow store, and STJ construction runs
        // setters/converters/[JsonConstructor] on whatever type it materializes. Requiring a
        // DI-registered flow that implements IDurableFlow<inputType> first bounds the constructible
        // set to input types the application actually declared, instead of any loadable CLR type.
        var input = state.InputJson is null ? null : JsonSafety.SafeDeserialize(state.InputJson, reflected.InputType);

        var execute = reflected.Execute;
        try
        {
            try
            {
                await context.RunAsync(() => (Task)execute.Invoke(flow, [context, input])!).ConfigureAwait(false);
            }
            catch (System.Reflection.TargetInvocationException ex) when (ex.InnerException is not null)
            {
                // A synchronously-thrown flow exception arrives wrapped; unwrap so terminal
                // DurableFlowFailedException handling (and user-visible stack traces) see the real one.
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
                throw;
            }
        }
        catch (Exception ex) when (context.IsSuspended && ex is not DurableFlowSuspendedException)
        {
            throw ParkOutranConversion(state, ex);
        }
        catch (Exception ex) when (context.Interruption is { } interruption && ex is not DurableFlowInterruptedException)
        {
            InterruptionOutranConversion(state, ex);
            interruption.Throw();
            throw;
        }
        catch (DurableFlowFailedException ex) when (context.EngineFailure is { SourceException: not DurableFlowFailedException } failure)
        {
            EngineFailureOutranConversion(state, ex, failure.SourceException);
            failure.Throw();
            throw;
        }

        await context.FlushProgressAsync().ConfigureAwait(false);
        return context.IsSuspended;
    }

    /// <summary>
    /// The start job's input comparison for a flow with no <see cref="DurableFlowRegistration"/> (one
    /// started through <c>IDurableFlows.StartAsync</c> but executed by reflection) — the counterpart of
    /// <see cref="DurableFlowRegistration.InputEquivalent"/>. The starter always compares by value (it
    /// knows <c>TInput</c>), and this comparison must not disagree with it. The JSON shape alone would, as
    /// soon as the input type gains a member: the starter re-enqueues the existing run, and this job would
    /// read <c>{"TenantId":7}</c> and <c>{"TenantId":7,"Region":null}</c> as different work and be dropped.
    /// <para>
    /// Both inputs are read as the ledger's input type and written back the same way — but only once
    /// the checks <see cref="InvokeFlowByReflectionAsync"/> makes before IT deserializes anything have
    /// passed, without constructing the flow: the type names are store data, so the input type must be
    /// one that a DI-registered flow class declares through <c>IDurableFlow&lt;TInput&gt;</c>. A name
    /// that does not resolve or pass those checks leaves the shape comparison standing; an input
    /// today's type cannot read is a mismatch, never an exception.
    /// </para>
    /// </summary>
    private static bool ReflectedInputEquivalent(IServiceProvider serviceProvider, FlowState existing, string? persisted, string requested)
    {
        if (FlowStateJson.JsonEquivalent(persisted, requested))
            return true;
        if (persisted is null)
            return false;

        try
        {
            var (flowType, inputType, _) = ReflectedFlowContract.Resolve(existing.FlowTypeName, existing.InputTypeName);
            if (serviceProvider.GetService<IServiceProviderIsService>()?.IsService(flowType) != true)
                return false;

            return FlowStateJson.JsonEquivalent(Normalize(persisted), Normalize(requested));

            string Normalize(string json)
                => JsonSafety.SafeDeserialize(json, inputType) is { } value ? AsyncResponseJson.Serialize(value, value.GetType()) : "null";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// Only a missing registration is reported as one. A registered flow the container cannot build —
    /// a dependency of its own is missing, its constructor throws — surfaces the container's exception:
    /// that names the cause, and the ledger keeps only the outer message.
    /// </summary>
    private static object ResolveFlowFromDi(IServiceProvider serviceProvider, Type flowType)
        => serviceProvider.GetService(flowType)
            ?? throw new InvalidOperationException(
                $"Durable flow type '{flowType.FullName}' is not registered in DI. Register it with " +
                $"WithDurableFlow<{flowType.Name}, TInput>() (or services.AddScoped<{flowType.Name}>()) so the flow can be " +
                "resolved on execute and resume.");

    /// <summary>
    /// Best-effort attempt-failure notification (see
    /// <see cref="IDurableFlowExecutionObserver.OnRunAttemptFailedAsync"/>): the attempt's own
    /// exception is already propagating for redelivery, so observer throws are swallowed instead
    /// of masking it.
    /// </summary>
    private async Task NotifyRunAttemptFailedAsync(FlowState state)
    {
        if (_observers.Length == 0)
            return;

        var runEvent = new DurableFlowRunEvent(state.FlowId!, state.Status, state.LastMessage);
        foreach (var observer in _observers)
        {
            try
            {
                await observer.OnRunAttemptFailedAsync(runEvent).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Guarded: a throwing provider would replace the attempt's own exception — on a
                // hand-back, the DurableFlowInterruptedException whose TYPE is all a transport
                // tells a hand-back from a failure by.
                SafeLog.Try(
                    (Logger: _logger, Error: ex, state.FlowId),
                    static s => s.Logger.LogWarning(
                        s.Error,
                        "A durable-flow execution observer threw in OnRunAttemptFailedAsync for {FlowId}; ignoring so the attempt's own failure propagates.",
                        s.FlowId));
            }
        }
    }

    /// <summary>
    /// Observer hook for terminal transitions. Fires AFTER the terminal save: an observer that
    /// throws here (crash injection) fails a delivery whose run is already terminal, so the
    /// redelivered execution re-notifies and acks — the run's outcome is never at stake, and the
    /// terminal event is delivered at least once.
    /// </summary>
    private async Task NotifyRunFinishedAsync(FlowState state)
    {
        if (_observers.Length == 0)
            return;

        var runEvent = new DurableFlowRunEvent(state.FlowId!, state.Status, state.LastMessage);
        foreach (var observer in _observers)
            await observer.OnRunFinishedAsync(runEvent).ConfigureAwait(false);
    }

    private async Task NotifyParentAsync(FlowState state)
    {
        if (string.IsNullOrWhiteSpace(state.ParentFlowId))
            return;

        // A suspended child cannot unblock its parent — the parent would only re-attach and go
        // back to waiting. The terminal transition after an operator un-suspends notifies then.
        if (state.Status == FlowRunStatus.Suspended)
            return;

        var parentFlowId = state.ParentFlowId;
        // Guarded: logged before the parent's wake-up is enqueued, which a throw here would skip.
        SafeLog.Try(
            (Logger: _logger, state.FlowId, state.Status, ParentFlowId: parentFlowId, state.ParentStepName),
            static s => s.Logger.LogInformation(
                "Durable child flow {FlowId} reached {Status}; resuming parent flow {ParentFlowId} step '{ParentStepName}'.",
                s.FlowId,
                s.Status,
                s.ParentFlowId,
                s.ParentStepName));

        // The child's outcome is recorded, whatever becomes of a transaction that the caller has open.
        using var outside = DurableFlowContext.LeaveAmbientTransaction();
        await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(parentFlowId)).ConfigureAwait(false);
    }
}
