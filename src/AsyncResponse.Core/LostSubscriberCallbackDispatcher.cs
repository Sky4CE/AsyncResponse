using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Transactions;

namespace AsyncResponse;

/// <summary>
/// Result of a lost-subscriber dispatch attempt.
/// </summary>
/// <param name="Action">
/// The recovery route the payload reported (<see cref="IAsyncResponsePayload.OnRecovery"/>):
/// <see cref="RecoveryAction.Resume"/>, <see cref="RecoveryAction.Fail"/>,
/// <see cref="RecoveryAction.KeepWaiting"/> (non-terminal checkpoint — nothing invoked, the
/// registration stays armed), or <c>null</c> when it could not be classified (no recovery state,
/// missing payload type, null payload, conversion failure) — treated as "do not resume".
/// </param>
/// <param name="CallbackInvoked">
/// <c>true</c> when a callback was invoked successfully — the recovery state is consumed and the
/// caller should delete it.
/// </param>
internal readonly record struct LostSubscriberDispatchResult(RecoveryAction? Action, bool CallbackInvoked)
{
    /// <summary>
    /// <c>true</c> when a waiter is live after all: one has subscribed since the caller found nobody. No
    /// callback was invoked and no state was consumed — the caller should look again and dispatch live.
    /// </summary>
    public bool RetryLive { get; init; }

    /// <summary>
    /// <c>true</c> when shared-correlation registrations legitimately took DIFFERENT routes in
    /// this one dispatch (each registration classifies as the payload type IT registered).
    /// <see cref="Action"/> stays <c>null</c> — no single action describes the aggregate — but
    /// diagnostics report the route as <c>mixed</c> rather than <c>unclassified</c>; each
    /// registration's own dispatch activity carries its true route.
    /// </summary>
    public bool RouteMixed { get; init; }

    /// <summary>
    /// <c>true</c> when the callback that the registration belongs to has published this itself while it ran. Whoever waited
    /// is gone, so a caller that keeps what no callback takes does not keep this.
    /// </summary>
    public bool FromItsOwnCallback { get; init; }
}

/// <summary>
/// The single decision point of the lost-subscriber fallback: when an async response is published
/// and no subscriber is listening (the original waiter died, e.g. with a redeploy/restart), this
/// dispatcher chooses and invokes the callback persisted in the <see cref="RecoveryState"/>.
/// <para>
/// For payload envelopes (<c>SetResponse</c>) the payload's
/// <see cref="IAsyncResponsePayload.OnRecovery"/> decides the route:
/// <see cref="RecoveryAction.Resume"/> goes to the resume callback;
/// <see cref="RecoveryAction.Fail"/> (and any unclassifiable payload, conservatively) goes to the
/// failure callback wrapped in an <see cref="AsyncResponseDomainFailureException"/>; and
/// <see cref="RecoveryAction.KeepWaiting"/> — a non-terminal checkpoint — invokes nothing and
/// leaves the registration armed for a later response. For exception envelopes
/// (<c>SetException</c>) the failure callback is always used.
/// </para>
/// <para>
/// What this process lacks says nothing about the payload: memory, an assembly, or the payload type of a durable flow's
/// step, which only the next version has. No callback is invoked then, and the publish throws
/// <see cref="RecoveryStateUnreadableException"/>, so that the response is delivered again.
/// </para>
/// <para>
/// The chosen callback receives the <em>materialized</em> payload (the registered payload type),
/// not the raw broker JSON — an <c>object</c>-/interface-/base-typed callback parameter must get
/// the concrete instance, or every type guard in the consuming flow silently fails.
/// </para>
/// <para>
/// The publisher stays a plain transport: it only reports "published, but nobody was listening" and
/// hands over to this dispatcher. This decision is independent of the live waiter's <c>Until</c>
/// predicate, which no longer exists once the waiter is lost.
/// </para>
/// </summary>
internal sealed class LostSubscriberCallbackDispatcher(
    IServiceScopeFactory _scopeFactory,
    AsyncResponseContextPropagation _propagation,
    ILogger _logger,
    TimeProvider? _timeProvider = null)
{
    private static readonly string FlowEngineName = typeof(IDurableFlowExecutor).FullName!;

    // The callbacks whose waits have been reported (WarnThatACallbackWaits), by the names in their registrations.
    private readonly OncePerKey _reportedWaits = new(capacity: 256);

    private readonly Throttle _unansweredQuestions = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// Loads every recovery registration for <paramref name="correlationId"/> and dispatches a lost
    /// response to each registration's resume/failure callback.
    /// </summary>
    public async Task<LostSubscriberDispatchResult> DispatchLostResponses<T>(
        IRecoveryStateStore recoveryStateStore,
        string correlationId,
        T response,
        string channel,
        CancellationToken cancellationToken,
        Func<ValueTask<bool>>? hasLiveSubscriber = null)
    {
        var recoveryStates = await FindLostRegistrationsAsync(recoveryStateStore, correlationId, hasLiveSubscriber, cancellationToken).ConfigureAwait(false);
        if (recoveryStates is null)
            return new LostSubscriberDispatchResult(null, false) { RetryLive = true };

        // Nothing to classify or invoke, so no wire form is built: that would serialize the whole
        // payload a second time on every typed publish that finds nobody at all, a late duplicate
        // or progress after completion included.
        if (recoveryStates.Count == 0)
            return await DispatchLostResponse(null, response, channel).ConfigureAwait(false);

        if (IsPublishedByItsOwnCallback(correlationId, "response"))
            return new LostSubscriberDispatchResult(null, false) { FromItsOwnCallback = true };

        // Classification and callbacks must see the payload exactly as a broker delivery would
        // have carried it, whichever process publishes.
        var wirePayload = WirePayload(response);

        var callbackInvoked = false;
        var route = new FanOutRoute();
        List<ExceptionDispatchInfo>? failures = null;
        var batchDeletion = recoveryStateStore as IRecoveryStateBatchDeletion;
        List<Guid>? consumed = null;

        try
        {
            foreach (var recoveryState in recoveryStates)
            {
                try
                {
                    var result = await DispatchLostResponse(recoveryState, wirePayload, channel, route).ConfigureAwait(false);
                    if (!result.CallbackInvoked)
                        continue;

                    callbackInvoked = true;
                    if (batchDeletion is not null)
                        (consumed ??= []).Add(recoveryState.RegistrationId);
                    else
                        await DeleteConsumedRegistrationAsync(recoveryStateStore, correlationId, recoveryState.RegistrationId).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
                        throw;

                    // Capture rather than re-throw a bare variable so the original throw site's stack
                    // trace survives the dispatch to the remaining registrations. EVERY failure is
                    // kept: settlement below classifies the whole set, not the first one.
                    (failures ??= []).Add(ExceptionDispatchInfo.Capture(ex));
                }
            }
        }
        finally
        {
            // Before settlement, and on a cancellation too: the consumed registrations are gone by
            // the time a residual failure propagates, exactly as with per-registration deletes.
            if (consumed is not null)
                await DeleteConsumedRegistrationsAsync(batchDeletion!, correlationId, consumed).ConfigureAwait(false);
        }

        if (failures is not null)
        {
            if (!callbackInvoked)
                ThrowUnsettled(failures, correlationId, "response", route);

            SettleResidualFailures(failures, correlationId, channel, "response", route);
        }

        return new LostSubscriberDispatchResult(route.Mixed ? null : route.Action, callbackInvoked) { RouteMixed = route.Mixed };
    }

    /// <summary>
    /// Loads every recovery registration for <paramref name="correlationId"/> and dispatches a lost
    /// exception to each registration's failure callback.
    /// </summary>
    public async Task<LostSubscriberDispatchResult> DispatchLostExceptions(
        IRecoveryStateStore recoveryStateStore,
        string correlationId,
        Exception exception,
        string channel,
        CancellationToken cancellationToken,
        Func<ValueTask<bool>>? hasLiveSubscriber = null)
    {
        var recoveryStates = await FindLostRegistrationsAsync(recoveryStateStore, correlationId, hasLiveSubscriber, cancellationToken).ConfigureAwait(false);
        if (recoveryStates is null)
            return new LostSubscriberDispatchResult(RecoveryAction.Fail, false) { RetryLive = true };

        if (recoveryStates.Count == 0)
            return new LostSubscriberDispatchResult(RecoveryAction.Fail, await DispatchLostException(null, exception, channel).ConfigureAwait(false));

        if (IsPublishedByItsOwnCallback(correlationId, "exception"))
            return new LostSubscriberDispatchResult(RecoveryAction.Fail, false) { FromItsOwnCallback = true };

        var callbackInvoked = false;
        var route = new FanOutRoute();
        route.Note(RecoveryAction.Fail);
        List<ExceptionDispatchInfo>? failures = null;
        var batchDeletion = recoveryStateStore as IRecoveryStateBatchDeletion;
        List<Guid>? consumed = null;

        try
        {
            foreach (var recoveryState in recoveryStates)
            {
                try
                {
                    if (!await DispatchLostException(recoveryState, exception, channel).ConfigureAwait(false))
                        continue;

                    callbackInvoked = true;
                    if (batchDeletion is not null)
                        (consumed ??= []).Add(recoveryState.RegistrationId);
                    else
                        await DeleteConsumedRegistrationAsync(recoveryStateStore, correlationId, recoveryState.RegistrationId).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
                        throw;

                    // Capture rather than re-throw a bare variable so the original throw site's stack
                    // trace survives the dispatch to the remaining registrations. EVERY failure is
                    // kept: settlement below classifies the whole set, not the first one.
                    (failures ??= []).Add(ExceptionDispatchInfo.Capture(ex));
                }
            }
        }
        finally
        {
            // Same as DispatchLostResponses: consumed registrations are removed before settlement.
            if (consumed is not null)
                await DeleteConsumedRegistrationsAsync(batchDeletion!, correlationId, consumed).ConfigureAwait(false);
        }

        if (failures is not null)
        {
            if (!callbackInvoked)
                ThrowUnsettled(failures, correlationId, "exception", route);

            SettleResidualFailures(failures, correlationId, channel, "exception", route);
        }

        // Exception envelopes always take the failure route, so the action is fixed at Fail.
        return new LostSubscriberDispatchResult(RecoveryAction.Fail, callbackInvoked);
    }

    /// <summary>
    /// Whether this publish comes from inside a callback that is running for the same id. The registration it finds is the
    /// callback's own, which goes only when that has returned: called for this one as well, it would publish again, and so on
    /// without end. So such a publish reaches whoever waits by now, and nobody else.
    /// </summary>
    private bool IsPublishedByItsOwnCallback(string correlationId, string kind)
    {
        if (RecoveryCallbackScope.CalledFor(correlationId, this) is not { } callback)
            return false;

        SafeLog.Try((Logger: _logger, callback.Target, Kind: kind, CorrelationId: correlationId), static state => state.Logger.LogWarning(
            "The {Kind} that was published to correlationId {CorrelationId} from inside recovery callback {Target} reaches nobody: the callback was called for that very id, nobody waits for it any more, and a callback is not called again for what it publishes itself.",
            state.Kind,
            state.CorrelationId,
            Describe(state.Target)));
        return true;
    }

    /// <summary>
    /// Says, once for each callback, what it costs that <paramref name="callback"/> waits for another response where the delivery
    /// has no place to give away: on Kafka, inside a worker job, under early ACK, in a publish of the application's.
    /// </summary>
    internal void WarnThatACallbackWaits(RecoveryCallbackScope callback)
    {
        if (!_reportedWaits.IsFirst($"{callback.Target.ServiceInterfaceFullName}\n{callback.Target.MethodName}"))
            return;

        SafeLog.Try((Logger: _logger, callback.Target), static state => state.Logger.LogWarning(
            "Recovery callback {Target} waits for another response, and whatever has called it waits along: a Kafka partition stands still, a worker job keeps its worker, a web request stays open. Let the callback enqueue a worker job or start a durable flow, and let that one wait.",
            Describe(state.Target)));
    }

    /// <summary>The target of a callback for a log line. Both names are text from the recovery store.</summary>
    private static string Describe(ReflectionInvocationDto target)
        => $"{AsyncResponseTypeResolution.DescribeForDiagnostics(target.ServiceInterfaceFullName)}.{DiagnosticText.EscapedExcerpt(target.MethodName, 256)}";

    /// <summary>
    /// The registrations of <paramref name="correlationId"/> whose waiter is gone, or <c>null</c> when a
    /// waiter is live and the signal has to be published to it.
    /// <para>
    /// The store is asked first, and then who is live. A wait subscribes before it registers: whoever has
    /// registered by the first question can be seen by the second, and an empty answer to the first may be a
    /// wait that is about to go live, so the second is asked then as well.
    /// </para>
    /// <para>
    /// After a "nobody" the store is asked once more. A wait removes its registration before it unsubscribes,
    /// so a registration that has gone meanwhile belongs to a wait that has just ended, maybe with this very
    /// signal: PUBLISH on a Redis primary counts nobody although the message reaches a waiter whose
    /// subscription sits on a replica. Its callback must not run as well. A registration that another one has
    /// replaced belongs to a wait that was taken up again (a flow's step registers anew, then removes the
    /// registration of the execution before it). That one is live by now and has not had the signal.
    /// </para>
    /// <para>
    /// Without <paramref name="hasLiveSubscriber"/> the first answer stands: a database channel has claimed the
    /// signal for recovery, and no waiter can get it any more. These channels hand in the answer of one lookup
    /// in place of their store, so for them it stands in any case. Nobody can have had a signal that they have
    /// not stored yet.
    /// </para>
    /// </summary>
    private static async Task<IReadOnlyList<RecoveryState>?> FindLostRegistrationsAsync(
        IRecoveryStateStore recoveryStateStore,
        string correlationId,
        Func<ValueTask<bool>>? hasLiveSubscriber,
        CancellationToken cancellationToken)
    {
        var found = await LoadRegistrationsAsync(recoveryStateStore, correlationId, hasLiveSubscriber, cancellationToken).ConfigureAwait(false);
        if (found is null || hasLiveSubscriber is null)
            return found;

        if (await hasLiveSubscriber().ConfigureAwait(false))
            return null;

        if (found.Count == 0)
            return found;

        var current = await LoadRegistrationsAsync(recoveryStateStore, correlationId, hasLiveSubscriber, cancellationToken).ConfigureAwait(false);
        if (current is null || ReferenceEquals(current, found))
            return current;

        var known = found.Select(static state => state.RegistrationId).ToHashSet();
        var lost = current.Where(state => known.Contains(state.RegistrationId)).ToList();
        var replaced = lost.Count < found.Count && lost.Count < current.Count;
        return replaced ? null : lost;
    }

    /// <summary>
    /// The registrations of <paramref name="correlationId"/>, or <c>null</c> when the store refused
    /// them as unreadable (<see cref="RecoveryStateUnreadableException"/>) while a live subscriber
    /// has appeared: the question who is live must still win over the refusal. Once any
    /// registration is unreadable the store refuses the whole lookup, readable siblings included,
    /// and a response that a waiter has subscribed in time to take live must not fail with the store's
    /// exception. With no live subscriber the refusal propagates, so the delivery is not acknowledged.
    /// </summary>
    private static async Task<IReadOnlyList<RecoveryState>?> LoadRegistrationsAsync(
        IRecoveryStateStore recoveryStateStore,
        string correlationId,
        Func<ValueTask<bool>>? hasLiveSubscriber,
        CancellationToken cancellationToken)
    {
        try
        {
            return await recoveryStateStore.GetAllAsync(correlationId, cancellationToken).ConfigureAwait(false);
        }
        catch (RecoveryStateUnreadableException) when (hasLiveSubscriber is not null)
        {
            if (await hasLiveSubscriber().ConfigureAwait(false))
                return null;

            throw;
        }
    }

    /// <summary>
    /// Rethrows for a fan-out in which NO registration's callback succeeded. A failure callback that has had
    /// all its attempts (<see cref="RecoveryCallbackFailedException"/>) wins, whatever its position: the ingress
    /// hands that back to the transport as it is. Any other transient failure is thrown with one attempt, for
    /// which the ingress repeats the publish first, and that would give the failure callback all its attempts
    /// once more each time. A payload that this process cannot read (<see cref="RecoveryStateUnreadableException"/>)
    /// comes after both, because it is still there when they have been dealt with.
    /// <para>
    /// Only an entirely deterministic set is rethrown as it is, as a backstop: a resume that can never be
    /// wired up is settled on its own registration's failure callback
    /// (<see cref="DispatchResumeFaultToFailureCallback"/>), and a failure callback's deterministic faults are
    /// logged and acknowledged where they happen.
    /// </para>
    /// </summary>
    private static void ThrowUnsettled(List<ExceptionDispatchInfo> failures, string correlationId, string kind, FanOutRoute route)
    {
        // Where no callback was called at all, this is a publish that has dispatched nothing, and those are not counted.
        if (!failures.TrueForAll(static failure => failure.SourceException is RecoveryStateUnreadableException))
            CountFailed(kind, route);

        foreach (var failure in failures)
        {
            if (failure.SourceException is RecoveryCallbackFailedException)
                failure.Throw();
        }

        // No successful sibling does not make a transient resume failure a business failure.
        // In particular, RecoverAsync may have checkpointed the response before its wake-up
        // publish failed. Escalating through SetException then consumes its registration without
        // publishing that wake-up. Preserve the original signal, to be repeated.
        ExceptionDispatchInfo? unreadable = null;
        foreach (var failure in failures)
        {
            if (failure.SourceException is RecoveryStateUnreadableException)
                unreadable ??= failure;
            else if (!IsPermanentCallbackFailure(failure.SourceException))
                throw new RecoveryCallbackFailedException(correlationId, attempts: 1, failure.SourceException);
        }

        (unreadable ?? failures[0]).Throw();
    }

    /// <summary>
    /// Settles a fan-out in which at least one registration's callback succeeded (and was consumed) while
    /// others failed. Several registrations under one id are an expected shape (a worker that died in the
    /// middle of a wait leaves its registration beside its replacement's), and each has a delivery guarantee
    /// of its own, so the verdict is taken over ALL failures, whatever their order.
    /// <para>
    /// A <b>deterministic</b> one (the target is unauthorized, unresolvable, not registered, or no longer
    /// binds) is logged: no repetition can fix it, and its registration stays for the watchdog. A
    /// <b>transient</b> one propagates as <see cref="RecoveryCallbackFailedException"/>, and a payload that this
    /// process cannot read as the <see cref="RecoveryStateUnreadableException"/> it is, so that the message is
    /// not acknowledged. The consumed registrations are deleted by now, so whoever repeats the message, the
    /// ingress within the delivery or the transport with the next one, reaches only the ones that failed. The
    /// message is acknowledged only when EVERY failure is deterministic.
    /// </para>
    /// </summary>
    private void SettleResidualFailures(List<ExceptionDispatchInfo> failures, string correlationId, string channel, string kind, FanOutRoute route)
    {
        ExceptionDispatchInfo? exhausted = null;
        ExceptionDispatchInfo? unreadable = null;
        Exception? transient = null;
        foreach (var failure in failures)
        {
            var residual = failure.SourceException;

            // Already the propagating shape (a sibling's failure-callback ladder was exhausted);
            // its own ladder logged it.
            if (residual is RecoveryCallbackFailedException)
            {
                exhausted ??= failure;
                continue;
            }

            if (residual is RecoveryStateUnreadableException)
            {
                unreadable ??= failure;
                continue;
            }

            // Every line of this dispatcher goes through SafeLog: it is the decision path of every
            // lost response, and a logging provider that throws (MEL rethrows a provider's
            // failure) must not decide whether a registration is kept, consumed, or failed.
            if (IsPermanentCallbackFailure(residual))
            {
                SafeLog.Try((Logger: _logger, Error: residual, Kind: kind, CorrelationId: correlationId, Channel: channel), static state => state.Logger.LogError(
                    state.Error,
                    "Lost-{Kind} dispatch for correlationId {CorrelationId} on {Channel} failed with a deterministic fault for one registration after another registration's callback succeeded; redelivery cannot fix it, so that registration stays registered for watchdog visibility.",
                    state.Kind,
                    state.CorrelationId,
                    state.Channel));
                continue;
            }

            transient ??= residual;
        }

        if (exhausted is not null || (transient is null && unreadable is not null))
        {
            CountFailed(kind, route);
            (exhausted ?? unreadable)!.Throw();
        }

        if (transient is null)
        {
            SafeLog.Try((Logger: _logger, Kind: kind, CorrelationId: correlationId, Channel: channel), static state => state.Logger.LogError(
                "Lost-{Kind} dispatch for correlationId {CorrelationId} on {Channel} partially failed with deterministic faults only; the message is acknowledged.",
                state.Kind,
                state.CorrelationId,
                state.Channel));
            return;
        }

        SafeLog.Try((Logger: _logger, Error: transient, Kind: kind, CorrelationId: correlationId, Channel: channel), static state => state.Logger.LogError(
            state.Error,
            "Lost-{Kind} dispatch for correlationId {CorrelationId} on {Channel} partially failed transiently after another registration's callback succeeded; the consumed registrations are deleted, the failed ones stay armed, and the message is not acknowledged, so that it is repeated for those alone.",
            state.Kind,
            state.CorrelationId,
            state.Channel));
        CountFailed(kind, route);
        throw new RecoveryCallbackFailedException(correlationId, attempts: 1, transient);
    }

    /// <summary>
    /// Counts a dispatch that ends with a failed callback. The channels count the ones that return, and with
    /// only those the metric would go quiet exactly while recovery does not work.
    /// </summary>
    private static void CountFailed(string kind, FanOutRoute route)
        => AsyncResponseDiagnostics.RecordLostSubscriber(kind, route.Action, callbackInvoked: true, route.Mixed, failed: true);

    /// <summary>Dispatches a successfully published payload that no subscriber received.</summary>
    public async Task<LostSubscriberDispatchResult> DispatchLostResponse<T>(RecoveryState? recoveryState, T response, string channel, FanOutRoute? route = null)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.lost_subscriber.dispatch",
            correlationId: recoveryState?.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.lost_subscriber.kind", "response");
        activity?.SetTag("asyncresponse.channel_name", channel);

        try
        {
            // The recovering process has no live Until predicate — the payload itself decides
            // whether this late response resumes the flow, fails it, or is a non-terminal
            // checkpoint to wait past. Classification also MATERIALIZES the payload as the
            // registered type; the chosen callback must receive that instance, never the raw
            // broker JSON (an object-typed parameter otherwise gets a JsonElement and every type
            // guard in the consuming flow silently fails). A null (unclassifiable) verdict is
            // treated conservatively as "do not resume", so a payload that cannot be understood
            // never takes the happy path.
            //
            // A payload type name past the resolution limits is never parsed (it can overflow the
            // stack inside the CLR's type-name parser — see IsWithinResolutionLimits), so it
            // classifies as unresolvable and takes the same conservative route.
            var classification = recoveryState is null
                ? default
                : PayloadRecoveryClassifier.Classify(response, recoveryState.PayloadTypeFullName);
            var action = classification.Action;
            route?.Note(action);

            // Another replica, or the next build, can tell what the response means. This one cannot, and that must not end
            // what waits for it. Without any callback there is nothing to deliver the response again for.
            if (recoveryState is not null
                && (recoveryState.ResumeCallback ?? recoveryState.FailureCallback) is not null
                && (classification.FaultOfThisProcess || (classification.TypeUnresolved && BelongsToADurableFlow(recoveryState))))
            {
                await SettleUnreadableAsync(recoveryState, NotReadableHere(recoveryState, classification.Fault)).ConfigureAwait(false);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", true);
                return new LostSubscriberDispatchResult(action, true);
            }

            // Said out loud: the response, which may well be a success, is about to take the
            // failure route because of this deployment, and nothing about the payload shows it.
            if (classification.TypeUnresolved)
            {
                SafeLog.Try((Logger: _logger, Channel: channel, PayloadTypeName: recoveryState?.PayloadTypeFullName), static state => state.Logger.LogError(
                    "The recovery registration for channel {Channel} names a payload type that is not resolved: {PayloadType}. The response is treated as unclassifiable (do not resume). Check that the type still exists under this name in an assembly this application references, or register a resolver (AsyncResponseTypeResolution).",
                    state.Channel,
                    AsyncResponseTypeResolution.DescribeForDiagnostics(state.PayloadTypeName)));
            }

            var callbackPayload = classification.MaterializedPayload ?? (object?)response;
            TagPayloadType(activity, classification.MaterializedPayload, recoveryState, response);
            AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, action);

            if (action == RecoveryAction.KeepWaiting)
            {
                // A non-terminal checkpoint (progress report) with nobody listening: invoking the
                // resume callback here would spawn a worker per checkpoint, and the failure route
                // would fail a flow that is still running — both consume the registration and leave
                // the REAL terminal response with nothing to route against (the flow then deadlocks
                // re-attached to a correlation id nothing can answer). Invoke nothing; the caller
                // keeps the registration armed, bounded by its TTL and visible to the watchdog.
                // Guarded, above all here: an exception of the logging provider would fail the
                // dispatch, and the ingress would escalate the checkpoint through SetException — to
                // the failure callback this branch exists to keep it from.
                SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogInformation(
                    "No subscribers for channel {Channel}; payload is a non-terminal checkpoint (KeepWaiting) — recovery registration retained.",
                    state.Channel));
                activity?.SetTag("asyncresponse.recovery.callback_invoked", false);
                return new LostSubscriberDispatchResult(action, false);
            }

            if (action != RecoveryAction.Resume)
            {
                if (recoveryState is null)
                {
                    SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogWarning(
                        "No subscribers and no recovery state for channel {Channel}.", state.Channel));
                    activity?.SetTag("asyncresponse.recovery.callback_invoked", false);
                    return new LostSubscriberDispatchResult(action, false);
                }

                var invoked = await DispatchToFailureCallback(recoveryState, classification, response, channel, activity).ConfigureAwait(false);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", invoked);
                return new LostSubscriberDispatchResult(action, invoked);
            }

            // action == Resume implies recoveryState is non-null (the verdict is null otherwise).
            if (recoveryState!.ResumeCallback == null)
            {
                // A resumable response with no resume callback registered: the flow cannot proceed,
                // which is exactly what the failure route reports — engage the armed failure
                // callback rather than repeatedly discarding the terminal signal until the
                // registration's TTL. Mirrors the unclassifiable route's conservatism. A
                // registration with NEITHER callback is only warned about and kept.
                if (recoveryState.FailureCallback != null)
                {
                    SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogWarning(
                        "No subscribers for channel {Channel}; payload is resumable but no resume callback is registered — routing to the failure callback.", state.Channel));
                    var fallbackInvoked = await DispatchToFailureCallback(recoveryState, classification, response, channel, activity).ConfigureAwait(false);
                    activity?.SetTag("asyncresponse.recovery.callback_invoked", fallbackInvoked);
                    return new LostSubscriberDispatchResult(action, fallbackInvoked);
                }

                SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogWarning(
                    "No subscribers for channel {Channel}; no resume callback available.", state.Channel));
                activity?.SetTag("asyncresponse.recovery.callback_invoked", false);
                return new LostSubscriberDispatchResult(action, false);
            }

            SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogWarning(
                "No subscribers for channel {Channel}; invoking resume callback.", state.Channel));

            try
            {
                var invocation = ReflectionExtensions.ResolveCallback(
                    recoveryState.ResumeCallback,
                    payload: callbackPayload,
                    exception: null,
                    correlationId: recoveryState.CorrelationId
                );

                // The outer fan-out settlement wraps transient failures for transport redelivery,
                // including a single failed resume. Infrastructure failure must not become a
                // business-failure callback. The outer catch only marks the activity before
                // rethrowing.
                await InvokeAsync(invocation, recoveryState).ConfigureAwait(false);
            }
            catch (Exception resumeFault) when (IsPermanentCallbackFailure(resumeFault))
            {
                return await DispatchResumeFaultToFailureCallback(recoveryState, callbackPayload, resumeFault, channel, activity).ConfigureAwait(false);
            }

            // The callback ran: a throwing logging provider must not report it as failed (the
            // registration would stay armed and the redelivery would invoke it again).
            SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogInformation("Resume callback invoked for channel {Channel}.", state.Channel));
            activity?.SetTag("asyncresponse.recovery.callback_invoked", true);

            return new LostSubscriberDispatchResult(action, true);
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Whether the flow engine made this registration, for a step that awaits the response. Its failure callback ends the run
    /// for good, and a success that this build does not understand is no reason for that. An application's own callback is
    /// handed the exception and decides for itself.
    /// </summary>
    private static bool BelongsToADurableFlow(RecoveryState recoveryState)
        => string.Equals((recoveryState.ResumeCallback ?? recoveryState.FailureCallback)?.ServiceInterfaceFullName, FlowEngineName, StringComparison.Ordinal);

    /// <summary>
    /// For a response that this process cannot read: returns when the flow engine says that its run has no use for it any more
    /// (<see cref="UnreadableResponse"/>), and throws <paramref name="refusal"/> while a step waits for it. Always throws for a
    /// callback of the application, which cannot be asked.
    /// </summary>
    private async Task SettleUnreadableAsync(RecoveryState recoveryState, RecoveryStateUnreadableException refusal)
    {
        if (!BelongsToADurableFlow(recoveryState) || recoveryState.ResumeCallback is not { MethodName: nameof(IDurableFlowExecutor.RecoverAsync) } resume)
            throw refusal;

        try
        {
            var invocation = ReflectionExtensions.ResolveCallback(resume, new UnreadableResponse(refusal), exception: null, recoveryState.CorrelationId);
            await InvokeAsync(invocation, recoveryState).ConfigureAwait(false);
        }
        catch (Exception ex) when (!ReferenceEquals(ex, refusal))
        {
            // The ledger's store is away, say, or this host has none. As long as nobody can tell, somebody may wait.
            SafeLog.Try((Logger: _logger, Level: _unansweredQuestions.TryPass() ? LogLevel.Warning : LogLevel.Debug, Error: ex, recoveryState.CorrelationId), static state => state.Logger.Log(
                state.Level,
                state.Error,
                "This process cannot read the response for correlationId {CorrelationId}, and could not find out whether its durable flow still waits for it. The response goes back to the transport. One such line a minute is a warning.",
                state.CorrelationId));
            throw refusal;
        }
    }

    private static RecoveryStateUnreadableException NotReadableHere(RecoveryState recoveryState, Exception? fault)
    {
        var payloadType = AsyncResponseTypeResolution.DescribeForDiagnostics(recoveryState.PayloadTypeFullName ?? string.Empty);
        return new RecoveryStateUnreadableException(
            recoveryState.CorrelationId,
            fault is null
                ? $"The response for correlation id '{recoveryState.CorrelationId}' is for a durable flow that waits for it, and its payload type '{payloadType}' is not resolved in this process. " +
                  "It was not acknowledged. Deploy a build that has the type to every replica that takes responses, or register a resolver for it (AsyncResponseTypeResolution)."
                : $"The response for correlation id '{recoveryState.CorrelationId}' could not be read as '{payloadType}' for want of something in this process, not because of the response: " +
                  "the inner exception says what. It was not acknowledged and no callback was run, so this or another replica gets it again.",
            fault);
    }

    /// <summary>Dispatches an exception envelope that no subscriber received.</summary>
    public async Task<bool> DispatchLostException(RecoveryState? recoveryState, Exception exception, string channel)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.lost_subscriber.dispatch",
            correlationId: recoveryState?.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.lost_subscriber.kind", "exception");
        activity?.SetTag("asyncresponse.channel_name", channel);
        activity?.SetTag("asyncresponse.exception_type", exception.GetType().FullName ?? exception.GetType().Name);
        AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, RecoveryAction.Fail);

        try
        {
            if (recoveryState?.FailureCallback == null)
            {
                SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogWarning(
                    "No subscribers for channel {Channel}; no failure callback available.", state.Channel));
                activity?.SetTag("asyncresponse.recovery.callback_invoked", false);
                return false;
            }

            SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogWarning(
                "No subscribers for channel {Channel}; invoking failure callback.", state.Channel));

            // The same ladder and the same settlement as the response route's failure callback: a
            // deterministic fault (unauthorized, unresolvable, malformed, no longer binding) is
            // logged and acknowledged with the registration kept. This route IS the SetException
            // escalation: rethrown, the fault would only make the transport redeliver it forever
            // (RabbitMQ's default requeue has no cap) and hand a direct SetException caller an
            // internal exception type.
            var invoked = await InvokeFailureCallbackAsync(recoveryState, payload: null, exception, channel, activity).ConfigureAwait(false);
            activity?.SetTag("asyncresponse.recovery.callback_invoked", invoked);

            return invoked;
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Routes a response that is not resumed — its payload declined
    /// (<see cref="IAsyncResponsePayload.OnRecovery"/> returned <see cref="RecoveryAction.Fail"/>),
    /// could not be classified, or has no resume callback to go to — to the failure callback,
    /// wrapped in an <see cref="AsyncResponseDomainFailureException"/>, so it takes the same path
    /// as a technical <c>SetException</c>. The callback receives the materialized payload when
    /// classification succeeded, the raw one otherwise; <paramref name="wirePayload"/> is the
    /// payload as the wire carried it, what
    /// <see cref="AsyncResponseDomainFailureException.PayloadJson"/> reports.
    /// </summary>
    private async Task<bool> DispatchToFailureCallback(RecoveryState recoveryState, RecoveryClassification classification, object? wirePayload, string channel, Activity? activity)
    {
        string? payloadJson = null;
        try
        {
            // The wire representation (declared-type-normalized JSON or raw ingress JSON), reused
            // verbatim for diagnostics. The MATERIALIZED instance, serialized by its runtime type,
            // would lack a polymorphic base's discriminator and every wire member the registered
            // type does not declare, and PayloadJson would differ from what was published.
            payloadJson = wirePayload switch
            {
                string s => s,
                JsonElement je => je.GetRawText(),
                null => AsyncResponseJson.Serialize(wirePayload),
                // Only a payload with no wire form reaches here (WirePayload's backstop): this
                // attempt fails like its publish-side one did, and is ignored below.
                _ => AsyncResponseJson.Serialize(wirePayload, wirePayload.GetType())
            };
        }
        catch (Exception)
        {
            // Ignore serialization failure here; the payload is only attached for diagnostics.
            // Under trimmed/AOT deployments this also covers payload types without registered
            // JSON metadata — the callback still fires, just without the diagnostic JSON.
        }

        // Size only, never the JSON itself: these run at Error/Warning in production, and the
        // payload body is business data (the same rule the ingress applies — no content, not even
        // a hash). The full JSON still travels on AsyncResponseDomainFailureException.PayloadJson,
        // which deliberately keeps it out of Exception.Message and therefore out of generic
        // exception logging.
        //
        // What reading the payload threw goes along: a remote operation that may have succeeded ends
        // as a failure here, and nothing else says why. The library's own readers name the position in
        // the body and never quote it (JsonSafety).
        var reason = DescribeFailureRoute(classification);
        if (recoveryState.FailureCallback == null)
        {
            SafeLog.Try((Logger: _logger, classification.Fault, Channel: channel, Reason: reason, Length: payloadJson?.Length ?? 0), static state => state.Logger.LogError(
                state.Fault,
                "No subscribers for channel {Channel} and the response {Reason}, but no failure callback is available; the response is NOT routed to resume. Payload: {PayloadLength} UTF-16 code units.", state.Channel, state.Reason, state.Length));
            return false;
        }

        SafeLog.Try((Logger: _logger, classification.Fault, Channel: channel, Reason: reason, Length: payloadJson?.Length ?? 0), static state => state.Logger.LogWarning(
            state.Fault,
            "No subscribers for channel {Channel}; response {Reason}, invoking failure callback. Payload: {PayloadLength} UTF-16 code units.", state.Channel, state.Reason, state.Length));

        // The type name goes into the exception's MESSAGE, which generic exception logging
        // sweeps up: bounded and escaped like every other quote of a persisted name. An ordinary
        // name passes through unchanged.
        var payloadTypeName = recoveryState.PayloadTypeFullName is { } registeredTypeName
            ? AsyncResponseTypeResolution.DescribeForDiagnostics(registeredTypeName)
            : null;
        var domainFailure = classification.Action == RecoveryAction.Fail
            ? new AsyncResponseDomainFailureException(recoveryState.CorrelationId, payloadTypeName, payloadJson)
            : new AsyncResponseDomainFailureException(recoveryState.CorrelationId, payloadTypeName, payloadJson, reason, classification.Fault);

        return await InvokeFailureCallbackAsync(recoveryState, classification.MaterializedPayload ?? wirePayload, domainFailure, channel, activity).ConfigureAwait(false);
    }

    /// <summary>
    /// Why a response is not resumed, worded to follow "the response" in a log line and in the
    /// exception message a failure callback stores. "Declined" is said only when the payload did.
    /// </summary>
    private static string DescribeFailureRoute(RecoveryClassification classification) => classification switch
    {
        { Action: RecoveryAction.Fail } => "declined to resume",
        { Action: RecoveryAction.Resume } => "asked to resume, but no resume callback is registered",
        { TypeUnresolved: true } => "could not be classified (its payload type does not resolve in this process)",
        { Fault: not null, FaultInVerdict: true } => $"could not be classified (its {nameof(IAsyncResponsePayload.OnRecovery)} threw)",
        { Fault: not null } => "could not be classified (it cannot be read as its payload type)",
        _ => "could not be classified"
    };

    /// <summary>
    /// Settles a resume that can never be wired up (<see cref="IsPermanentCallbackFailure"/>:
    /// unauthorized, unresolvable, malformed, not registered, no longer binding) on THIS
    /// registration: its own failure callback receives the fault (and the materialized payload),
    /// under the same ladder and settlement as every other failure-callback invocation, and a
    /// successful invocation consumes the registration.
    /// <para>
    /// Not rethrown out of the fan-out: the broker ingress would escalate the fault through
    /// <c>SetException</c> for the whole correlation id, and that reloads EVERY registration of the
    /// id and invokes their failure callbacks too. A sibling whose payload has just classified as
    /// <see cref="RecoveryAction.KeepWaiting"/>, a flow still running remotely, would be failed and
    /// deleted, leaving its real terminal response with nothing to route against. And a direct
    /// <c>SetResponse</c> caller would be handed the internal fault type.
    /// </para>
    /// </summary>
    private async Task<LostSubscriberDispatchResult> DispatchResumeFaultToFailureCallback(
        RecoveryState recoveryState,
        object? callbackPayload,
        Exception resumeFault,
        string channel,
        Activity? activity)
    {
        AsyncResponseDiagnostics.SetError(activity, resumeFault);

        if (recoveryState.FailureCallback == null)
        {
            // Nothing to fail the flow through: settled like an exception envelope without a
            // failure callback (keep the registration, acknowledge), but said at Error with the
            // fault, because a resume that cannot be wired up is a misconfiguration.
            SafeLog.Try((Logger: _logger, Error: resumeFault, Channel: channel), static state => state.Logger.LogError(
                state.Error,
                "Resume callback for channel {Channel} cannot be invoked (deterministic fault) and no failure callback is registered; the message is acknowledged and the registration stays for the watchdog.",
                state.Channel));
            activity?.SetTag("asyncresponse.recovery.callback_invoked", false);
            return new LostSubscriberDispatchResult(RecoveryAction.Resume, false);
        }

        SafeLog.Try((Logger: _logger, Error: resumeFault, Channel: channel), static state => state.Logger.LogError(
            state.Error,
            "Resume callback for channel {Channel} cannot be invoked (deterministic fault); routing the response to the registration's failure callback.",
            state.Channel));

        var invoked = await InvokeFailureCallbackAsync(recoveryState, callbackPayload, resumeFault, channel, activity).ConfigureAwait(false);
        activity?.SetTag("asyncresponse.recovery.callback_invoked", invoked);
        return new LostSubscriberDispatchResult(RecoveryAction.Resume, invoked);
    }

    /// <summary>
    /// Invokes <paramref name="recoveryState"/>'s failure callback and settles the outcome — the
    /// one policy every failure route shares (a response that declined to resume, an exception
    /// envelope, a resume that can never be wired up). Returns <c>true</c> once the callback ran;
    /// <c>false</c> for a deterministic fault, which is logged and acknowledged with the
    /// registration kept for the watchdog; and throws <see cref="RecoveryCallbackFailedException"/>
    /// when a transient fault outlasted the in-process ladder, so the transport redelivers.
    /// </summary>
    private async Task<bool> InvokeFailureCallbackAsync(
        RecoveryState recoveryState,
        object? payload,
        Exception exception,
        string channel,
        Activity? activity)
    {
        try
        {
            // Inside the try: a malformed persisted descriptor is a deterministic wiring fault
            // like any other and takes the same log-and-acknowledge settlement below.
            var invocation = ReflectionExtensions.ResolveCallback(
                recoveryState.FailureCallback!,
                payload: payload,
                exception: exception,
                correlationId: recoveryState.CorrelationId
            );

            // Bounded in-process retry, mirroring the ingress's transient-fault policy: a failure
            // callback is re-invocable by contract (broker redelivery re-invokes it the same way),
            // and the ladder rides out a dependency blip without costing the message a delivery.
            //
            // Retry only what a retry can fix. A fault that is deterministic by construction — a
            // callback whose target is not registered in DI, or whose persisted type/method no
            // longer resolves — fails identically on attempt 4. With everything treated as
            // transient, a single misconfiguration would spend the backoff ladder (up to 1.75 s) on
            // EVERY lost-response dispatch, on the publisher's thread, and compound with the
            // transport's own redelivery. Such a fault fails fast and loudly on the first attempt.
            await AsyncResponseRetry.ExecuteAsync(
                async _ =>
                {
                    await InvokeAsync(invocation, recoveryState).ConfigureAwait(false);
                    return true;
                },
                isTransient: static ex => !IsPermanentCallbackFailure(ex),
                maxAttempts: FailureCallbackAttempts,
                baseDelay: TimeSpan.FromMilliseconds(250),
                maxDelay: TimeSpan.FromSeconds(2),
                CancellationToken.None,
                _timeProvider).ConfigureAwait(false);

            SafeLog.Try((Logger: _logger, Channel: channel), static state => state.Logger.LogInformation("Failure callback invoked for channel {Channel}.", state.Channel));

            return true;
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);

            if (IsPermanentCallbackFailure(ex))
            {
                // Deterministic by construction: the same call fails the same way on every
                // delivery, so redelivery would only burn the transport's attempts (or hot-loop
                // on RabbitMQ's unbounded default). Swallow: the message is acknowledged, the
                // kept recovery row is surfaced by the watchdog's staleness report, and the
                // error log names the misconfiguration to fix.
                SafeLog.Try((Logger: _logger, Error: ex, Channel: channel), static state => state.Logger.LogError(
                    state.Error, "Failure callback for channel {Channel} cannot be invoked (deterministic fault); the message is acknowledged and the registration stays for the watchdog.", state.Channel));
                return false;
            }

            // Transient and exhausted: the response is a TERMINAL signal that, once acknowledged,
            // exists nowhere (the recovery row keeps the callback, not the payload; the watchdog
            // only reports). Propagate as a dedicated type the ingress passes through untouched —
            // no retry (the ladder above already ran) and no SetException escalation (that would
            // only re-invoke this same callback) — so the transport keeps the message for its own
            // bounded redelivery and dead-letter policy. On RabbitMQ's default MaxDeliveryAttempts
            // = 0 that is the documented unlimited requeue any failing handler gets; configure a
            // cap there as for worker jobs.
            SafeLog.Try((Logger: _logger, Error: ex, Channel: channel), static state => state.Logger.LogError(
                state.Error,
                "Failure callback for channel {Channel} failed on all {Attempts} attempts; the message is left unacknowledged for transport redelivery and the registration stays armed.",
                state.Channel,
                FailureCallbackAttempts));
            throw new RecoveryCallbackFailedException(recoveryState.CorrelationId ?? string.Empty, FailureCallbackAttempts, ex);
        }
    }

    /// <summary>In-process invocations of a failure callback per delivery before the delivery is handed back to the transport.</summary>
    internal const int FailureCallbackAttempts = 4;

    /// <summary>
    /// Whether a failed callback invocation is deterministic — the same call will fail the same
    /// way on every attempt, so retrying only burns the backoff ladder on the publish path.
    /// <para>
    /// Narrow on purpose: only faults raised while WIRING UP the call qualify — the target is
    /// unauthorized, its persisted descriptor is malformed, its persisted type no longer resolves,
    /// its service is not registered, its method does not bind, or a persisted argument no longer
    /// converts to its parameter. Each of them is a <see cref="CallbackTargetUnresolvableException"/>,
    /// raised before the method is entered. A failure thrown by the callback BODY is never classified
    /// here, whatever its type: a handler that throws <see cref="InvalidOperationException"/> for a
    /// transient reason is ordinary application code and keeps the full retry ladder, and so does one
    /// that throws <see cref="DllNotFoundException"/>, because another replica may have the library.
    /// A resume failing this way is routed to its own
    /// registration's failure callback; the broker ingress consults the same predicate to skip its
    /// retry ladder for such a fault should one still reach it.
    /// </para>
    /// </summary>
    internal static bool IsPermanentCallbackFailure(Exception exception)
        => exception is CallbackTargetUnresolvableException;

    /// <summary>
    /// Deletes a registration whose callback has already been invoked successfully. Best-effort by
    /// contract: the callback IS the outcome, and a cleanup fault must never be reinterpreted as a
    /// failed response. Rethrown here, it would make the ingress retry the whole delivery
    /// (re-invoking the callback) and then publish the CLEANUP exception through SetException,
    /// invoking the failure callback for a flow whose resume has already succeeded. A failed delete
    /// leaves the registration to its TTL and the watchdog; recovery is at-least-once, so a later
    /// delivery re-invoking the callback is within contract.
    /// <para>
    /// Deliberately NOT under the publisher's cancellation token: that token scopes the publish's
    /// own I/O (broker send, recovery-state lookup), and once the callback has run the delete is
    /// its bookkeeping. Under that token, a caller cancelling late — an HTTP <c>RequestAborted</c>
    /// while the resume runs — would leave the consumed registration armed for its TTL: the
    /// watchdog would flag a resumed flow as stuck, and a retried publish would re-invoke the
    /// callback. The store client's own timeouts bound the call, as they bound the channel's
    /// cleanup delete.
    /// </para>
    /// </summary>
    private async Task DeleteConsumedRegistrationAsync(
        IRecoveryStateStore recoveryStateStore,
        string correlationId,
        Guid registrationId)
    {
        try
        {
            await recoveryStateStore.TryDeleteAsync(correlationId, registrationId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Best-effort means best-effort: an exception of the logging provider would turn the
            // succeeded callback into a dispatch failure and a redelivery that invokes it again.
            SafeLog.Try((Logger: _logger, Error: ex, CorrelationId: correlationId, RegistrationId: registrationId), static state => state.Logger.LogWarning(
                state.Error,
                "Recovery callback for correlationId {CorrelationId} succeeded but deleting its registration {RegistrationId} failed; the registration remains until its TTL or the next delivery.",
                state.CorrelationId,
                state.RegistrationId));
        }
    }

    /// <summary>
    /// Removes every registration one fan-out consumed in a single store operation (see
    /// <see cref="IRecoveryStateBatchDeletion"/>): in a store that keeps a correlation id's
    /// registrations in one value, a delete per registration would rewrite the whole remainder each
    /// time, quadratic in the fan-out. Best-effort like <see cref="DeleteConsumedRegistrationAsync"/>.
    /// </summary>
    private async Task DeleteConsumedRegistrationsAsync(
        IRecoveryStateBatchDeletion batchDeletion,
        string correlationId,
        List<Guid> registrationIds)
    {
        try
        {
            await batchDeletion.TryDeleteManyAsync(correlationId, registrationIds, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger: _logger, Error: ex, CorrelationId: correlationId, registrationIds.Count), static state => state.Logger.LogWarning(
                state.Error,
                "Recovery callbacks for correlationId {CorrelationId} succeeded but deleting their {RegistrationCount} registration(s) failed; the registrations remain until their TTL or the next delivery.",
                state.CorrelationId,
                state.Count));
        }
    }

    /// <summary>
    /// Tags <c>asyncresponse.payload_type</c> with the payload's real type. The dispatch receives
    /// the WIRE form (a JSON string or <see cref="JsonElement"/>), whose runtime type says nothing:
    /// the tag would read <c>System.String</c> or <c>System.Text.Json.JsonElement</c> for every
    /// lost response. Prefers the materialized type, then the registration's persisted type name
    /// (store text, so bounded and escaped), then a typed instance; a raw payload with no
    /// registration leaves the tag unset rather than naming its JSON container.
    /// </summary>
    private static void TagPayloadType<T>(Activity? activity, object? materialized, RecoveryState? recoveryState, T response)
    {
        if (activity is null)
            return;

        if (materialized is not null)
            AsyncResponseDiagnostics.SetPayloadType(activity, materialized.GetType());
        else if (recoveryState?.PayloadTypeFullName is { } registeredTypeName)
            activity.SetTag("asyncresponse.payload_type", AsyncResponseTypeResolution.DescribeForDiagnostics(registeredTypeName));
        else if (response is not (null or JsonElement or string))
            AsyncResponseDiagnostics.SetPayloadType(activity, response.GetType());
    }

    /// <summary>
    /// Normalizes a typed payload to its WIRE representation — serialized as the publisher's DECLARED
    /// <typeparamref name="T"/>, exactly as <c>AsyncResponseEnvelope&lt;T&gt;</c> writes it. The live
    /// instance would leak state that never crosses the wire (<c>[JsonIgnore]</c>) into recovery
    /// routing, and its RUNTIME type would drop the polymorphic discriminators only the declared-type
    /// contract emits — either way the verdict would depend on which side of a serialization boundary
    /// the publisher sits. The marker interface is the one declared type that leaves the choice to the
    /// payload (<see cref="PayloadWireType"/>). Raw ingress payloads (<see cref="JsonElement"/> / JSON
    /// string) already are wire representations.
    /// </summary>
    private static object? WirePayload<T>(T response)
    {
        if (response is null or JsonElement or string)
            return response;

        try
        {
            return PayloadWireType.IsMarker<T>()
                ? AsyncResponseJson.Serialize(response, PayloadWireType.Of(response))
                : AsyncResponseJson.Serialize(response);
        }
        catch (Exception ex) when (!JsonSafety.IsFaultOfThisProcess(ex))
        {
            // No wire representation exists (unserializable payload — cycles, unregistered AOT
            // metadata). Every bundled channel serializes a typed publish BEFORE dispatching here
            // and throws to the publisher, so this is a backstop for a caller that does not. Hand
            // the instance through: the wire-only classifier treats it as unclassifiable, so it
            // takes the conservative failure route — a payload that could never have crossed the
            // wire never resumes a flow. A process that has run out of memory over it says nothing
            // about the payload: the publish fails then, as it does when the first serialization fails.
            return response;
        }
    }

    /// <summary>
    /// Invokes a callback under the context its registration captured, and under nothing that a propagator
    /// carries for whoever publishes the lost signal.
    /// <para>
    /// A propagator can restore a value but not take one away: on the publisher's flow, a callback
    /// registered without a tenant would run as the tenant whose webhook published the response. So
    /// where something of the publisher's would show through, the callback runs apart from that flow.
    /// The flow engine's callbacks always do. A run has its context in its ledger, and the wake-up they
    /// publish would join a transaction the publisher has open (PostgreSQL and SQL Server transports)
    /// and vanish if that rolls back, while the registration is consumed for good.
    /// </para>
    /// </summary>
    private Task InvokeAsync(ReflectionInvocationDto invocation, RecoveryState recoveryState)
    {
        var calledFrom = RecoveryCallbackScope.Current;
        var isFlowEngines = string.Equals(invocation.ServiceInterfaceFullName, FlowEngineName, StringComparison.Ordinal);
        if (!isFlowEngines && !PublisherShowsThrough(recoveryState.Context))
            return InvokeHereAsync(invocation, recoveryState, calledFrom);

        // What the library itself keeps ambient goes along: the trace, the ids a follow-up job is stamped
        // with, the place of the delivery, and that a job is running here, whose publishes the transports
        // find room for.
        var activity = Activity.Current;
        var place = DeliverySlot.Current;
        var correlationId = AsyncResponseContext.CorrelationId;
        var replyTarget = AsyncResponseContext.ReplyTarget;
        var insideJob = WorkerJobScope.Current is not null;
        var inMemoryFlow = InMemoryWorkerTransport.InJobScope.Marker;
        var timerOwner = InMemoryWorkerTransport.TimerAttribution.Current;

        // So does the publisher's transaction, for a callback of the application's: what that does to a
        // database is the publisher's to commit, as on the publisher's own flow. Outside the transaction it
        // would wait for the rows the publisher has changed, and the publisher for the callback.
        var transaction = isFlowEngines ? null : AmbientTransaction();

        // SuppressFlow throws when flow is suppressed already, and then nothing goes along anyway.
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(InvokeApartAsync);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(InvokeApartAsync);

        async Task InvokeApartAsync()
        {
            Activity.Current = activity;
            DeliverySlot.SetCurrent(place);
            using var ids = AsyncResponseContext.PushContext(correlationId, replyTarget);
            using var job = insideJob ? WorkerJobScope.EnterPartOfJob() : null;
            InMemoryWorkerTransport.InJobScope.Marker = inMemoryFlow;
            InMemoryWorkerTransport.TimerAttribution.Current = timerOwner;

            if (transaction is null)
                await InvokeHereAsync(invocation, recoveryState, calledFrom).ConfigureAwait(false);
            else
                await InvokeInTransactionAsync(transaction, invocation, recoveryState, calledFrom).ConfigureAwait(false);
        }
    }

    /// <summary>The transaction ambient here, if work can still join it: once its scope is complete, none can.</summary>
    private static Transaction? AmbientTransaction()
    {
        try
        {
            return Transaction.Current;
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    private async Task InvokeInTransactionAsync(Transaction transaction, ReflectionInvocationDto invocation, RecoveryState recoveryState, RecoveryCallbackScope? calledFrom)
    {
        var scope = new TransactionScope(transaction, TransactionScopeAsyncFlowOption.Enabled);
        try
        {
            await InvokeHereAsync(invocation, recoveryState, calledFrom).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                // After a failure, too: a scope that is left incomplete rolls the transaction back, and
                // that is for the publisher to decide.
                scope.Complete();
                scope.Dispose();
            }
            catch (Exception ex) when (ex is TransactionException or InvalidOperationException)
            {
                // The transaction has ended under the callback, or the callback has left a scope of its own
                // open. The publisher's scope will say so; here it would replace the callback's outcome.
            }
        }
    }

    /// <summary>
    /// Whether a propagator finds something on the publisher's flow that restoring
    /// <paramref name="context"/> would leave in force.
    /// </summary>
    private bool PublisherShowsThrough(IReadOnlyDictionary<string, string>? context)
    {
        Dictionary<string, string>? publishers;
        try
        {
            publishers = _propagation.Capture();
        }
        catch
        {
            // The propagator cannot tell. Away from the publisher's flow the callback is right either way.
            return true;
        }

        return publishers is not null
            && (context is null || publishers.Keys.Any(key => !context.ContainsKey(key)));
    }

    /// <summary>
    /// Invokes a callback on this flow, which is marked as the callback's until it has returned: what it does itself (a wait, a
    /// publish to the id it is called for) concerns whoever called it.
    /// </summary>
    private async Task InvokeHereAsync(ReflectionInvocationDto invocation, RecoveryState recoveryState, RecoveryCallbackScope? calledFrom)
    {
        var callback = RecoveryCallbackScope.Enter(this, calledFrom, recoveryState.CorrelationId, invocation);
        try
        {
            await CallAsync(invocation, recoveryState.Context).ConfigureAwait(false);
        }
        finally
        {
            await callback.EndAsync().ConfigureAwait(false);
        }
    }

    private async Task CallAsync(ReflectionInvocationDto invocation, IReadOnlyDictionary<string, string>? context)
    {
        var serviceScope = _scopeFactory.CreateAsyncScope();
        try
        {
            // Authorize first, on the raw persisted descriptor. Both the callback target and the
            // context carrier come out of the recovery store, so anyone who can write a row there
            // supplies both — and restoring the context first would let the row pick the ambient
            // tenant/principal an authorizer consults to decide whether that same row's target may
            // run. The scope exists by now only to resolve the authorizer; nothing has been invoked.
            ReflectionExtensions.ThrowIfNotAuthorized(
                serviceScope.ServiceProvider.GetService<IAsyncResponseCallbackAuthorizer>(),
                invocation.ServiceInterfaceFullName,
                invocation.MethodName);

            // The recovery callback may run in a different deployment than the original waiter, so
            // restore any ambient context captured at registration before resolving and invoking it.
            using var contextScope = _propagation.Restore(context);
            await serviceScope.ServiceProvider.InvokeAsync(invocation).ConfigureAwait(false);
        }
        finally
        {
            await serviceScope.DisposeAfterCallAsync(invocation, _logger).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The route of one fan-out: the one its registrations took, or mixed where they took different ones.
    /// Noted before a callback is called, so that a registration whose callback fails counts as well.
    /// </summary>
    internal sealed class FanOutRoute
    {
        private bool _noted;

        public RecoveryAction? Action { get; private set; }

        public bool Mixed { get; private set; }

        public void Note(RecoveryAction? action)
        {
            if (!_noted)
                Action = action;
            else if (Action != action)
                Mixed = true;
            _noted = true;
        }
    }
}
