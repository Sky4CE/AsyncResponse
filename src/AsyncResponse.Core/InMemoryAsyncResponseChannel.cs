using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;

namespace AsyncResponse;

/// <summary>
/// Process-local response channel registered by <c>AddAsyncResponse().WithInMemoryChannel()</c>.
/// It provides the async-response programming model without Redis or another broker-backed channel.
/// Waiters, subscriptions, and recovery state are all in memory and disappear when the process
/// exits.
/// <para>
/// The channel implements the full <see cref="IRecoverableAsyncResponseSubscriber"/> surface:
/// lost-subscriber recovery callbacks are stored in the (process-local) recovery store and fire
/// when a response arrives with no live waiter — the same routing the durable channels run.
/// Recovery therefore works within one process lifetime (and across the simulated restarts of
/// AsyncResponse.Testing, which preserves the store instance); only a real process exit loses it.
/// </para>
/// </summary>
internal sealed class InMemoryAsyncResponseChannel : IAsyncResponsePublisher, IRawAsyncResponsePublisher, IRecoverableAsyncResponseSubscriber, IActiveSubscriberProbe
{
    private readonly ConcurrentDictionary<string, SubscriptionGroup> _subscriptions = new(StringComparer.Ordinal);
    private readonly IRecoveryStateStore _recoveryStateStore;
    private readonly InMemoryAsyncResponseOptions _options;
    private readonly LostSubscriberCallbackDispatcher _lostSubscriberDispatcher;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<InMemoryAsyncResponseChannel> _logger;

    /// <summary>How much of a remote failure message the wait activity's status quotes.</summary>
    private const int RemoteFailureStatusLength = 256;

    /// <summary>Creates a process-local async-response channel.</summary>
    public InMemoryAsyncResponseChannel(
        IServiceScopeFactory scopeFactory,
        IRecoveryStateStore recoveryStateStore,
        IOptions<InMemoryAsyncResponseOptions> options,
        AsyncResponseContextPropagation propagation,
        ILogger<InMemoryAsyncResponseChannel> logger,
        TimeProvider? timeProvider = null)
    {
        _recoveryStateStore = recoveryStateStore;
        _options = options.Value;
        _options.Validate();
        _propagation = propagation;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _lostSubscriberDispatcher = new LostSubscriberCallbackDispatcher(scopeFactory, propagation, logger, _timeProvider);
    }

    /// <inheritdoc />
    public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(
        string correlationId,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(
            correlationId,
            resumeCallback: null,
            failureCallback: null,
            completionPredicate,
            timeout);

    /// <inheritdoc />
    public Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback = null,
        ReflectionCallDto? failureCallback = null,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(
            correlationId,
            resumeCallback,
            failureCallback,
            completionPredicate,
            timeout);

    private async Task<IAsyncResponseWaiter<T>> CreateResponseWaiterCore<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback,
        ReflectionCallDto? failureCallback,
        Func<T, ValueTask<bool>>? completionPredicate,
        TimeSpan? timeout) where T : IAsyncResponsePayload
    {
        CorrelationIdGuard.ThrowIfUnusable(correlationId);

        // Same contract as the durable channels: recovery callbacks are only meaningful when the
        // payload can say whether a late response resumes or fails the flow. Enforcing it here too
        // keeps the in-memory channel an honest stand-in — a flow that would fail this check on
        // Redis fails it identically in a test.
        if ((resumeCallback is not null || failureCallback is not null)
            && !AsyncResponsePayloadReflection.OverridesOnRecovery(typeof(T)))
        {
            throw new InvalidOperationException(
                $"Payload type '{typeof(T)}' registers lost-subscriber recovery callbacks on the in-memory channel " +
                $"but does not override {nameof(IAsyncResponsePayload)}.{nameof(IAsyncResponsePayload.OnRecovery)}(). " +
                "Override it to declare what each response does to the flow — RecoveryAction.Resume, " +
                "RecoveryAction.Fail, or RecoveryAction.KeepWaiting for non-terminal checkpoints; the recovery " +
                "routing needs this to classify a response that arrives after the waiter was lost.");
        }

        var hasCustomPredicate = completionPredicate is not null;
        completionPredicate ??= static _ => new ValueTask<bool>(true);
        timeout ??= _options.DefaultTimeout ?? _options.RecoveryStateExpiry;
        // BEFORE any side effect. Past the ~49.7-day BCL timer ceiling the timer would throw when
        // it is armed, after the subscription and recovery state exist, and leak both; a timeout of
        // zero would end a fully registered waiter at once.
        AsyncResponseChannelOptions.EnsureWaiterTimeoutSupported(timeout.Value);

        // The registration is saved ONCE and never refreshed, so it lasts as long as the wait, as
        // on Redis and the database channels. With RecoveryStateExpiry alone (30 minutes by default
        // here), a longer wait would outlive its own registration: a response landing in the tail
        // of the wait after the waiter was lost would find nothing to route against and be dropped.
        var registrationExpiry = timeout.Value > _options.RecoveryStateExpiry ? timeout.Value : _options.RecoveryStateExpiry;

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.wait", correlationId: correlationId);
        activity?.SetTag("asyncresponse.channel", "inmemory");
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));
        activity?.SetTag("asyncresponse.timeout_seconds", timeout.Value.TotalSeconds);

        var subscription = new Subscription<T>(
            owner: this,
            correlationId,
            timeout.Value,
            completionPredicate,
            activity,
            // Only restore the subscribe-time ambient context during dispatch when there is a user
            // completion predicate to run under it. With the default (always-complete) predicate,
            // nothing on the dispatch path observes ambient context, so capturing it would only buy
            // a per-dispatch ExecutionContext.Run plus its capturing closure. The waiter's own
            // continuation flows its own context regardless (RunContinuationsAsynchronously).
            hasCustomPredicate ? ExecutionContext.Capture() : null);

        AddSubscription(correlationId, subscription);

        try
        {
            await _recoveryStateStore.SaveAsync(
                correlationId,
                new RecoveryState
                {
                    RegistrationId = subscription.Id,
                    CorrelationId = correlationId,
                    ResumeCallback = resumeCallback,
                    FailureCallback = failureCallback,
                    PayloadTypeFullName = typeof(T).FullName,
                    RegisteredAtUtc = _timeProvider.GetUtcNow().UtcDateTime,
                    Context = _propagation.Capture()
                },
                registrationExpiry).ConfigureAwait(false);

            if (subscription.CleanupStarted)
            {
                // A response settled the wait while the registration was still being written:
                // cleanup's delete ran before the save committed, so compensate with a second
                // delete. Best-effort, mirroring the broker channels — the waiter already holds
                // its response, so a failed delete must not fail the create; TTL and the recovery
                // watchdog back it.
                try
                {
                    await _recoveryStateStore.TryDeleteAsync(correlationId, subscription.Id).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    SafeLog.Try((Logger: _logger, Error: ex, CorrelationId: correlationId), static state => state.Logger.LogError(
                        state.Error,
                        "Post-save recovery-state compensation delete failed for correlationId {CorrelationId}; the registration remains until TTL.",
                        state.CorrelationId));
                }
            }
            else
            {
                subscription.ArmTimeout();
            }

            // Guarded: the wait is fully registered (subscription, recovery state, timer) by now,
            // and a Debug provider that throws would tear all of it down and fail the create.
            SafeLog.Try((Logger: _logger, CorrelationId: correlationId, Timeout: timeout.Value), static state =>
            {
                if (state.Logger.IsEnabled(LogLevel.Debug))
                    state.Logger.LogDebug("Waiting for response on correlationId {CorrelationId} with timeout {Timeout}.", state.CorrelationId, state.Timeout);
            });
        }
        catch (Exception ex) when (subscription.ResponseTask.IsCompletedSuccessfully || subscription.ResponseTask.IsFaulted)
        {
            // The wait already settled: a dispatched response completed the waiter while the
            // registration step was still in flight, and the step — the recovery-state save —
            // then failed. The response in hand outranks the builder's "throw so the trigger
            // never fires" contract: rethrowing would discard a delivered response, the exact
            // loss this library exists to prevent, and the success path for this same
            // interleaving already returns the completed waiter. Cleanup runs on the dispatch
            // path, so nothing is leaked; a save that still committed is compensated above or
            // expires via TTL. The filter demands an actual settlement (result or fault): a
            // canceled task means NO response was delivered — e.g. a future channel-wide teardown
            // canceling in-flight registrations — and takes the rethrow path below. The log is
            // guarded for the same reason: a throwing logging provider must not turn the
            // delivered response into a create failure after all.
            try
            {
                _logger.LogWarning(ex,
                    "Registration step failed after a delivery settled correlationId {CorrelationId}; returning the completed waiter.",
                    correlationId);
            }
            catch
            {
                // The logger is what is failing; the completed waiter is returned regardless.
            }
        }
        catch (Exception ex)
        {
            // Clean up first, report second: the log call is the part that can throw. Logged first,
            // a throwing logger would leave a zombie subscription behind — no timer armed, read as
            // a live waiter by the probe forever, silently consuming the next response for the id.
            AsyncResponseDiagnostics.SetError(activity, ex);
            await subscription.DisposeCleanupAsync(keepRecovery: false).ConfigureAwait(false);

            // The filter above ran BEFORE this drain: a delivery that was still inside the Until
            // predicate (holding the dispatch gate) when the save failed had not settled the wait
            // yet, and the drain is exactly what let it finish. A rethrow now would discard a
            // response the publisher has already counted as delivered, and nothing could recover
            // it. Same answer as the filter: the response in hand wins. Excluded: the drain's OWN
            // lapse, which faults the wait as indeterminate — no delivery settled it, and returning
            // that waiter would let the trigger fire with nothing registered.
            if (SettledByDelivery(subscription.ResponseTask))
            {
                SafeLog.Try((Logger: _logger, Error: ex, CorrelationId: correlationId), static state => state.Logger.LogWarning(
                    state.Error,
                    "Registration step failed while a delivery was settling correlationId {CorrelationId}; returning the completed waiter.",
                    state.CorrelationId));
                return new InMemoryAsyncResponseWaiter<T>(subscription.ResponseTask, subscription.DisposeCleanupAsync);
            }

            try
            {
                _logger.LogError(ex, "Failed to create in-memory waiter for correlationId {CorrelationId}.", correlationId);
            }
            catch
            {
                // The logger is what is failing; the registration failure below is what the caller needs.
            }

            // Rethrow instead of returning a pre-faulted waiter: the builder's contract is that
            // the trigger runs only once the subscription AND recovery state exist. A returned
            // waiter would still let the trigger fire the remote operation with no registration
            // left to receive (or recover) its response. Cleanup cancels ResponseTask, so no
            // pending task is left behind.
            throw;
        }

        return new InMemoryAsyncResponseWaiter<T>(subscription.ResponseTask, subscription.DisposeCleanupAsync);
    }

    // Settled by a published signal — a result, or a published failure — as opposed to the
    // disposal drain's own indeterminate lapse or the cleanup's cancel.
    private static bool SettledByDelivery(Task responseTask)
        => responseTask.IsCompletedSuccessfully
           || (responseTask.IsFaulted && responseTask.Exception?.InnerException is not AsyncResponseIndeterminateDeliveryException);

    /// <inheritdoc />
    public Task SetResponse<T>(T response, string correlationId, CancellationToken cancellationToken = default) where T : IAsyncResponsePayload
        => SetResponseCore(response, correlationId, cancellationToken);

    Task IRawAsyncResponsePublisher.SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken)
        => SetRawResponseJsonCore(new RawJsonResponse(responseJson), correlationId, cancellationToken);

    // Intentionally duplicated with SetRawResponseJsonCore: this is a microbenchmarked publish hot
    // path. Sharing it through a generic, a delegate or a helper is prettier but costs measurable
    // latency and throughput, so keep the typed path inline unless a benchmark proves otherwise.
    private async Task SetResponseCore<T>(T response, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "inmemory");
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);
        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the response"))
            return;

        try
        {
            // One serialization per publish, shared by every waiter's materialization. Wire parity
            // is deliberate for SAME-type waiters too: the publisher's live instance would share
            // one mutable reference across the fan-out and leak [JsonIgnore] state no broker-backed
            // channel can deliver — each waiter gets its own declared-T materialization,
            // byte-equivalent to what Redis/NATS/DB waiters receive. The wire form is UTF-8 bytes
            // end to end: a string in between would pay a UTF-16 transcode both ways. Serialized
            // BEFORE anything is routed, as every broker channel serializes its envelope before
            // publishing: a payload with no wire form (a cycle, missing AOT metadata) throws at the
            // publisher with the registrations intact, rather than reaching the lost-subscriber
            // route as an unclassifiable instance and failing the flow — a divergence no durable
            // channel can produce.
            var wireBytes = response is null
                ? null
                : DeclaredWireSerializer<T>.Instance(response);

            var subscribers = SnapshotSubscribers(correlationId);
            activity?.SetTag("asyncresponse.subscribers", subscribers.Count);
            HashSet<SubscriptionBase>? reached = null;
            for (var attempt = 0; subscribers.Count == 0 || !await DispatchResponsesAsync(subscribers, response, wireBytes, cancellationToken).ConfigureAwait(false); attempt++)
            {
                if (subscribers.Count > 0)
                {
                    // One of them had been given up by then, with its registration kept for this very signal.
                    if (!TryGoRoundAgain(correlationId, ref subscribers, ref reached))
                        break;
                    continue;
                }

                var result = await _lostSubscriberDispatcher
                    .DispatchLostResponses(
                        _recoveryStateStore,
                        correlationId,
                        response,
                        ChannelName(correlationId),
                        cancellationToken,
                        hasLiveSubscriber: () => new ValueTask<bool>(SnapshotSubscribers(correlationId).Count > 0))
                    .ConfigureAwait(false);

                if (!result.RetryLive)
                {
                    AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, result.Action, result.RouteMixed);
                    AsyncResponseDiagnostics.RecordLostSubscriber("response", result.Action, result.CallbackInvoked, result.RouteMixed);
                    activity?.SetTag("asyncresponse.recovery.callback_invoked", result.CallbackInvoked);

                    return;
                }

                // A waiter registered between the snapshot and the recovery-state read — deliver
                // live instead of consuming its registration. An empty re-snapshot (the waiter
                // vanished again) loops back through the liveness-aware dispatch rather than
                // silently dropping a response a sibling registration may still be armed for; a
                // second contradiction leaves all state intact.
                subscribers = SnapshotSubscribers(correlationId);
                activity?.SetTag("asyncresponse.subscribers", subscribers.Count);
                if (subscribers.Count == 0 && attempt >= 1)
                {
                    // Second contradiction: consuming registrations on this evidence would strip a
                    // live waiter of its recovery arm — leave all state intact and surface the
                    // non-delivery to the caller, whose retry machinery re-attempts (Redis/NATS
                    // parity). Returning here instead would silently drop the payload while the
                    // caller reports success.
                    // Guarded: a provider that throws would replace the exception below — the one
                    // that tells the caller the payload was not delivered and to retry — with its
                    // own.
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state => state.Logger.LogWarning(
                        "Response for correlationId {CorrelationId} kept racing subscriber churn; recovery registrations are left intact.",
                        state.CorrelationId));
                    activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                    throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                        $"In-memory delivery for correlationId '{correlationId}' found no subscribers twice while a live subscriber kept " +
                        "appearing; the payload was not delivered and recovery registrations were left intact. Retry the publish once " +
                        "the waiter's subscription is stable."));
                }
            }

            // Guarded (Redis/NATS parity): the response is delivered by now, and a Debug provider
            // that throws would report it to the publisher as a failed SetResponse — a worker
            // handler publishing its reply would then be retried, re-running its side effects.
            SafeLog.Try((Logger: _logger, CorrelationId: correlationId, PayloadType: typeof(T), subscribers.Count), static state =>
            {
                if (state.Logger.IsEnabled(LogLevel.Debug))
                    state.Logger.LogDebug("Published response for correlationId {CorrelationId}. PayloadType: {PayloadType}. Subscribers: {SubscriberCount}.", state.CorrelationId, state.PayloadType, state.Count);
            });
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired while this awaited the
            // publish or a lost-subscriber probe. Rethrow without the Error activity status that a
            // real publish failure gets (Redis-channel parity, SetResponseCore's twin catch).
            throw;
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    // Intentionally duplicated with SetResponseCore: raw ingress has different dispatch and
    // recovery materialization costs, and keeping the branch inline avoids hot-path indirection.
    private async Task SetRawResponseJsonCore(RawJsonResponse response, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.ingress.raw_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "inmemory");

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);
        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the raw response", dropContractViolations: true))
            return;

        try
        {
            var subscribers = SnapshotSubscribers(correlationId);
            activity?.SetTag("asyncresponse.subscribers", subscribers.Count);
            HashSet<SubscriptionBase>? reached = null;
            for (var attempt = 0; subscribers.Count == 0 || !await DispatchRawJsonResponsesAsync(subscribers, response, cancellationToken).ConfigureAwait(false); attempt++)
            {
                if (subscribers.Count > 0)
                {
                    // One of them had been given up by then, with its registration kept for this very signal.
                    if (!TryGoRoundAgain(correlationId, ref subscribers, ref reached))
                        break;
                    continue;
                }

                var result = await _lostSubscriberDispatcher
                    .DispatchLostResponses(
                        _recoveryStateStore,
                        correlationId,
                        response.DeserializeUntyped(),
                        ChannelName(correlationId),
                        cancellationToken,
                        hasLiveSubscriber: () => new ValueTask<bool>(SnapshotSubscribers(correlationId).Count > 0))
                    .ConfigureAwait(false);

                if (!result.RetryLive)
                {
                    AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, result.Action, result.RouteMixed);
                    AsyncResponseDiagnostics.RecordLostSubscriber("response", result.Action, result.CallbackInvoked, result.RouteMixed);
                    activity?.SetTag("asyncresponse.recovery.callback_invoked", result.CallbackInvoked);

                    return;
                }

                // A waiter registered between the snapshot and the recovery-state read — deliver
                // live instead of consuming its registration. An empty re-snapshot (the waiter
                // vanished again) loops back through the liveness-aware dispatch rather than
                // silently dropping a response a sibling registration may still be armed for; a
                // second contradiction leaves all state intact.
                subscribers = SnapshotSubscribers(correlationId);
                activity?.SetTag("asyncresponse.subscribers", subscribers.Count);
                if (subscribers.Count == 0 && attempt >= 1)
                {
                    // Second contradiction: consuming registrations on this evidence would strip a
                    // live waiter of its recovery arm — leave all state intact and surface the
                    // non-delivery to the caller, whose retry machinery re-attempts (Redis/NATS
                    // parity). Returning here instead would silently drop the payload while the
                    // caller reports success.
                    // Guarded: a provider that throws would replace the exception below — the one
                    // that tells the caller the payload was not delivered and to retry — with its
                    // own.
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state => state.Logger.LogWarning(
                        "Response for correlationId {CorrelationId} kept racing subscriber churn; recovery registrations are left intact.",
                        state.CorrelationId));
                    activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                    throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                        $"In-memory delivery for correlationId '{correlationId}' found no subscribers twice while a live subscriber kept " +
                        "appearing; the payload was not delivered and recovery registrations were left intact. Retry the publish once " +
                        "the waiter's subscription is stable."));
                }
            }

            // Guarded: delivered by now (see SetResponseCore).
            SafeLog.Try((Logger: _logger, CorrelationId: correlationId, subscribers.Count), static state =>
            {
                if (state.Logger.IsEnabled(LogLevel.Debug))
                    state.Logger.LogDebug("Published raw response for correlationId {CorrelationId}. Subscribers: {SubscriberCount}.", state.CorrelationId, state.Count);
            });
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired while this awaited the
            // publish or a lost-subscriber probe. Rethrow without the Error activity status that a
            // real publish failure gets (Redis-channel parity, SetResponseCore's twin catch).
            throw;
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <inheritdoc />
    public async Task SetException(Exception exception, string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exception);

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_exception", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "inmemory");
        activity?.SetTag("asyncresponse.exception_type", exception.GetType().FullName ?? exception.GetType().Name);

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);
        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the exception", exception))
            return;

        UndeliveredResponse.ThrowIfReported(exception, correlationId, activity);

        try
        {
            var subscribers = SnapshotSubscribers(correlationId);
            activity?.SetTag("asyncresponse.subscribers", subscribers.Count);
            HashSet<SubscriptionBase>? reached = null;
            for (var attempt = 0; subscribers.Count == 0 || !await DispatchExceptionsAsync(subscribers, exception, cancellationToken).ConfigureAwait(false); attempt++)
            {
                if (subscribers.Count > 0)
                {
                    // One of them had been given up by then, with its registration kept for this very signal.
                    if (!TryGoRoundAgain(correlationId, ref subscribers, ref reached))
                        break;
                    continue;
                }

                var result = await _lostSubscriberDispatcher
                    .DispatchLostExceptions(
                        _recoveryStateStore,
                        correlationId,
                        exception,
                        ChannelName(correlationId),
                        cancellationToken,
                        hasLiveSubscriber: () => new ValueTask<bool>(SnapshotSubscribers(correlationId).Count > 0))
                    .ConfigureAwait(false);

                if (!result.RetryLive)
                {
                    activity?.SetTag("asyncresponse.recovery.callback_invoked", result.CallbackInvoked);
                    AsyncResponseDiagnostics.RecordLostSubscriber("exception", action: RecoveryAction.Fail, result.CallbackInvoked);

                    return;
                }

                // A waiter registered between the snapshot and the recovery-state read — deliver
                // live instead of consuming its registration. An empty re-snapshot (the waiter
                // vanished again) loops back through the liveness-aware dispatch rather than
                // silently dropping a response a sibling registration may still be armed for; a
                // second contradiction leaves all state intact.
                subscribers = SnapshotSubscribers(correlationId);
                activity?.SetTag("asyncresponse.subscribers", subscribers.Count);
                if (subscribers.Count == 0 && attempt >= 1)
                {
                    // Second contradiction: consuming registrations on this evidence would strip a
                    // live waiter of its recovery arm — leave all state intact and surface the
                    // non-delivery to the caller, whose retry machinery re-attempts (Redis/NATS
                    // parity). Returning here instead would silently drop the payload while the
                    // caller reports success.
                    // Guarded: a provider that throws would replace the exception below — the one
                    // that tells the caller the payload was not delivered and to retry — with its
                    // own.
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state => state.Logger.LogWarning(
                        "Response for correlationId {CorrelationId} kept racing subscriber churn; recovery registrations are left intact.",
                        state.CorrelationId));
                    activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                    throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                        $"In-memory delivery for correlationId '{correlationId}' found no subscribers twice while a live subscriber kept " +
                        "appearing; the payload was not delivered and recovery registrations were left intact. Retry the publish once " +
                        "the waiter's subscription is stable."));
                }
            }

            // Guarded: delivered by now (see SetResponseCore).
            SafeLog.Try((Logger: _logger, CorrelationId: correlationId, subscribers.Count), static state =>
            {
                if (state.Logger.IsEnabled(LogLevel.Debug))
                    state.Logger.LogDebug("Published exception for correlationId {CorrelationId}. Subscribers: {SubscriberCount}.", state.CorrelationId, state.Count);
            });
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired while this awaited the
            // publish or a lost-subscriber probe. Rethrow without the Error activity status that a
            // real publish failure gets (Redis-channel parity, SetResponseCore's twin catch).
            throw;
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <inheritdoc />
    public ValueTask<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(correlationId))
            return new ValueTask<long>(0L);

        long count = _subscriptions.TryGetValue(correlationId, out var subscribers) ? subscribers.Count : 0L;
        return new ValueTask<long>(count);
    }

    private void AddSubscription(string correlationId, SubscriptionBase subscription)
    {
        while (true)
        {
            var group = _subscriptions.GetOrAdd(correlationId, static _ => new SubscriptionGroup());
            if (group.TryAdd(subscription))
                return;

            _subscriptions.TryRemove(new KeyValuePair<string, SubscriptionGroup>(correlationId, group));
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SubscriptionSnapshot SnapshotSubscribers(string correlationId)
        => _subscriptions.TryGetValue(correlationId, out var subscribers)
            ? subscribers.Snapshot()
            : default;

    /// <summary>
    /// After a signal that a wait of <paramref name="subscribers"/> has left to its recovery registration: finds
    /// who is to get it next. That is whoever waits by now and has not got it yet (the next execution of a flow
    /// may have attached to the id), or nobody, and then recovery's turn has come. <c>false</c> when everybody
    /// who still waits has it.
    /// </summary>
    private bool TryGoRoundAgain(string correlationId, ref SubscriptionSnapshot subscribers, ref HashSet<SubscriptionBase>? reached)
    {
        reached ??= [];
        subscribers.AddTo(reached);
        var waiting = SnapshotSubscribers(correlationId);
        var others = waiting.Except(reached);
        if (others.Count == 0 && waiting.Count > 0)
            return false;

        subscribers = others;
        return true;
    }

    /// <summary>A signal has reached its wait, or came after the wait had taken its last one.</summary>
    private static readonly Task<bool> Taken = Task.FromResult(true);

    /// <summary>A signal came to a wait that had been given up, with its registration kept for it.</summary>
    private static readonly Task<bool> LeftToRecovery = Task.FromResult(false);

    // Each dispatch below completes with whether the signal has been taken: false when it is left to a
    // recovery registration, which somebody has to look for then.
    //
    // The publish token reaches every waiter's dispatch gate: a publisher queued behind a slow (or
    // wedged) Until predicate — or awaiting the predicate its own delivery is running — stops
    // waiting when its token fires, as IAsyncResponsePublisher promises ("propagates cancellation
    // of the publish"). A predicate that publishes to its own correlation id parks the nested
    // publish on the gate it holds: without a bound, both publishers would hang.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Task<bool> DispatchResponsesAsync(SubscriptionSnapshot subscribers, object? response, byte[]? wireBytes, CancellationToken cancellationToken)
    {
        if (subscribers.Single is { } single)
            return single.DispatchResponseAsync(response, wireBytes, cancellationToken);

        return DispatchManyAsync(
            subscribers.Many,
            static (subscriber, state) => subscriber.DispatchResponseAsync(state.Response, state.WireBytes, state.CancellationToken),
            (Response: response, WireBytes: wireBytes, CancellationToken: cancellationToken));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Task<bool> DispatchRawJsonResponsesAsync(SubscriptionSnapshot subscribers, RawJsonResponse response, CancellationToken cancellationToken)
    {
        if (subscribers.Single is { } single)
            return single.DispatchRawJsonResponseAsync(response, cancellationToken);

        return DispatchManyAsync(
            subscribers.Many,
            static (subscriber, state) => subscriber.DispatchRawJsonResponseAsync(state.Response, state.CancellationToken),
            (Response: response, CancellationToken: cancellationToken));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Task<bool> DispatchExceptionsAsync(SubscriptionSnapshot subscribers, Exception exception, CancellationToken cancellationToken)
    {
        if (subscribers.Single is { } single)
            return single.DispatchExceptionAsync(exception, cancellationToken);

        return DispatchManyAsync(
            subscribers.Many,
            static (subscriber, state) => subscriber.DispatchExceptionAsync(state.Exception, state.CancellationToken),
            (Exception: exception, CancellationToken: cancellationToken));
    }

    private static Task<bool> DispatchManyAsync<TState>(
        SubscriptionBase[]? subscribers,
        Func<SubscriptionBase, TState, Task<bool>> dispatch,
        TState state)
    {
        if (subscribers is null || subscribers.Length == 0)
            return Taken;

        var taken = true;
        Task<bool>? firstPending = null;
        List<Task<bool>>? pending = null;
        for (var i = 0; i < subscribers.Length; i++)
        {
            var task = dispatch(subscribers[i], state);
            if (task.IsCompletedSuccessfully)
            {
                taken &= task.Result;
                continue;
            }

            if (firstPending is null)
            {
                firstPending = task;
                continue;
            }

            (pending ??= [firstPending]).Add(task);
        }

        if (firstPending is null)
            return taken ? Taken : LeftToRecovery;

        return taken && pending is null ? firstPending : AwaitAllAsync(pending ?? [firstPending], taken);

        static async Task<bool> AwaitAllAsync(List<Task<bool>> pending, bool taken)
            => (await Task.WhenAll(pending).ConfigureAwait(false)).All(static one => one) && taken;
    }

    /// <summary>
    /// Simulated process death: drop every live waiter WITHOUT touching the recovery store, which
    /// is what a crash actually does — the registration survives until its TTL and a late response
    /// routes through the lost-subscriber dispatcher.
    /// <para>
    /// Needed because this channel arms its waiter timeouts on the injected TimeProvider, and a
    /// test harness shares that clock across incarnations. Without it the dead incarnation's timers
    /// would stay armed on the shared clock: advancing time would fire them, time out waits a
    /// restart is documented to cancel, and — worse — run the cleanup that DELETES the registration
    /// from the shared recovery store. The late response a restart test asserts on would find
    /// nothing and be dropped.
    /// </para>
    /// <para>The DB channels model the same rule as DrainThenCleanupAsync(deleteRecoveryState: false).</para>
    /// </summary>
    internal async ValueTask AbandonAllAsync()
    {
        foreach (var correlationId in _subscriptions.Keys)
        {
            if (!_subscriptions.TryRemove(correlationId, out var group))
                continue;

            foreach (var subscription in group.DrainForAbandon())
                await subscription.AbandonAsync().ConfigureAwait(false);
        }
    }

    private void RemoveSubscription(string correlationId, Guid subscriptionId)
    {
        if (!_subscriptions.TryGetValue(correlationId, out var subscribers))
            return;

        if (subscribers.Remove(subscriptionId))
            _subscriptions.TryRemove(new KeyValuePair<string, SubscriptionGroup>(correlationId, subscribers));
    }

    private static string ChannelName(string correlationId) => $"inmemory:response:{correlationId}";

    /// <summary>
    /// The declared-type wire serializer for typed fan-out, cached per declared type so the
    /// dispatch chain passes a static delegate — allocation-free on the publish hot path. Mirrors
    /// <c>AsyncResponseEnvelope&lt;T&gt;</c>: the payload is serialized as the publisher's
    /// declared type, never the runtime type — except when that is the marker interface, which
    /// declares no data and leaves the choice to <see cref="PayloadWireType"/>.
    /// </summary>
    private static class DeclaredWireSerializer<TDeclared>
    {
        public static readonly Func<object?, byte[]> Instance = PayloadWireType.IsMarker<TDeclared>()
            ? static response => Encoding.UTF8.GetBytes(AsyncResponseJson.Serialize(response!, PayloadWireType.Of((IAsyncResponsePayload)response!)))
            : static response => AsyncResponseJson.SerializeToUtf8Bytes((TDeclared)response!);
    }

    private sealed class SubscriptionGroup
    {
        private readonly object _gate = new();
        private SubscriptionBase? _single;
        private List<SubscriptionBase>? _many;
        private bool _closed;

        public int Count
        {
            get
            {
                lock (_gate)
                    return _single is not null ? 1 : _many?.Count ?? 0;
            }
        }

        /// <summary>Adds a subscription to this correlation-id group.</summary>
        public bool TryAdd(SubscriptionBase subscription)
        {
            lock (_gate)
            {
                if (_closed)
                    return false;

                if (_single is null && _many is null)
                {
                    _single = subscription;
                    return true;
                }

                if (_many is null)
                {
                    _many = [_single!, subscription];
                    _single = null;
                    return true;
                }

                _many.Add(subscription);
                return true;
            }
        }

        /// <summary>Closes the group and returns everything still in it.</summary>
        public IReadOnlyList<SubscriptionBase> DrainForAbandon()
        {
            lock (_gate)
            {
                _closed = true;
                if (_single is not null)
                {
                    var only = new[] { _single };
                    _single = null;
                    return only;
                }

                if (_many is null)
                    return [];

                var all = _many.ToArray();
                _many = null;
                return all;
            }
        }

        /// <summary>Removes a subscription and returns whether the group became empty.</summary>
        public bool Remove(Guid subscriptionId)
        {
            lock (_gate)
            {
                if (_single?.Id == subscriptionId)
                {
                    _single = null;
                    _closed = true;
                    return true;
                }

                if (_many is null)
                    return false;

                for (var i = 0; i < _many.Count; i++)
                {
                    if (_many[i].Id != subscriptionId)
                        continue;

                    _many.RemoveAt(i);
                    // _many is only ever created with two entries and collapses to _single at one,
                    // so it can never reach zero here — the group-empty signal is produced solely
                    // by the _single removal path above.
                    if (_many.Count == 1)
                    {
                        _single = _many[0];
                        _many = null;
                    }

                    return false;
                }

                return false;
            }
        }

        /// <summary>Captures the current subscriptions for lock-free dispatch outside the group lock.</summary>
        public SubscriptionSnapshot Snapshot()
        {
            lock (_gate)
            {
                if (_single is not null)
                    return SubscriptionSnapshot.ForSingle(_single);

                if (_many is { Count: > 0 })
                    return SubscriptionSnapshot.ForMany(_many.ToArray());

                return default;
            }
        }
    }

    private readonly struct SubscriptionSnapshot
    {
        private SubscriptionSnapshot(SubscriptionBase? single, SubscriptionBase[]? many)
        {
            Single = single;
            Many = many;
        }

        public SubscriptionBase? Single { get; }
        public SubscriptionBase[]? Many { get; }
        public int Count
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => Single is not null ? 1 : Many?.Length ?? 0;
        }

        /// <summary>Adds the subscriptions of this snapshot to <paramref name="reached"/>.</summary>
        public void AddTo(HashSet<SubscriptionBase> reached)
        {
            if (Single is not null)
                reached.Add(Single);
            else if (Many is not null)
                reached.UnionWith(Many);
        }

        /// <summary>This snapshot without the subscriptions in <paramref name="reached"/>.</summary>
        public SubscriptionSnapshot Except(HashSet<SubscriptionBase> reached)
        {
            if (Many is not null)
                return ForMany(Array.FindAll(Many, subscription => !reached.Contains(subscription)));

            return Single is null || reached.Contains(Single) ? default : this;
        }

        /// <summary>Creates a snapshot containing one subscription.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static SubscriptionSnapshot ForSingle(SubscriptionBase single) => new(single, null);

        /// <summary>Creates a snapshot containing multiple subscriptions.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static SubscriptionSnapshot ForMany(SubscriptionBase[] many) => new(null, many);
    }

    private abstract class SubscriptionBase
    {
        // The dispatch gate: free, held, or held with others in line for it (_line is not empty).
        private const int GateFree = 0;
        private const int GateHeld = 1;
        private const int GateContended = 2;

        /// <summary>Stands in <see cref="_ended"/> for a wait that was over before anybody waited for that.</summary>
        private static readonly TaskCompletionSource EndedUnobserved = CompletedSource();

        private readonly InMemoryAsyncResponseChannel _owner;
        private readonly Activity? _activity;
        private readonly object _cleanupSync = new();
        private LinkedList<Place>? _line;
        private WorkersInLine? _workers;
        private TaskCompletionSource? _ended;
        private ITimer? _timeoutTimer;
        private Task? _cleanupTask;
        private int _gate;
        private int _terminal;
        private int _cleanupStarted;
        private bool _keepsRecovery;

        /// <summary>Creates the common state for an in-memory waiter subscription.</summary>
        protected SubscriptionBase(InMemoryAsyncResponseChannel owner, string correlationId, TimeSpan timeout, Activity? activity)
        {
            _owner = owner;
            CorrelationId = correlationId;
            Timeout = timeout;
            _activity = activity;
        }

        /// <summary>Per-waiter registration id used for subscription and recovery-state cleanup.</summary>
        public Guid Id { get; } = Guid.NewGuid();
        protected string CorrelationId { get; }
        protected Activity? WaitActivity => _activity;
        private TimeSpan Timeout { get; }
        public bool CleanupStarted
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => Volatile.Read(ref _cleanupStarted) != 0;
        }

        /// <summary>
        /// The answer to a signal that comes once the cleanup has started. After a response, a failure or the
        /// timeout it is a late one, and nobody's. A wait that was given up without any has left its
        /// registration for it.
        /// </summary>
        private Task<bool> TooLate => _keepsRecovery && !SettledByDelivery(Completion) ? LeftToRecovery : Taken;

        /// <summary>
        /// Arms the subscription timeout after registration has succeeded. The timer comes from the
        /// engine's <see cref="TimeProvider"/>, so a virtual clock (AsyncResponse.Testing) can fire
        /// production-sized timeouts instantly.
        /// </summary>
        public void ArmTimeout()
        {
            if (CleanupStarted)
                return;

            var timer = _owner._timeProvider.CreateTimer(static state =>
            {
                _ = ((SubscriptionBase)state!).TimeoutAsync();
            }, this, Timeout, System.Threading.Timeout.InfiniteTimeSpan);

            // Full fence, not Volatile.Write: this store and the CleanupStarted re-check below are
            // one half of a Dekker pair with StartCleanupAsync (store _cleanupStarted, then read
            // _timeoutTimer). Release-store/acquire-load does not order StoreLoad, so both sides
            // could read the other's pre-store value and neither would dispose the timer — leaving
            // it armed in the timer queue, rooting the subscription graph until it fires.
            Interlocked.Exchange(ref _timeoutTimer, timer);

            // A response or explicit disposal can clean up between the guard and timer arming;
            // cleanup then missed the timer, so the armer disposes it (firing is still harmless —
            // TimeoutAsync no-ops behind CleanupStarted and the terminal latch).
            if (CleanupStarted)
                timer.Dispose();
        }

        /// <summary>
        /// Dispatches a typed or materializable response to this subscription.
        /// <paramref name="wireBytes"/> is the publisher's single DECLARED-type wire
        /// serialization (UTF-8 JSON) — what a broker envelope would carry — from which each
        /// waiter materializes its own instance; <c>null</c> for a published null, which
        /// materializes through the conversion path (and faults the waiter).
        /// <paramref name="cancellationToken"/> is the publisher's: it bounds only the publisher's
        /// wait (see <see cref="DispatchSerialAsync"/>).
        /// </summary>
        public abstract Task<bool> DispatchResponseAsync(object? response, byte[]? wireBytes, CancellationToken cancellationToken);

        /// <summary>Dispatches a raw JSON response to this subscription.</summary>
        public abstract Task<bool> DispatchRawJsonResponseAsync(RawJsonResponse response, CancellationToken cancellationToken);

        /// <summary>Faults this subscription with a published exception.</summary>
        public Task<bool> DispatchExceptionAsync(Exception exception, CancellationToken cancellationToken)
            => DispatchSerialAsync(
                exception,
                static (subscription, state) => subscription.DispatchExceptionCoreAsync(state),
                cancellationToken);

        private Task DispatchExceptionCoreAsync(Exception exception)
        {
            // Wire parity: every durable channel transmits only the message (plus, optionally, the
            // capped stack trace in Data["RemoteStackTrace"]) and faults the waiter with a plain
            // Exception — the concrete type never crosses the wire. The publisher's live instance
            // would let a typed `catch` pass against this channel that can never match in
            // production, the same divergence DeclaredWireSerializer exists to prevent for
            // payloads. The wait activity gets the wire channels' tag too: error.type is
            // "remote_failure", never the publisher's concrete exception type.
            //
            // Both getters are virtual and read BEFORE the terminal latch, and neither may throw. A
            // Message override that throws after TryBeginTerminal would leave the waiter latched
            // terminal but never settled: its timeout would no-op behind the latch and the wait
            // would hang forever. The type name stands in for a message that cannot be read, as it
            // does in every span status.
            var remoteFailure = new Exception(AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name));
            var remoteStackTrace = RemoteStackTrace.ForWire(
                AsyncResponseDiagnostics.SafeStackTrace(exception),
                _owner._options.IncludeRemoteStackTrace,
                _owner._options.MaxRemoteStackTraceLength);
            if (!string.IsNullOrEmpty(remoteStackTrace))
                remoteFailure.Data["RemoteStackTrace"] = remoteStackTrace;
            if (OversizedResponse.IsMarked(exception))
                OversizedResponse.Mark(remoteFailure);

            if (!TryBeginTerminal())
                return Task.CompletedTask;

            // The status gets only a capped, escaped excerpt (wire-channel parity): the waiter's
            // exception carries the whole message, but a span status is a line-oriented sink.
            AsyncResponseDiagnostics.SetError(_activity, "remote_failure", DiagnosticText.EscapedExcerpt(remoteFailure.Message, RemoteFailureStatusLength));
            TrySetException(remoteFailure);
            return CleanupOnceAsTask();
        }

        /// <summary>
        /// Serializes every signal for one waiter, in the order in which they arrive. The uncontended
        /// path uses only the interlocked gate; the line behind it is created lazily if concurrent
        /// publishers actually contend.
        /// <para>
        /// The gate goes from its holder straight to the first in line and is never free in between.
        /// Freed first, it could be taken by a dispose or a timeout that arrived after a response
        /// already in line, and that response would be dropped although its publish reports success.
        /// </para>
        /// <para>
        /// The CALLER waits until its signal is through, until the wait is over, or until
        /// <paramref name="cancellationToken"/> fires; the gate knows none of these limits. A signal
        /// still in line is given up then, and one that is running keeps the gate until it is done.
        /// The end of the wait has to count because the signal runs the application's completion
        /// predicate: one that never returns would hold its publisher for good, and with it whatever
        /// that serves — the subscriber that reads every response, or the only worker of the
        /// in-memory transport.
        /// </para>
        /// </summary>
        /// <returns><c>false</c> when the wait has left the signal to its recovery registration.</returns>
        protected Task<bool> DispatchSerialAsync<TState>(
            TState state,
            Func<SubscriptionBase, TState, Task> dispatch,
            CancellationToken cancellationToken = default)
            => TryEnterGate()
                ? DispatchHoldingGate(state, dispatch, cancellationToken)
                : WaitAndDispatchAsync(this, state, dispatch, cancellationToken);

        // Runs the dispatch under the already-acquired gate and leaves the gate when the dispatch
        // finishes, whoever is still awaiting it.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Task<bool> DispatchHoldingGate<TState>(
            TState state,
            Func<SubscriptionBase, TState, Task> dispatch,
            CancellationToken cancellationToken)
        {
            if (CleanupStarted)
            {
                LeaveGate();
                return TooLate;
            }

            Task task;
            try
            {
                task = dispatch(this, state);
            }
            catch
            {
                LeaveGate();
                throw;
            }

            if (task.IsCompletedSuccessfully)
            {
                LeaveGate();
                return Taken;
            }

            return AwaitDispatchAsync(LeaveGateAfterAsync(this, task), Ended, cancellationToken);
        }

        private static async Task<bool> WaitAndDispatchAsync<TState>(
            SubscriptionBase subscription,
            TState state,
            Func<SubscriptionBase, TState, Task> dispatch,
            CancellationToken cancellationToken)
        {
            if (subscription.JoinLine() is { } place)
            {
                try
                {
                    var turn = Task.WhenAny(place.Value.Task, subscription.Ended);

                    // Another wait's predicate stands here for everyone who waits for it in turn. Once one of
                    // them is a worker, this place holds up a worker, too. Not before: the job of the predicate
                    // ahead would go to the overflow without need, and past its bound be refused.
                    if (InMemoryWorkerTransport.InJobScope.Predicate is { } publishing
                        && await Task.WhenAny(turn, publishing.WorkerWaits).WaitAsync(cancellationToken).ConfigureAwait(false) != turn)
                    {
                        subscription.CountAsWorkers(place);
                    }

                    await turn.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Reported as not dispatched, so a turn that came in the same instant is passed on.
                    if (!subscription.LeaveLine(place))
                        subscription.LeaveGate();
                    throw;
                }

                // Still in line: the wait is over, and nobody is left to dispatch to.
                if (subscription.LeaveLine(place))
                    return await subscription.TooLate.ConfigureAwait(false);
            }

            return await subscription.DispatchHoldingGate(state, dispatch, cancellationToken).ConfigureAwait(false);
        }

        private static async Task<bool> AwaitDispatchAsync(Task dispatched, Task ended, CancellationToken cancellationToken)
        {
            var first = await Task.WhenAny(dispatched, ended).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (ReferenceEquals(first, dispatched))
                await dispatched.ConfigureAwait(false);
            return true;
        }

        private static async Task LeaveGateAfterAsync(SubscriptionBase subscription, Task task)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            finally
            {
                subscription.LeaveGate();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryEnterGate()
            => Interlocked.CompareExchange(ref _gate, GateHeld, GateFree) == GateFree;

        /// <summary>A place in line for the gate, completed when its turn has come.</summary>
        private sealed class Place(bool isWorkers) : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        {
            /// <summary>
            /// Whether a worker is held up until this turn: the signal comes from a running job, or from a
            /// predicate that a worker waits for.
            /// </summary>
            public bool IsWorkers { get; set; } = isWorkers;
        }

        /// <summary>
        /// Whether workers stand in line, for the predicate that holds them up to ask. An object of its own,
        /// because the predicate's flow keeps it: a delayed job that it enqueues, or a wait that it arms, would
        /// otherwise keep this wait and its payload in memory.
        /// </summary>
        private sealed class WorkersInLine : InMemoryWorkerTransport.IPredicateFlow
        {
            private readonly object _sync = new();
            private int _count;
            private TaskCompletionSource? _came;

            /// <inheritdoc />
            public Task WorkerWaits
            {
                get
                {
                    lock (_sync)
                    {
                        return _count > 0
                            ? Task.CompletedTask
                            : (_came ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                    }
                }
            }

            public void Add()
            {
                lock (_sync)
                {
                    _count++;
                    _came?.TrySetResult();
                    _came = null;
                }
            }

            public void Remove()
            {
                lock (_sync)
                    _count--;
            }
        }

        /// <summary>
        /// A predicate that publishes to another wait runs the predicate of that one as well, and whoever
        /// waits for the one waits for both.
        /// </summary>
        private sealed class NestedPredicate(InMemoryWorkerTransport.IPredicateFlow inner, InMemoryWorkerTransport.IPredicateFlow outer)
            : InMemoryWorkerTransport.IPredicateFlow
        {
            /// <inheritdoc />
            public Task WorkerWaits => Task.WhenAny(inner.WorkerWaits, outer.WorkerWaits);
        }

        private WorkersInLine Workers => LazyInitializer.EnsureInitialized(ref _workers, static () => new WorkersInLine());

        /// <summary>
        /// Marks the flow a completion predicate is about to run on, inside the wait's own context, with what
        /// the publisher's flow is. A job the predicate enqueues must not wait for room in the queue when that
        /// flow is the worker that would have to make it, nor when a worker waits for the predicate. The latter
        /// may turn out only while the predicate runs, so the transport is told whom to ask.
        /// </summary>
        /// <param name="insideJob">Whether the publisher's flow is a worker's.</param>
        /// <param name="publishing">The predicate of another wait that is publishing, if it is one.</param>
        protected void MarkPredicate(bool insideJob, InMemoryWorkerTransport.IPredicateFlow? publishing)
        {
            if (insideJob)
                InMemoryWorkerTransport.InJobScope.StayActive();
            else
                InMemoryWorkerTransport.InJobScope.EnterPredicate(publishing is null ? Workers : new NestedPredicate(Workers, publishing));
        }

        /// <summary>Takes the last place in line for the gate; <c>null</c> when it was free after all and is the caller's now.</summary>
        private LinkedListNode<Place>? JoinLine()
        {
            var line = LazyInitializer.EnsureInitialized(ref _line, static () => new LinkedList<Place>());
            lock (line)
            {
                while (!TryEnterGate())
                {
                    // Tells the holder to hand over, unless it left between the two looks.
                    if (Interlocked.CompareExchange(ref _gate, GateContended, GateHeld) != GateFree)
                    {
                        var place = line.AddLast(new Place(InMemoryWorkerTransport.InJobScope.IsActive));
                        if (place.Value.IsWorkers)
                            Workers.Add();
                        return place;
                    }
                }

                return null;
            }
        }

        /// <summary>Gives up a place in line; <c>false</c> when its turn had come already, and the gate is the caller's.</summary>
        private bool LeaveLine(LinkedListNode<Place> place)
        {
            var line = _line!;
            lock (line)
            {
                if (place.List is null)
                    return false;

                TakeOut(place);
                if (line.Count == 0)
                    Volatile.Write(ref _gate, GateHeld);
                return true;
            }
        }

        /// <summary>Counts a place as a worker's from now on, unless its turn has come.</summary>
        private void CountAsWorkers(LinkedListNode<Place> place)
        {
            lock (_line!)
            {
                if (place.List is null)
                    return;

                place.Value.IsWorkers = true;
                Workers.Add();
            }
        }

        private void TakeOut(LinkedListNode<Place> place)
        {
            place.List!.Remove(place);
            if (place.Value.IsWorkers)
                Workers.Remove();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void LeaveGate()
        {
            if (Interlocked.CompareExchange(ref _gate, GateFree, GateHeld) != GateHeld)
                HandGateOver();
        }

        private void HandGateOver()
        {
            // Under the lock the gate is this caller's to set: only its holder can free it, and the
            // two states of a held gate change under the same lock.
            var line = _line!;
            LinkedListNode<Place>? next;
            lock (line)
            {
                next = line.First;
                if (next is not null)
                    TakeOut(next);
                Volatile.Write(ref _gate, next is null ? GateFree : line.Count == 0 ? GateHeld : GateContended);
            }

            next?.Value.SetResult();
        }

        /// <summary>
        /// Completes once the wait is over, whatever ended it, and its cleanup is through: a publisher
        /// that returns then finds the registration and the subscription gone, as after its own delivery.
        /// </summary>
        private Task Ended
        {
            get
            {
                if (Volatile.Read(ref _ended) is { } known)
                    return known.Task;

                var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                return (Interlocked.CompareExchange(ref _ended, created, null) ?? created).Task;
            }
        }

        private void MarkEnded()
            => Interlocked.CompareExchange(ref _ended, EndedUnobserved, null)?.TrySetResult();

        private static TaskCompletionSource CompletedSource()
        {
            var source = new TaskCompletionSource();
            source.SetResult();
            return source;
        }

        /// <summary>Runs subscription, recovery-state, timeout, and activity cleanup once.</summary>
        public ValueTask CleanupOnceAsync() => CleanupOnceCoreAsync(keepRecovery: false);

        // One latch for both forms: whichever runs first decides, so a dispose after a keeping one
        // finds the cleanup done and deletes nothing.
        private ValueTask CleanupOnceCoreAsync(bool keepRecovery)
        {
            Task cleanupTask;
            lock (_cleanupSync)
            {
                if (_cleanupTask is null)
                    _keepsRecovery = keepRecovery; // before the cleanup starts: see TooLate
                cleanupTask = _cleanupTask ??= StartCleanupAsync(keepRecovery);
            }

            return cleanupTask.IsCompletedSuccessfully
                ? ValueTask.CompletedTask
                : new ValueTask(cleanupTask);
        }

        /// <summary>
        /// Dispose-path cleanup: DRAINS any in-flight dispatch before settling. A delivery may be
        /// mid <c>Until</c>-predicate holding a claimed terminal message; queued through the per-waiter
        /// dispatch gate, the cleanup runs only after that delivery settled the task (or released the
        /// gate), so its cancel is a genuine settlement — never a cancellation stealing an
        /// already-consumed response. And it holds the gate itself, so that no signal starts between the
        /// drain and the cancel: a later one finds the wait over. Must NOT be called from dispatch
        /// code (which holds the gate): dispatch-triggered cleanup uses
        /// <see cref="CleanupOnceAsync"/> directly, with its task already settled.
        /// <para>
        /// The drain is bounded by <c>DisposalDrainTimeout</c>. A lapsed budget must not fall back
        /// to the cleanup's cancel — the wedged delivery holds a message the channel already
        /// claimed, and "canceled" would tell a re-attaching caller nothing was delivered — so it
        /// faults the task with the explicit indeterminate contract instead, routing durable flows
        /// to a fresh idempotent restart. The cleanup left in line finds itself done whenever the
        /// wedged dispatch finally releases the gate.
        /// </para>
        /// <para>
        /// <paramref name="keepRecovery"/> leaves the recovery registration armed unless a delivery
        /// settled the wait (<see cref="IRecoveryRetainingWaiter"/>).
        /// </para>
        /// </summary>
        public async ValueTask DisposeCleanupAsync(bool keepRecovery)
        {
            if (Volatile.Read(ref _cleanupStarted) == 0)
            {
                // The registration that stays is what later responses are meant for, so this wait
                // stops being their subscriber BEFORE the drain: one published while a slow
                // predicate finishes would otherwise queue behind it and be dropped by the cleanup.
                // An ordinary dispose keeps the opposite order (see StartCleanupAsync).
                if (keepRecovery)
                    _owner.RemoveSubscription(CorrelationId, Id);

                var drainTimeout = _owner._options.DisposalDrainTimeout;
                try
                {
                    await DispatchSerialAsync(keepRecovery, static (subscription, keep) => subscription.CleanupOnceAsTask(keep))
                        .WaitAsync(drainTimeout, _owner._timeProvider).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    // Settle first, report second, exactly as TimeoutAsync does: the log call is
                    // the part that can throw, and would then leave ResponseTask pending behind the
                    // wedged delivery with the cleanup skipped. A TrySetResult from the
                    // late-finishing dispatch loses against this and is dropped; its cleanup call
                    // is a no-op behind the latch. Tagged and logged only when the fault WON — a
                    // delivery that settled the task first (and holds the gate through its own
                    // cleanup) was not indeterminate.
                    if (TrySetException(new AsyncResponseIndeterminateDeliveryException(CorrelationId, drainTimeout)))
                    {
                        AsyncResponseDiagnostics.SetError(_activity, "indeterminate_delivery", "Disposal drain timed out with a delivery in flight.");

                        // Guarded: a provider that throws would escape the caller's `await using`
                        // disposal and replace the indeterminate fault the wait has just settled with.
                        SafeLog.Try((Logger: _owner._logger, CorrelationId, DrainTimeout: drainTimeout), static state => state.Logger.LogWarning(
                            "Disposal drain for correlationId {CorrelationId} did not finish within {DrainTimeout}; faulting the waiter as indeterminate.",
                            state.CorrelationId,
                            state.DrainTimeout));
                        await CleanupOnceCoreAsync(keepRecovery).ConfigureAwait(false);
                        return;
                    }
                }
            }

            await CleanupOnceCoreAsync(keepRecovery).ConfigureAwait(false);
        }

        private async Task StartCleanupAsync(bool keepRecovery)
        {
            // Full fence, not Volatile.Write: the other half of the Dekker pair with ArmTimeout
            // (store _timeoutTimer, then read _cleanupStarted) — see the comment there.
            Interlocked.Exchange(ref _cleanupStarted, 1);

            // A waiter disposed before any terminal signal must not leave ResponseTask pending
            // forever for callers that hold it directly. Cancellation is a no-op after a normal
            // completion, timeout, or fault.
            TrySetCanceled();

            try
            {
                // Delete the recovery state BEFORE removing the subscription. In the reverse order
                // a publish landing in the window sees "no subscriber, state present" and fires a
                // spurious recovery callback for a wait that already reached a terminal state. In
                // this order the window shows a subscriber that drops the message (CleanupStarted)
                // — a late or duplicate terminal message is droppable; a resurrected recovery
                // callback is not.
                //
                // A keeping dispose skips the delete unless a delivery settled the wait. Judged
                // after the cancel above, which makes the answer final: once it has won, nothing
                // can deliver to this wait any more.
                if (!keepRecovery || SettledByDelivery(Completion))
                    await _owner._recoveryStateStore.TryDeleteAsync(CorrelationId, Id).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Best-effort, exactly as every other channel treats this delete (and as this
                // channel treats its own post-save compensation delete): the state expires on its
                // own and the watchdog backs it. An exception let out here would fault the one-shot
                // cleanup task AFTER the waiter has been completed, and surface to the publisher —
                // whose retry would find no subscriber but an intact registration, and fire the
                // recovery callback for a response the waiter already holds. On the timeout path
                // nobody would observe it at all. Logged through SafeLog: a logger provider that
                // throws must not fault this one-shot cleanup task either, for the same reason.
                SafeLog.Try((Logger: _owner._logger, Error: ex, CorrelationId: CorrelationId), static state => state.Logger.LogError(
                    state.Error,
                    "Failed to delete recovery state for correlationId {CorrelationId}; it will expire on its own.",
                    state.CorrelationId));
            }
            finally
            {
                try
                {
                    _owner.RemoveSubscription(CorrelationId, Id);
                    if (Volatile.Read(ref _timeoutTimer) is { } timer)
                        await timer.DisposeAsync().ConfigureAwait(false);
                    AsyncResponseDiagnostics.StopActivity(_activity);
                }
                finally
                {
                    MarkEnded();
                }
            }
        }

        /// <summary>Marks this subscription as terminal if no terminal signal has won yet.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected bool TryBeginTerminal()
            => Interlocked.Exchange(ref _terminal, 1) == 0;

        /// <summary>
        /// Disarms this waiter as if its process had died: the timeout timer is disposed so it can
        /// never fire on a shared clock, the task is cancelled for callers holding it, and the
        /// recovery registration is deliberately left in place.
        /// </summary>
        public async ValueTask AbandonAsync()
        {
            // Latch the cleanup as already done. The flag alone only skips the drain: the zombie's
            // own later disposal (a flow's waiter.DisposeAsync after the cancelled wait, or a
            // caller's `await using`) would still run StartCleanupAsync and delete the very
            // recovery registration this method exists to leave behind.
            lock (_cleanupSync)
            {
                if (_cleanupTask is null)
                    _keepsRecovery = true;
                _cleanupTask ??= Task.CompletedTask;

                // Together with the latch: a dispose that finds it set returns at once, and its
                // caller reads ResponseTask next. Cancelled only after the timer below, the task
                // could still be pending then, although a dispose always leaves it terminal.
                TrySetCanceled();
            }

            Interlocked.Exchange(ref _cleanupStarted, 1);
            _ = TryBeginTerminal();

            if (Volatile.Read(ref _timeoutTimer) is { } timer)
                await timer.DisposeAsync().ConfigureAwait(false);

            AsyncResponseDiagnostics.StopActivity(_activity);
            MarkEnded();
        }

        /// <summary>The concrete waiter task, for judging how the wait ended.</summary>
        protected abstract Task Completion { get; }

        /// <summary>Stores the timeout exception on the concrete waiter task.</summary>
        protected abstract void SetTimeoutException(Exception exception);

        /// <summary>Attempts to fault the concrete waiter task; <c>true</c> when this fault settled it.</summary>
        public abstract bool TrySetException(Exception exception);

        /// <summary>Attempts to cancel the concrete waiter task (dispose before any terminal signal).</summary>
        public abstract void TrySetCanceled();

        /// <summary>Returns cleanup as a task for dispatch paths that already operate on <see cref="Task"/>.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected Task CleanupOnceAsTask(bool keepRecovery = false)
        {
            var cleanup = CleanupOnceCoreAsync(keepRecovery);
            return cleanup.IsCompletedSuccessfully ? Task.CompletedTask : cleanup.AsTask();
        }

        /// <summary>
        /// The timer callback's whole body. Nothing awaits it, so nothing may escape it: a fault
        /// here is an unobserved task at best and, thrown synchronously out of the timer callback
        /// (a logger that throws while the gate is free), an unhandled exception on a timer
        /// thread — a process exit, with the waiter never settled. The durable channels wrap the
        /// same body for the same reason.
        /// <para>
        /// The timeout queues behind the per-waiter dispatch gate so it cannot beat a delivery that
        /// already claimed a message — and, like the dispose path's identical wait
        /// (<see cref="DisposeCleanupAsync"/>), that wait is bounded by
        /// <c>DisposalDrainTimeout</c>. Unbounded, a wedged <c>Until</c> predicate would hold the
        /// gate forever and the timeout — the one mechanism that exists to end a wait nothing else
        /// ends — would never run: the waiter would hang where every durable channel faults it. A
        /// lapsed budget faults the task as indeterminate rather than timed out, because the wedged
        /// delivery holds a response that WAS received.
        /// </para>
        /// </summary>
        private async Task TimeoutAsync()
        {
            try
            {
                var drainTimeout = _owner._options.DisposalDrainTimeout;
                try
                {
                    await DispatchSerialAsync(0, static (subscription, _) => subscription.TimeoutCoreAsync())
                        .WaitAsync(drainTimeout, _owner._timeProvider).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    // Settle first, report second: the log call is the part that can throw. The
                    // abandoned timeout marker no-ops behind CleanupStarted whenever the wedged
                    // dispatch finally releases the gate, and a late TrySetResult from it loses
                    // against this fault. Tagged and logged only when the fault WON: a delivery
                    // that already completed the task holds the gate through its own cleanup, and
                    // a slow cleanup delete is not an indeterminate delivery.
                    var faulted = TrySetException(new AsyncResponseIndeterminateDeliveryException(CorrelationId, drainTimeout));
                    if (faulted)
                        AsyncResponseDiagnostics.SetError(_activity, "indeterminate_delivery", "Waiter timeout lapsed with a delivery in flight.");
                    try
                    {
                        if (faulted)
                        {
                            _owner._logger.LogWarning(
                                "The waiter timeout for correlationId {CorrelationId} could not run within {DrainTimeout} because a delivery is still in flight; faulting the waiter as indeterminate.",
                                CorrelationId, drainTimeout);
                        }
                    }
                    finally
                    {
                        await CleanupOnceAsync().ConfigureAwait(false);
                    }
                }
            }
            catch (Exception ex)
            {
                try
                {
                    _owner._logger.LogError(ex, "Error handling waiter timeout for correlationId {CorrelationId}.", CorrelationId);
                }
                catch
                {
                    // The logger is what is failing; there is nowhere left to report to.
                }
            }
        }

        private async Task TimeoutCoreAsync()
        {
            if (CleanupStarted)
                return;

            if (!TryBeginTerminal())
                return;

            // The task is completed BEFORE anything that can throw: a logger or a metrics listener
            // failing first would leave the waiter terminal (no later signal can complete it) and
            // unsettled — pending forever, with its timer already spent.
            var exception = new TimeoutException($"Timed out waiting for response for correlationId {CorrelationId}.");
            SetTimeoutException(exception);
            try
            {
                // Metric and span first, the log line last and guarded: a provider that throws
                // ahead of them would skip the asyncresponse.waiter.timeouts count and the span's
                // error.
                AsyncResponseDiagnostics.RecordWaiterTimeout("inmemory");
                AsyncResponseDiagnostics.SetError(_activity, "timeout", exception.Message);
                SafeLog.Try((Logger: _owner._logger, CorrelationId), static state => state.Logger.LogWarning(
                    "Timed out waiting for response for correlationId {CorrelationId}.",
                    state.CorrelationId));
            }
            finally
            {
                await CleanupOnceAsync().ConfigureAwait(false);
            }
        }
    }

    private sealed class Subscription<T> : SubscriptionBase where T : IAsyncResponsePayload
    {
        private readonly Func<T, ValueTask<bool>> _completionPredicate;
        private readonly ExecutionContext? _capturedContext;
        private readonly TaskCompletionSource<T> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Creates a typed in-memory waiter subscription.</summary>
        public Subscription(
            InMemoryAsyncResponseChannel owner,
            string correlationId,
            TimeSpan timeout,
            Func<T, ValueTask<bool>> completionPredicate,
            Activity? activity,
            ExecutionContext? capturedContext)
            : base(owner, correlationId, timeout, activity)
        {
            _completionPredicate = completionPredicate;
            _capturedContext = capturedContext;
        }

        public Task<T> ResponseTask => _tcs.Task;

        /// <inheritdoc />
        protected override Task Completion => _tcs.Task;

        /// <inheritdoc />
        public override Task<bool> DispatchResponseAsync(object? response, byte[]? wireBytes, CancellationToken cancellationToken)
            => DispatchSerialAsync(
                (Response: response, WireBytes: wireBytes),
                static (subscription, state) => ((Subscription<T>)subscription).DispatchResponseUnserializedAsync(state.Response, state.WireBytes),
                cancellationToken);

        private Task DispatchResponseUnserializedAsync(object? response, byte[]? wireBytes)
        {
            // Restore the waiter's subscribe-time ambient context (trace, principal, …) so the
            // completion predicate and any logging run under it, even when the response is delivered
            // on a foreign thread such as a broker ingress callback.
            if (_capturedContext is null)
                return DispatchResponseCoreAsync(response, wireBytes);

            Task? dispatch = null;
            var insideJob = InMemoryWorkerTransport.InJobScope.IsActive;
            var publishing = InMemoryWorkerTransport.InJobScope.Predicate;
            ExecutionContext.Run(
                _capturedContext,
                _ =>
                {
                    EnterWaitContext(insideJob, publishing);
                    dispatch = DispatchResponseCoreAsync(response, wireBytes);
                },
                null);
            return dispatch!;
        }

        /// <inheritdoc />
        public override Task<bool> DispatchRawJsonResponseAsync(RawJsonResponse response, CancellationToken cancellationToken)
            => DispatchSerialAsync(
                response,
                static (subscription, state) => ((Subscription<T>)subscription).DispatchRawJsonResponseUnserializedAsync(state),
                cancellationToken);

        private Task DispatchRawJsonResponseUnserializedAsync(RawJsonResponse response)
        {
            if (_capturedContext is null)
                return DispatchRawJsonResponseCoreAsync(response);

            Task? dispatch = null;
            var insideJob = InMemoryWorkerTransport.InJobScope.IsActive;
            var publishing = InMemoryWorkerTransport.InJobScope.Predicate;
            ExecutionContext.Run(
                _capturedContext,
                _ =>
                {
                    EnterWaitContext(insideJob, publishing);
                    dispatch = DispatchRawJsonResponseCoreAsync(response);
                },
                null);
            return dispatch!;
        }

        // The Until predicate runs under the wait's own correlation id, as on every other channel:
        // the captured context holds the caller's ambient id, so a job the predicate enqueues would
        // otherwise be stamped with that one, or with none. Set inside the Run above and never
        // reset, because Run puts the publisher's context back when it returns.
        private void EnterWaitContext(bool insideJob, InMemoryWorkerTransport.IPredicateFlow? publishing)
        {
            AsyncResponseContext.SetCorrelationId(CorrelationId);
            MarkPredicate(insideJob, publishing);
        }

        private Task DispatchResponseCoreAsync(object? response, byte[]? wireBytes)
        {
            T payload;
            try
            {
                payload = MaterializeAs(response, wireBytes);
            }
            catch (Exception ex)
            {
                return FaultAsync(ex);
            }

            return DispatchPayloadAsync(payload);
        }

        private Task DispatchRawJsonResponseCoreAsync(RawJsonResponse response)
        {
            try
            {
                // A literal-null body passes ThrowIfClearlyNotJson and deserializes without error
                // (for reference-type payloads); it must fault the waiter, never complete it with
                // a null payload — the same guard the ingress applies to worker messages.
                var payload = response.Deserialize<T>()
                    ?? throw new InvalidDataException("Response message deserialized to null.");
                return DispatchPayloadAsync(payload);
            }
            catch (Exception ex)
            {
                return FaultAsync(ex);
            }
        }

        // The ONE copy of the completion semantics — predicate, terminal transition, result, cleanup
        // — that both the typed and the raw-ingress deliveries run once each has materialized its
        // payload. The typed path deserializes on every delivery like the raw path does, so an
        // inline copy of its own would buy nothing and have to be kept in lockstep by hand.
        private Task DispatchPayloadAsync(T payload)
        {
            try
            {
                var completion = _completionPredicate(payload);
                if (!completion.IsCompletedSuccessfully)
                    return AwaitCompletionPredicateAsync(completion, payload);

                var finished = completion.Result;
                if (!finished || !TryBeginTerminal())
                    return Task.CompletedTask;

                _tcs.TrySetResult(payload);
                return CleanupOnceAsTask();
            }
            catch (Exception ex)
            {
                return FaultAsync(ex);
            }
        }

        // Wire parity for EVERY delivery, same-type included: the payload is re-materialized from
        // the publisher's DECLARED-type wire JSON — the same representation a broker envelope
        // carries, polymorphic discriminators included, [JsonIgnore] state excluded. The
        // publisher's live instance would alias one mutable object across all same-type waiters and
        // expose in-process-only state no broker-backed channel can deliver. The publish serializes
        // once (UTF-8 bytes); each waiter deserializes its own instance case-insensitively — the
        // same property matching the string conversion path and every broker ingress apply. A
        // published null keeps the conversion path, which faults the waiter below.
        //
        // Through JsonSafety, like every other reader of a body the waiter did not write: a
        // publisher's payload that does not fit the waiter's type (a string-valued dictionary
        // published to an int-valued waiter) fails INSIDE the payload, and the reader's own
        // JsonException names the offending key ("Path: $.Values['<customer id>']"). Let through,
        // that message would reach the waiter's task and, through SetError, the wait activity's
        // status, against the body-free rule the broker channels enforce.
        private static T MaterializeAs(object? response, byte[]? wireBytes)
        {
            var payload = wireBytes is null
                ? response.As<T>()
                : JsonSafety.SafeDeserialize(wireBytes, AsyncResponseJson.GetTypeInfo<T>(AsyncResponseJson.CaseInsensitive));

            // A null (a published null object, a JSON-null JsonElement, a "null" string body)
            // must fault the waiter, never complete it — the broker channels reject the same
            // shape at the envelope, and the raw ingress path applies the equivalent guard.
            return payload ?? throw new InvalidDataException("Response payload materialized to null.");
        }

        private Task FaultAsync(Exception exception)
        {
            if (!TryBeginTerminal())
                return Task.CompletedTask;

            AsyncResponseDiagnostics.SetError(WaitActivity, exception);
            _tcs.TrySetException(exception);
            return CleanupOnceAsTask();
        }

        private async Task AwaitCompletionPredicateAsync(ValueTask<bool> completion, T payload)
        {
            try
            {
                var finished = await completion.ConfigureAwait(false);
                if (!finished || !TryBeginTerminal())
                    return;

                _tcs.TrySetResult(payload);
                await CleanupOnceAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                await FaultAsync(ex).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        protected override void SetTimeoutException(Exception exception)
            => _tcs.TrySetException(exception);

        /// <inheritdoc />
        public override bool TrySetException(Exception exception)
            => _tcs.TrySetException(exception);

        /// <inheritdoc />
        public override void TrySetCanceled()
            => _tcs.TrySetCanceled();
    }
}

internal sealed class InMemoryAsyncResponseWaiter<T>(
    Task<T> _responseTask,
    Func<bool, ValueTask> _disposeAsync) : IAsyncResponseWaiter<T>, IRecoveryRetainingWaiter where T : IAsyncResponsePayload
{
    public Task<T> ResponseTask => _responseTask;

    /// <inheritdoc />
    public ValueTask DisposeAsync()
        => _disposeAsync(false);

    /// <inheritdoc />
    public ValueTask DisposeKeepingRecoveryAsync()
        => _disposeAsync(true);
}
