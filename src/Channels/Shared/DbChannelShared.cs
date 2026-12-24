using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Threading.Channels;

namespace AsyncResponse.Channels;

// Shared source for the database-backed response channels (PostgreSQL, SQL Server, MongoDB),
// mirroring the DurableFlows shared-store pattern: each channel csproj pulls this file in via
// <Compile Include="..\Shared\DbChannelShared.cs" />, so the base class compiles INTO each
// provider assembly against that provider's concrete seam types. The seam is bound per project
// with three global using aliases (declared at the top of the provider's channel file):
//
//   DbChannelStore   -> the provider's store/SQL adapter (e.g. PostgreSqlChannelSql)
//   DbChannelMessage -> the provider's channel-message record (e.g. PostgreSqlChannelMessage)
//   DbChannelOptions -> the provider's options class (e.g. PostgreSqlAsyncResponseChannelOptions)
//
// Because the aliases resolve to concrete sealed types at compile time, store calls on the per-message
// paths stay direct (no interface dispatch, no delegate indirection) — see the benchmark note in
// RedisAsyncResponseChannel.SetResponseCore for why that matters. The only virtual seams are the hooks
// below, which cover exactly what the three providers genuinely do differently: the channel-name
// format, the cadence of the sweep (poll, full sweep, history reconciliation), the optional wake
// listener, and the provider waiter type.

/// <summary>
/// Provider-agnostic machinery for the database-backed response channels: waiter registration and
/// recovery-state bookkeeping, publish with delivery confirmation, the signal-driven dispatch
/// sweep, the subscriber heartbeat, and subscription lifecycle/cleanup. Derived channels supply
/// the wake mechanism (LISTEN/NOTIFY, adaptive polling, change streams), the channel-name format,
/// and the provider waiter type via the protected hooks.
/// </summary>
internal abstract class DbAsyncResponseChannelBase :
    IAsyncResponsePublisher,
    IRawAsyncResponsePublisher,
    IRecoverableAsyncResponseSubscriber,
    IActiveSubscriberProbe,
    IAsyncDisposable
{
    private protected readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, IDbSubscription>> _subscriptions = new(StringComparer.Ordinal);

    // A signal carries the correlation id to scan (targeted), or null to scan every subscribed
    // correlation id (the periodic sweep that is the missed-wake safety net).
    //
    // Bounded but never lossy: a write that finds the channel full raises _fullSweepRequested instead
    // of evicting anything, and a full sweep covers every id a refused signal could have named.
    // DropOldest would discard the EARLIEST queued signals when a burst of wakes fills the channel
    // during one long pass. Their ids would then wait for the next throttled full sweep, past the
    // publisher's delivery-confirmation budget, and their responses would be claimed for
    // lost-subscriber recovery under live waiters.
    private readonly Channel<string?> _signals = Channel.CreateBounded<string?>(new BoundedChannelOptions(1024)
    {
        SingleReader = true,
        SingleWriter = false,
        FullMode = BoundedChannelFullMode.Wait
    });

    // 1 when a signal was refused by a full channel, or a targeted pass the breaker cut short; the
    // next dispatch pass then sweeps in full.
    private int _fullSweepRequested;

    // Maps a just-published message id to a completion the local dispatch loop trips the instant it
    // delivers the message to a live waiter. Same-process delivery (the overwhelmingly common case)
    // is confirmed without polling the database; cross-process delivery falls back to polling acked_at.
    private readonly ConcurrentDictionary<Guid, TaskCompletionSource<bool>> _pendingConfirmations = new();

    private protected readonly DbChannelStore _store;
    private readonly IRecoveryStateStore _recoveryStateStore;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly LostSubscriberCallbackDispatcher _lostSubscriberDispatcher;
    private protected readonly DbChannelOptions _options;
    private protected readonly ILogger _logger;
    private readonly SerialExecutorRegistry _executors;
    // What this process has seen of the store going away. On the REAL clock, like the loops below: it
    // judges subscriber rows, which expire on the server's.
    private protected readonly StoreOutageWatch _storeOutages;
    // Trips when the host begins to stop, long before this channel is disposed. It ends the waits that an outage
    // makes a publish add (LookUpRegistrationsAsync, WaitForAcknowledgementAsync). Never, without a host.
    private readonly CancellationToken _hostStopping;
    private readonly string _instanceId = $"{Environment.MachineName}-{Environment.ProcessId}-{Guid.NewGuid():N}";

    // Provider text used in diagnostics. The emitted strings must stay as they are, byte for byte:
    // tests and dashboards match on them.
    private readonly string _channelTypeName;
    private readonly string _providerName;
    private readonly string _activityTag;
    private readonly string _subscriberRecordNoun;
    private readonly string _localDispatchRetryHint;

    private readonly object _listenerGate = new();
    private protected CancellationTokenSource? _listenerCts;

    // The listener CTS's token, captured when the loops start (a disposed CTS refuses .Token, the
    // captured struct stays usable): what the same-process fast path's work items run on, so they
    // stop with the channel rather than with whichever publisher queued them. None until then.
    private CancellationToken _dispatchToken;
    private protected Task? _listenTask;
    private protected Task? _dispatchTask;
    private protected Task? _heartbeatTask;
    private bool _disposed;

    /// <summary>Creates the shared machinery for a database-backed async-response channel.</summary>
    protected DbAsyncResponseChannelBase(
        IServiceScopeFactory scopeFactory,
        DbChannelStore store,
        IRecoveryStateStore recoveryStateStore,
        DbChannelOptions options,
        AsyncResponseContextPropagation propagation,
        ILogger logger,
        string channelTypeName,
        string providerName,
        string activityTag,
        string subscriberRecordNoun,
        string localDispatchRetryHint,
        TimeProvider? timeProvider = null,
        IHostApplicationLifetime? hostLifetime = null)
    {
        _store = store;
        _recoveryStateStore = recoveryStateStore;
        _propagation = propagation;
        _options = options;
        _options.Validate();
        _logger = logger;
        _channelTypeName = channelTypeName;
        _providerName = providerName;
        _activityTag = activityTag;
        _subscriberRecordNoun = subscriberRecordNoun;
        _localDispatchRetryHint = localDispatchRetryHint;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _lostSubscriberDispatcher = new LostSubscriberCallbackDispatcher(scopeFactory, propagation, logger, _timeProvider);
        _executors = new SerialExecutorRegistry(logger, timeProvider: _timeProvider);
        _storeOutages = new StoreOutageWatch(options, TimeProvider.System);
        _hostStopping = hostLifetime?.ApplicationStopping ?? CancellationToken.None;
        _teardownDeadline = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _timeProvider);
    }

    /// <summary>
    /// The engine's clock. Waiter timeouts and the delivery-confirmation wait arm on it rather than on
    /// the wall clock, so AsyncResponse.Testing's virtual clock can fire production-sized timeouts
    /// instantly here, exactly as it does on the in-memory channel.
    /// </summary>
    private protected readonly TimeProvider _timeProvider;

    /// <summary>
    /// The per-correlation channel name used as the serial-executor key and the lost-subscriber
    /// channel label. Formats differ per provider (notification channel, schema.table, collection).
    /// </summary>
    protected abstract string ChannelName(string correlationId);

    /// <summary>
    /// The dispatch sweep cadence. Fixed (<c>ListenerPollInterval</c>) for the providers with a push
    /// wake; adaptive (active/idle) for SQL Server where the sweep IS the cross-process wake.
    /// </summary>
    protected abstract TimeSpan CurrentPollInterval();

    /// <summary>
    /// Starts the provider's wake listener loop (LISTEN/NOTIFY, change stream), or returns
    /// <c>null</c> when the provider has none and relies on the dispatch sweep alone.
    /// </summary>
    protected virtual Task? StartWakeListener(CancellationToken cancellationToken) => null;

    /// <summary>
    /// Wraps the response task in the provider's waiter type. <paramref name="disposeAsync"/> ends
    /// the wait; its argument says whether the recovery registration stays armed
    /// (<see cref="IRecoveryRetainingWaiter"/>).
    /// </summary>
    protected abstract IAsyncResponseWaiter<T> CreateWaiter<T>(Task<T> responseTask, Func<bool, ValueTask> disposeAsync)
        where T : IAsyncResponsePayload;

    /// <inheritdoc />
    public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(
        string correlationId,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(correlationId, null, null, completionPredicate, timeout);

    /// <inheritdoc />
    public Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback = null,
        ReflectionCallDto? failureCallback = null,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(correlationId, resumeCallback, failureCallback, completionPredicate, timeout);

    private async Task<IAsyncResponseWaiter<T>> CreateResponseWaiterCore<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback,
        ReflectionCallDto? failureCallback,
        Func<T, ValueTask<bool>>? completionPredicate,
        TimeSpan? timeout) where T : IAsyncResponsePayload
    {
        CorrelationIdGuard.ThrowIfUnusable(correlationId);

        if ((resumeCallback is not null || failureCallback is not null)
            && !AsyncResponsePayloadReflection.OverridesOnRecovery(typeof(T)))
        {
            throw new InvalidOperationException(
                $"Payload type '{typeof(T)}' registers lost-subscriber recovery callbacks on the {_providerName} channel " +
                $"but does not override {nameof(IAsyncResponsePayload)}.{nameof(IAsyncResponsePayload.OnRecovery)}(). " +
                "Override it to declare what each response does to the flow — RecoveryAction.Resume, " +
                "RecoveryAction.Fail, or RecoveryAction.KeepWaiting for non-terminal checkpoints; the durable " +
                "channel needs this to route a response that arrives after the waiter was lost.");
        }

        completionPredicate ??= _ => new ValueTask<bool>(true);
        timeout ??= _options.DefaultTimeout ?? _options.RecoveryStateExpiry;
        // BEFORE any side effect: an unsupported resolved timeout (non-positive, or past the ~49.7-day
        // BCL timer ceiling) would otherwise surface only when the timer is armed, after the
        // subscription and the recovery state exist, and leak both. A zero would time out a fully
        // registered waiter at once.
        AsyncResponseChannelOptions.EnsureWaiterTimeoutSupported(timeout.Value);

        // The registration below is saved ONCE and never refreshed, so it has to last as long as the
        // wait. With RecoveryStateExpiry alone, a longer wait (an explicit timeout, or DefaultTimeout
        // above it) would outlive its own registration: a response in the tail of the wait, after this
        // process died, would find no registration, so no recovery callback would run, and nothing
        // would say why. Every row carries its own expires_at, so a longer expiry costs nothing here
        // (Redis parity; NATS, whose bucket MaxAge caps every entry, can only warn).
        var registrationExpiry = timeout.Value > _options.RecoveryStateExpiry ? timeout.Value : _options.RecoveryStateExpiry;

        // Refuse BEFORE any store round trip: EnsureCreatedAsync may go to the store over the network,
        // and a disposed channel must fail with ObjectDisposedException, not with whatever that
        // connection attempt throws. EnsureListenerStarted below re-checks under the gate, so a dispose
        // racing this early check still cannot start listeners.
        ThrowIfDisposed();
        var storeCallAt = _storeOutages.Now;
        DateTimeOffset startedAtUtc;
        long startedSeq;
        try
        {
            await _store.EnsureCreatedAsync().ConfigureAwait(false);
            EnsureListenerStarted();

            // Watermark from the database server's clock, not the app clock: the dispatch loop filters
            // pending messages with created_at >= started, and mixing an app-side timestamp with the
            // server-stamped created_at would silently drop live deliveries under clock skew. The
            // same round trip draws this subscription's position in the store's monotonic ack
            // sequence — the exact ordering IsWithinWatermark uses to separate "acked before this
            // waiter existed" (history) from "acked to a group including this waiter" (fan-out),
            // which no pair of same-tick timestamps can distinguish.
            (startedAtUtc, startedSeq) = await _store.GetSubscriptionStartAsync(CancellationToken.None).ConfigureAwait(false);
            _storeOutages.Answered();
        }
        catch (Exception ex) when (NoteFailedWrite(ex, storeCallAt))
        {
            throw;
        }

        var storedCorrelationId = correlationId;
        var capturedContext = ExecutionContext.Capture();

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.wait", correlationId: correlationId);
        activity?.SetTag("asyncresponse.channel", _activityTag);
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));
        activity?.SetTag("asyncresponse.timeout_seconds", timeout.Value.TotalSeconds);

        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var registrationId = Guid.NewGuid();
        var subscription = new DbSubscription<T>(
            this,
            correlationId,
            registrationId,
            startedAtUtc,
            startedSeq,
            completionPredicate,
            tcs,
            activity);

        // Clock-injected: CancelAfter on a default CTS is bound to the system clock, so a virtual
        // clock could never fire a production-sized waiter timeout on this channel.
        var timeoutCts = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _timeProvider);
        CancellationTokenRegistration timeoutRegistration = default;
        subscription.TimeoutRegistration = () => timeoutRegistration.DisposeAsync();
        subscription.TimeoutCancellation = timeoutCts;

        timeoutRegistration = timeoutCts.Token.Register(
            OnWaiterTimeout,
            new WaiterTimeoutState<T>(this, subscription, activity, correlationId));

        // Wire the captured-context delegate before the subscription becomes discoverable, so a
        // response already stored for this correlation id is processed with the caller's context.
        Task ProcessUnderCapturedContextAsync(DbChannelMessage message)
        {
            async Task Process()
            {
                using var correlationScope = AsyncResponseContext.PushCorrelationId(storedCorrelationId);
                await subscription.ProcessAsync(message).ConfigureAwait(false);
            }

            if (capturedContext is null)
                return Process();

            Task? task = null;
            ExecutionContext.Run(capturedContext, _ => task = Process(), null);
            return task!;
        }

        subscription.ProcessUnderContextAsync = ProcessUnderCapturedContextAsync;

        try
        {
            var recoveryState = new RecoveryState
            {
                RegistrationId = registrationId,
                ResumeCallback = resumeCallback,
                FailureCallback = failureCallback,
                CorrelationId = correlationId,
                PayloadTypeFullName = typeof(T).FullName,
                // The SERVER-stamped subscription start, not the app clock. The watchdog judges
                // staleness as "utcNow - RegisteredAtUtc" from whichever host scans, so with an
                // app-clock stamp a skewed host's registrations would either never age (skew ahead: a
                // genuinely stuck flow stays invisible) or age instantly (skew behind: healthy waits
                // page the operator). The delivery watermark above is drawn from the same clock, for
                // the same reason.
                RegisteredAtUtc = startedAtUtc.UtcDateTime,
                Context = _propagation.Capture()
            };
            // Subscriber record BEFORE recovery state: "recovery state visible ⇒ subscription
            // visible" is the invariant the lost-subscriber dispatcher's live re-check relies on.
            // In the reverse order a publisher could see the state, see no subscriber, and consume
            // the registration while this waiter is milliseconds from being live.
            storeCallAt = _storeOutages.Now;
            await _store.UpsertSubscriberAsync(correlationId, registrationId, _instanceId, _options.SubscriberHeartbeatTimeout, CancellationToken.None).ConfigureAwait(false);
            _storeOutages.Answered(write: true);
            await _recoveryStateStore.SaveAsync(correlationId, recoveryState, registrationExpiry).ConfigureAwait(false);

            if (_logger.IsEnabled(LogLevel.Debug))
            {
                SafeLog.Try(
                    (Logger: _logger, Provider: _providerName, CorrelationId: correlationId, Timeout: timeout.Value),
                    static state => state.Logger.LogDebug("Waiting for {Provider} response on correlationId {CorrelationId} with timeout {Timeout}.", state.Provider, state.CorrelationId, state.Timeout));
            }
        }
        catch (Exception ex)
        {
            NoteFailedWrite(ex, storeCallAt);

            // Clean up first, report second, and guard both reports: a logging provider that throws
            // (Microsoft.Extensions.Logging rethrows a provider's failure) would skip the cleanup
            // below. That would leave a subscriber row publishers count as a live waiter nobody holds,
            // and a wait activity that never ends. It would also replace the failure the caller
            // receives.
            SafeLog.Try(() => AsyncResponseDiagnostics.SetError(activity, "subscribe_failure", ex.Message));
            await subscription.DrainThenCleanupAsync(deleteRecoveryState: true).ConfigureAwait(false);
            SafeLog.Try(
                (Logger: _logger, Error: ex, Provider: _providerName, CorrelationId: correlationId),
                static state => state.Logger.LogError(state.Error, "Failed to create {Provider} waiter for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));

            // Rethrow instead of returning a pre-faulted waiter: the builder's contract is that
            // the trigger runs only once the subscription AND recovery state exist. A returned
            // waiter would still let the trigger fire the remote operation with no registration
            // left to receive (or recover) its response. Cleanup cancels the response task, so no
            // pending task is left behind.
            throw;
        }

        // Publish the subscription only once it is fully armed (heartbeat + context delegate),
        // then signal a scan targeted at this correlation id so any already-stored response is
        // delivered promptly without a full sweep.
        AddSubscription(correlationId, subscription);

        // Re-check AFTER publishing into the map: DisposeAsync snapshots _subscriptions once
        // (outside any lock) and drains exactly what it finds there. A DisposeAsync that raced
        // this call and already took its snapshot before AddSubscription ran above would never
        // see — and never drain or clean up — this subscription, leaving its TCS pending on a
        // channel whose dispatch/heartbeat loops are already stopped. If disposal has happened
        // (or is happening) by now, this waiter drains and cleans itself up instead of relying on
        // a teardown snapshot that may already be behind it; DrainThenCleanupAsync is idempotent,
        // so this is safe even if DisposeAsync's own loop reaches the same subscription too.
        if (_disposed)
        {
            AsyncResponseDiagnostics.SetError(activity, "subscribe_failure", "Channel disposed.");
            await subscription.DrainThenCleanupAsync(deleteRecoveryState: true).ConfigureAwait(false);

            // DisposeAsync may have latched that cleanup first and kept the recovery state, as it
            // does for every waiter a restart must recover. This waiter's request was never sent
            // (the throw below is all its caller gets), so nothing would ever answer the
            // registration, and the watchdog would report it as stuck until it expired. The
            // cleanup awaited above has finished either way; if it deleted the state, this is a
            // no-op. A waiter returned before disposal began never comes here, and keeps its state.
            await subscription.DeleteRecoveryStateOnceAsync().ConfigureAwait(false);
            throw new ObjectDisposedException(_channelTypeName);
        }

        SignalDispatcher(correlationId);

        // Arm the waiter timeout only AFTER the subscription is discoverable (Redis/NATS parity):
        // a timer that fired before AddSubscription would run cleanup against a map that does not
        // hold the entry yet, and the insert above would then pin a permanently-dropped
        // subscription (plus its executor registration) that nothing can ever remove again.
        try
        {
            if (!subscription.CleanupStarted)
                timeoutCts.CancelAfter(timeout.Value);
        }
        catch (ObjectDisposedException)
        {
            // A response completed and cleaned up between the check and CancelAfter.
        }

        return CreateWaiter<T>(tcs.Task, keepRecovery => subscription.DrainThenCleanupAsync(deleteRecoveryState: !keepRecovery));
    }

    /// <inheritdoc />
    public Task SetResponse<T>(T response, string correlationId, CancellationToken cancellationToken = default) where T : IAsyncResponsePayload
        => SetResponseCore(response, correlationId, cancellationToken);

    Task IRawAsyncResponsePublisher.SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken)
        => SetRawResponseJsonCore(responseJson, correlationId, cancellationToken);

    private async Task SetResponseCore<T>(T response, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", _activityTag);
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));
        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the response"))
            return;

        try
        {
            var envelope = new AsyncResponseEnvelope<T> { Success = true, Payload = response };
            await PublishResponseWithRecoveryAsync(
                activity,
                correlationId,
                AsyncResponseEnvelopeJson.Serialize(envelope),
                typedResponse: response,
                rawResponseJson: null,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsDriverCancellation(ex, cancellationToken))
        {
            throw PublishCancelled(ex, cancellationToken);
        }
        // Cancellation is not a failure: a caller-token cancellation (host stop, ingress token)
        // during the store round trips above must propagate untouched, not get logged at Error
        // and marked as an errored span alongside genuine publish failures.
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // SafeLog: a throwing logging provider must not replace the exception the caller
            // (the ingress's retry classification among them) is about to receive.
            SafeLog.Try(
                (Logger: _logger, Error: JsonSafety.ForLog(ex), Provider: _providerName, CorrelationId: correlationId),
                static state => state.Logger.LogError(state.Error, "Failed to publish {Provider} response for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    private async Task SetRawResponseJsonCore(string responseJson, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.ingress.raw_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", _activityTag);
        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the raw response", dropContractViolations: true))
            return;

        try
        {
            await PublishResponseWithRecoveryAsync<object>(
                activity,
                correlationId,
                AsyncResponseEnvelopeJson.SerializeRawSuccess(responseJson),
                typedResponse: null,
                rawResponseJson: responseJson,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsDriverCancellation(ex, cancellationToken))
        {
            throw PublishCancelled(ex, cancellationToken);
        }
        // Cancellation is not a failure: see SetResponseCore's identical guard above.
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, Provider: _providerName, CorrelationId: correlationId),
                static state => state.Logger.LogError(state.Error, "Failed to publish {Provider} raw response for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is how a driver reported that a publish's caller
    /// cancelled it: SqlClient throws a SqlException, so the caller's token decides, not the
    /// exception type. The outcomes of a recovery dispatch are never that; they tell the caller
    /// what became of the response.
    /// </summary>
    private static bool IsDriverCancellation(Exception exception, CancellationToken cancellationToken)
        => cancellationToken.IsCancellationRequested
           && exception is not (OperationCanceledException or RecoveryCallbackFailedException or RecoveryStateUnreadableException or RecoveryStateUnconfirmedException);

    /// <summary>
    /// What such a publish throws instead: a caller that cancelled expects cancellation, not a
    /// store failure logged at Error. The driver's exception stays attached.
    /// </summary>
    private OperationCanceledException PublishCancelled(Exception cause, CancellationToken cancellationToken)
        => new($"The {_providerName} publish was cancelled.", cause, cancellationToken);

    /// <summary>
    /// The publish-with-recovery protocol shared by <see cref="SetResponseCore{T}"/> and
    /// <see cref="SetRawResponseJsonCore"/>. The recovery payload is <paramref name="typedResponse"/>
    /// when <paramref name="rawResponseJson"/> is null; otherwise the raw body is deserialized lazily —
    /// once — on the cold branches that dispatch to recovery, so the delivered-live path never parses
    /// it. Generic so the typed path hands the dispatcher the publisher's DECLARED
    /// <typeparamref name="TPayload"/>: as <c>object</c>, recovery would get the RUNTIME type's
    /// serialization, which differs from the declared-type envelope this method writes (and from
    /// Redis/NATS/in-memory) whenever the runtime type carries members the declared contract does not.
    /// </summary>
    private async Task PublishResponseWithRecoveryAsync<TPayload>(
        Activity? activity,
        string correlationId,
        string envelopeJson,
        TPayload? typedResponse,
        string? rawResponseJson,
        CancellationToken cancellationToken)
    {
        object? rawRecoveryPayload = null;
        var rawRecoveryPayloadMaterialized = false;

        // One dispatch shape per payload source, so generic inference binds the declared type on
        // the typed path and object on the raw path — never object for both.
        Task<LostSubscriberDispatchResult> DispatchToRecoveryAsync(IRecoveryStateStore registrations, Func<ValueTask<bool>>? hasLiveSubscriber)
        {
            if (rawResponseJson is null)
            {
                return _lostSubscriberDispatcher.DispatchLostResponses(
                    registrations, correlationId, typedResponse, ChannelName(correlationId), cancellationToken, hasLiveSubscriber);
            }

            if (!rawRecoveryPayloadMaterialized)
            {
                rawRecoveryPayload = new RawJsonResponse(rawResponseJson).DeserializeUntyped();
                rawRecoveryPayloadMaterialized = true;
            }

            return _lostSubscriberDispatcher.DispatchLostResponses(
                registrations, correlationId, rawRecoveryPayload, ChannelName(correlationId), cancellationToken, hasLiveSubscriber);
        }

        var subscribers = await CountSubscribersForPublishAsync(correlationId, cancellationToken).ConfigureAwait(false);
        activity?.SetTag("asyncresponse.subscribers", subscribers);
        if (subscribers <= 0
            && !HasLocalLiveSubscription(correlationId)
            && await LookUpRegistrationsAsync(correlationId, cancellationToken).ConfigureAwait(false) is { } registered)
        {
            if (registered.NoneCanRecover)
            {
                await KeepForItsWaiterAsync(correlationId, envelopeJson, cancellationToken).ConfigureAwait(false);
                CountAsLost(activity, "response");
                return;
            }

            var dispatchResult = await DispatchToRecoveryAsync(
                    registered,
                    hasLiveSubscriber: () => HasLiveSubscriberAsync(correlationId, registered, cancellationToken))
                .ConfigureAwait(false);
            if (!dispatchResult.RetryLive)
            {
                // Progress is not kept here: the wait goes on without it, and its registration stays for the answer.
                if (dispatchResult is { CallbackInvoked: false, Action: not RecoveryAction.KeepWaiting } && registered.Any)
                    await KeepForItsWaiterAsync(correlationId, envelopeJson, cancellationToken).ConfigureAwait(false);

                AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, dispatchResult.Action, dispatchResult.RouteMixed);
                AsyncResponseDiagnostics.RecordLostSubscriber("response", dispatchResult.Action, dispatchResult.CallbackInvoked, dispatchResult.RouteMixed);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
                return;
            }

            // A waiter registered between the count and the recovery-state read — publish live
            // instead of consuming its registration.
        }

        var messageId = Guid.NewGuid();
        using var confirmation = BeginConfirmation(messageId) with { CorrelationId = correlationId };
        var storedAt = await PublishMessageAsync(messageId, correlationId, envelopeJson, cancellationToken).ConfigureAwait(false);

        if (!await TryConfirmDeliveryAsync(confirmation, cancellationToken).ConfigureAwait(false))
        {
            var registrations = await RegistrationLookup.MakeAsync(this, correlationId, cancellationToken).ConfigureAwait(false);
            if (registrations.NoneCanRecover)
            {
                await StoreAgainAsync(correlationId, envelopeJson, registrations, storedAt, cancellationToken).ConfigureAwait(false);
                CountAsLost(activity, "response");
                return;
            }

            var dispatchResult = await DispatchToRecoveryAsync(registrations, hasLiveSubscriber: null).ConfigureAwait(false);
            // A callback is registered, but not for this one: progress, say. It has been taken away from a waiter
            // that may only be busy. The claimed row stays dead, so the waiter gets the new one alone.
            if (!dispatchResult.CallbackInvoked && registrations.Any)
                await StoreAgainAsync(correlationId, envelopeJson, registrations, storedAt, cancellationToken).ConfigureAwait(false);

            AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, dispatchResult.Action, dispatchResult.RouteMixed);
            AsyncResponseDiagnostics.RecordLostSubscriber("response", dispatchResult.Action, dispatchResult.CallbackInvoked, dispatchResult.RouteMixed);
            activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
        }
    }

    /// <inheritdoc />
    public async Task SetException(Exception exception, string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exception);

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_exception", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", _activityTag);
        activity?.SetTag("asyncresponse.exception_type", exception.GetType().FullName ?? exception.GetType().Name);
        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the exception", exception))
            return;

        try
        {
            var envelope = new AsyncResponseEnvelope<object>
            {
                Success = false,
                // An application exception's getters may throw, and the failure itself must still
                // reach the waiter.
                ExceptionMessage = AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name),
                ExceptionStackTrace = RemoteStackTrace.ForWire(AsyncResponseDiagnostics.SafeStackTrace(exception), _options.IncludeRemoteStackTrace, _options.MaxRemoteStackTraceLength),
                Payload = null
            };
            var json = AsyncResponseEnvelopeJson.Serialize(envelope);

            var subscribers = await CountSubscribersForPublishAsync(correlationId, cancellationToken).ConfigureAwait(false);
            activity?.SetTag("asyncresponse.subscribers", subscribers);
            if (subscribers <= 0
                && !HasLocalLiveSubscription(correlationId)
                && await LookUpRegistrationsAsync(correlationId, cancellationToken).ConfigureAwait(false) is { } registered)
            {
                if (registered.NoneCanRecover)
                {
                    await KeepForItsWaiterAsync(correlationId, json, cancellationToken).ConfigureAwait(false);
                    CountAsLost(activity, "exception");
                    return;
                }

                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostExceptions(
                        registered,
                        correlationId,
                        exception,
                        ChannelName(correlationId),
                        cancellationToken,
                        hasLiveSubscriber: () => HasLiveSubscriberAsync(correlationId, registered, cancellationToken))
                    .ConfigureAwait(false);
                if (!dispatchResult.RetryLive)
                {
                    if (!dispatchResult.CallbackInvoked && registered.Any)
                        await KeepForItsWaiterAsync(correlationId, json, cancellationToken).ConfigureAwait(false);

                    activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
                    AsyncResponseDiagnostics.RecordLostSubscriber("exception", action: RecoveryAction.Fail, dispatchResult.CallbackInvoked);
                    return;
                }

                // A waiter registered between the count and the recovery-state read — publish live
                // instead of consuming its registration.
            }

            var messageId = Guid.NewGuid();
            using var confirmation = BeginConfirmation(messageId) with { CorrelationId = correlationId };
            var storedAt = await PublishMessageAsync(messageId, correlationId, json, cancellationToken).ConfigureAwait(false);

            if (!await TryConfirmDeliveryAsync(confirmation, cancellationToken).ConfigureAwait(false))
            {
                var registrations = await RegistrationLookup.MakeAsync(this, correlationId, cancellationToken).ConfigureAwait(false);
                if (registrations.NoneCanRecover)
                {
                    await StoreAgainAsync(correlationId, json, registrations, storedAt, cancellationToken).ConfigureAwait(false);
                    CountAsLost(activity, "exception");
                    return;
                }

                // No live re-check here: TryClaimForRecoveryAsync already won the message for the
                // recovery path, so live delivery of it is no longer possible.
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostExceptions(registrations, correlationId, exception, ChannelName(correlationId), cancellationToken)
                    .ConfigureAwait(false);
                // No failure callback is registered: back to the waiter, as in PublishResponseWithRecoveryAsync.
                if (!dispatchResult.CallbackInvoked && registrations.Any)
                    await StoreAgainAsync(correlationId, json, registrations, storedAt, cancellationToken).ConfigureAwait(false);

                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
                AsyncResponseDiagnostics.RecordLostSubscriber("exception", action: RecoveryAction.Fail, dispatchResult.CallbackInvoked);
            }
        }
        catch (Exception ex) when (IsDriverCancellation(ex, cancellationToken))
        {
            throw PublishCancelled(ex, cancellationToken);
        }
        // Cancellation is not a failure: see SetResponseCore's identical guard above.
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, Provider: _providerName, CorrelationId: correlationId),
                static state => state.Logger.LogError(state.Error, "Failed to publish {Provider} exception response for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(correlationId))
            return 0L;

        try
        {
            var subscribers = await CountSubscribersAsync(correlationId, cancellationToken).ConfigureAwait(false);
            if (subscribers > 0)
                return subscribers;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, Provider: _providerName, CorrelationId: correlationId),
                static state => state.Logger.LogDebug(state.Error, "Failed to count {Provider} subscribers for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
            // Negative = "could not be probed" (the watchdog's documented unknown-liveness
            // contract): returning 0 would assert there is definitively no live waiter, flagging
            // every over-threshold registration stale during a transient probe outage.
            return -1L;
        }

        // A zero counts here where it counts for a publish, and nowhere else: a waiter of this process needs no
        // row to be known, and after an outage the rows of live waiters elsewhere are missing for a while.
        if (HasLocalLiveSubscription(correlationId))
            return 1L;
        if (_storeOutages.RowsMayHaveLapsed())
            return -1L;

        try
        {
            return await TimeUntilAZeroCountsAsync(correlationId, cancellationToken).ConfigureAwait(false) > TimeSpan.Zero ? -1L : 0L;
        }
        catch (RecoveryStateUnconfirmedException)
        {
            return -1L; // The store takes no writes, so no waiter can renew its row.
        }
    }

    /// <summary>
    /// Drops local subscriptions while leaving recovery state intact. Used by the sample app to
    /// simulate a redeploy for lost-subscriber integration tests.
    /// </summary>
    internal async Task DropLocalSubscriptionsAsync(CancellationToken cancellationToken = default)
    {
        foreach (var (correlationId, group) in _subscriptions.ToArray())
        {
            foreach (var subscription in group.Values.ToArray())
            {
                await subscription.DropLocalAsync(cancellationToken).ConfigureAwait(false);
                // Retire the registry registration too (as RemoveSubscription does): a leftover
                // refcount would defeat the tombstone set by the RemoveAsync below, letting a
                // later delivery recreate an executor nothing ever retires.
                if (group.TryRemove(subscription.Id, out _))
                    _executors.OnSubscriptionRetired(ChannelName(correlationId));
            }

            UnlinkIfEmpty(correlationId, group);

            await _executors.RemoveAsync(ChannelName(correlationId)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Re-probes waiter liveness for the lost-subscriber dispatcher's snapshot-race re-check,
    /// using the same liveness rule the publish path consulted: a live local subscription, or
    /// the store's active-subscriber count.
    /// <para>
    /// A second zero throws when a callback is at stake and an outage has ended since the publish has made sure
    /// that a zero counts (<see cref="LookUpRegistrationsAsync"/>).
    /// </para>
    /// </summary>
    private async ValueTask<bool> HasLiveSubscriberAsync(string correlationId, RegistrationLookup registrations, CancellationToken cancellationToken)
    {
        if (await IsAWaiterLiveAsync(correlationId, cancellationToken).ConfigureAwait(false))
            return true;

        if (registrations.SomeCanRecover && await TimeUntilAZeroCountsAsync(correlationId, cancellationToken).ConfigureAwait(false) > TimeSpan.Zero)
            throw AZeroDoesNotCountYet(correlationId);

        return false;
    }

    private async ValueTask<bool> IsAWaiterLiveAsync(string correlationId, CancellationToken cancellationToken)
        => HasLocalLiveSubscription(correlationId)
           || await CountSubscribersForPublishAsync(correlationId, cancellationToken).ConfigureAwait(false) > 0;

    /// <summary>
    /// The registrations of an id that nobody is counted for; <c>null</c> when somebody is counted after all, and
    /// the response is to be published live.
    /// <para>
    /// For a while after an outage a zero proves nothing: the waiter may be alive in another process that has not
    /// renewed its row yet (<see cref="StoreOutageWatch"/>). While its callback is at stake the publish waits that
    /// time out, and counts again every second. To refuse would do for a response that a transport delivers again,
    /// but a job that publishes its own response would be run again, with all its side effects. So it is refused
    /// only when waiting is no use: the store takes no writes, the host stops, or a zero has proven nothing for longer
    /// than an outage explains (<see cref="StoreOutageWatch.HasTakenTooLong"/>).
    /// </para>
    /// </summary>
    private async Task<RegistrationLookup?> LookUpRegistrationsAsync(string correlationId, CancellationToken cancellationToken)
    {
        var registrations = await RegistrationLookup.MakeAsync(this, correlationId, cancellationToken).ConfigureAwait(false);
        if (!registrations.SomeCanRecover)
            return registrations;

        var waited = false;
        while (await TimeUntilAZeroCountsAsync(correlationId, cancellationToken).ConfigureAwait(false) is var left && left > TimeSpan.Zero)
        {
            if (_storeOutages.HasTakenTooLong)
                throw AZeroDoesNotCountYet(correlationId);
            if (_storeOutages.IsToBeReported())
            {
                SafeLog.Try(
                    (Logger: _logger, Provider: _providerName, CorrelationId: correlationId, Longest: StoreOutageWatch.LongestWait),
                    static state => state.Logger.LogWarning(
                        "The {Provider} channel's database was away, or refuses the heartbeats of this process, so live waiters may not have renewed their registrations yet. A response that finds no live waiter waits for that before a recovery callback is run, for {LongestWait} at most. The first one is for correlationId {CorrelationId}.",
                        state.Provider, state.Longest, state.CorrelationId));
            }

            using (var ended = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _hostStopping))
            {
                await _storeOutages.DelayAsync(left < RecountInterval ? left : RecountInterval, ended.Token)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (_hostStopping.IsCancellationRequested)
                throw AZeroDoesNotCountYet(correlationId);
            if (await IsAWaiterLiveAsync(correlationId, cancellationToken).ConfigureAwait(false))
                return null;
            waited = true;
        }

        // Another publisher may have run the callback meanwhile, or the wait may have ended.
        return waited ? await RegistrationLookup.MakeAsync(this, correlationId, cancellationToken).ConfigureAwait(false) : registrations;
    }

    /// <summary>How soon a live waiter that has renewed its row is noticed: its own next try is no more than a second away either.</summary>
    private static readonly TimeSpan RecountInterval = TimeSpan.FromSeconds(1);

    /// <summary>For how long a subscriber count of zero proves nothing yet; zero when it counts.</summary>
    /// <exception cref="RecoveryStateUnconfirmedException">The store takes no writes, so there is no telling.</exception>
    private async ValueTask<TimeSpan> TimeUntilAZeroCountsAsync(string correlationId, CancellationToken cancellationToken)
    {
        if (_storeOutages.AWriteFailedLast)
            await EnsureRowsCanBeRenewedAsync(correlationId, cancellationToken).ConfigureAwait(false);

        return _storeOutages.TimeLeftToRenew();
    }

    private RecoveryStateUnconfirmedException AZeroDoesNotCountYet(string correlationId)
        => new(correlationId, new InvalidOperationException(
            $"No live waiter is registered for correlationId '{correlationId}', but the {_providerName} channel's store was away until " +
            "moments ago, or refuses the heartbeats of this process, so a live waiter may not have renewed its registration yet. " +
            "Its recovery callback was not run. Retry the publish."));

    /// <summary>
    /// Fails the publish while the store takes no writes: its disk is full, or it has been made read-only. It
    /// goes on answering counts, and the rows of all live waiters lapse, because none can be renewed. Nothing
    /// that is counted shows when that is over, and a process without waiters has nothing to write once the
    /// count is zero. So it renews a row of its own, as a waiter would, but only while a failed write is on
    /// record: a healthy store is not asked.
    /// </summary>
    private async Task EnsureRowsCanBeRenewedAsync(string correlationId, CancellationToken cancellationToken)
    {
        var startedAt = _storeOutages.Now;
        try
        {
            // Made again when it fails, like the publish's other calls, but all within one limit.
            await BoundedCall.RunAsync(
                token => AsyncResponseRetry.ExecuteAsync(
                    RenewOwnRowAsync,
                    DbChannelStore.IsTransient,
                    _options.PublishMaxAttempts,
                    _options.PublishRetryBaseDelay,
                    _options.PublishRetryMaxDelay,
                    token),
                StoreCheckLimit,
                $"Asking the {_providerName} channel's store whether it takes writes",
                cancellationToken).ConfigureAwait(false);
            _storeOutages.Answered(write: true);
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex))
        {
            _storeOutages.Failed(startedAt, write: true);
            throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                $"No live waiter is registered for correlationId '{correlationId}', but the {_providerName} channel's store takes no writes at the " +
                "moment, so a live waiter cannot renew its registration. Its recovery callback was not run. Retry the publish.", ex));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The store refused this write for a reason of its own, such as a login that may not write there.
            // That says nothing about the waiters, so the time decides, as after any other outage.
            SafeLog.Try(
                (Logger: _logger, Error: ex, Provider: _providerName),
                static state => state.Logger.LogDebug(state.Error, "Could not find out whether the {Provider} channel's store takes writes again.", state.Provider));
        }

        async Task<bool> RenewOwnRowAsync(CancellationToken token)
        {
            await _store.HeartbeatSubscribersAsync(_instanceId, [(StoreCheckCorrelationId, _storeCheckRegistration)], StoreCheckRowLifetime, token).ConfigureAwait(false);
            return true;
        }
    }

    /// <summary>
    /// The registrations of a correlation id as one publish found them: what it decides on, and what it
    /// then gives the dispatcher in place of the store. A second lookup could find something else, and
    /// what the publish did on the strength of the first would be wrong. One that failed, for all the
    /// publish's retries, fails there again, because each kind of failure has its answer there.
    /// </summary>
    private sealed class RegistrationLookup : IRecoveryStateStore
    {
        private readonly DbAsyncResponseChannelBase _channel;
        private readonly Task<IReadOnlyList<RecoveryState>> _found;

        private RegistrationLookup(DbAsyncResponseChannelBase channel, Task<IReadOnlyList<RecoveryState>> found)
        {
            _channel = channel;
            _found = found;
            if (!found.IsCompletedSuccessfully || found.Result is not { Count: > 0 } states)
                return;

            Any = true;
            SomeCanRecover = states.Any(static state => state.ResumeCallback is not null || state.FailureCallback is not null);
            NoneCanRecover = !SomeCanRecover;
        }

        /// <summary>Whether a wait is registered at all.</summary>
        public bool Any { get; }

        /// <summary>
        /// Whether one of the waits could have been given a response that was stored at <paramref name="storedAt"/>.
        /// Both times are the database's, and the rule is the waiter's own (<see cref="IsWithinWatermark"/>).
        /// </summary>
        public bool AnyFromBefore(DateTimeOffset storedAt)
            => Any && _found.Result.Any(state => state.RegisteredAtUtc is not { } registeredAt || registeredAt <= storedAt.UtcDateTime.AddSeconds(1));

        /// <summary>Whether waits are registered and none of them has a callback, so that only a waiter can take the response.</summary>
        public bool NoneCanRecover { get; }

        /// <summary>Whether a registration has a callback. Whether that takes this response, only the dispatch finds out.</summary>
        public bool SomeCanRecover { get; }

        public static async Task<RegistrationLookup> MakeAsync(DbAsyncResponseChannelBase channel, string correlationId, CancellationToken cancellationToken)
        {
            var found = LookUpAsync();
            await ((Task)found).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return new RegistrationLookup(channel, found);

            // A store that throws before it returns a task has failed like any other.
            async Task<IReadOnlyList<RecoveryState>> LookUpAsync()
            {
                var startedAt = channel._storeOutages.Now;
                try
                {
                    return await AsyncResponseRetry.ExecuteAsync(
                        token => channel._recoveryStateStore.GetAllAsync(correlationId, token),
                        DbChannelStore.IsTransient,
                        channel._options.PublishMaxAttempts,
                        channel._options.PublishRetryBaseDelay,
                        channel._options.PublishRetryMaxDelay,
                        cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (DbChannelStore.IsTransient(ex))
                {
                    channel._storeOutages.Failed(startedAt);
                    throw;
                }
            }
        }

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default) => _found;

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => _channel._recoveryStateStore.SaveAsync(correlationId, state, ttl, cancellationToken);

        /// <summary>
        /// Removes a registration whose callback has run. In a process that has nothing to store this is the
        /// only write, so a failure is noted: without it, one after the other, the callbacks of all live waiters
        /// would run while the store takes no writes. A success is not, because the application may keep its
        /// registrations in another store than the waiters' rows.
        /// </summary>
        public async Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            var startedAt = _channel._storeOutages.Now;
            try
            {
                return await _channel._recoveryStateStore.TryDeleteAsync(correlationId, registrationId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (_channel.NoteFailedWrite(ex, startedAt))
            {
                throw;
            }
        }
    }

    /// <summary>A response that no wait has a callback for: nothing is dispatched, so it is counted here.</summary>
    private static void CountAsLost(Activity? activity, string kind)
    {
        activity?.SetTag("asyncresponse.recovery.callback_invoked", false);
        AsyncResponseDiagnostics.RecordLostSubscriber(kind, action: null, callbackInvoked: false);
    }

    /// <summary>
    /// Stores a claimed response once more (<see cref="KeepForItsWaiterAsync"/>), if a wait is left that it was meant
    /// for. A wait that has registered since never saw the first row, because that is older than the wait
    /// (<see cref="IsWithinWatermark"/>). The new one is not, so it would be given the answer to a question that
    /// somebody else asked before it under the same id.
    /// </summary>
    private async Task StoreAgainAsync(string correlationId, string envelopeJson, RegistrationLookup registrations, DateTimeOffset storedAt, CancellationToken cancellationToken)
    {
        if (registrations.AnyFromBefore(storedAt))
        {
            await KeepForItsWaiterAsync(correlationId, envelopeJson, cancellationToken).ConfigureAwait(false);
            return;
        }

        SafeLog.Try(
            (Logger: _logger, Provider: _providerName, CorrelationId: correlationId),
            static state => state.Logger.LogWarning(
                "No waiter took the {Provider} response for correlationId {CorrelationId}, and its wait has ended. It is dropped: a wait that has begun since under the same id must not be given it.",
                state.Provider, state.CorrelationId));
    }

    /// <summary>
    /// Stores a response that nobody is known to be ready for: a wait is registered for its id, and no callback
    /// takes this response. Dropped, it would be lost for good, and its waiter may be alive. It has no
    /// subscriber row any more when it was cut off from the database for longer than that lasts; or it is busy,
    /// and the recovery claim has just taken the response away from it. Either way it finds this one in the
    /// table. When that will be nobody knows, so the publish does not wait for it.
    /// </summary>
    private async Task KeepForItsWaiterAsync(string correlationId, string envelopeJson, CancellationToken cancellationToken)
    {
        await PublishMessageAsync(Guid.NewGuid(), correlationId, envelopeJson, cancellationToken).ConfigureAwait(false);
        SafeLog.Try(
            (Logger: _logger, Provider: _providerName, CorrelationId: correlationId, Retention: _options.MessageRetention),
            static state => state.Logger.LogWarning(
                "No waiter took the {Provider} response for correlationId {CorrelationId}, and its wait has no recovery callback that takes it. The response is kept for {MessageRetention}, in case the waiter is only busy or cut off from the database.",
                state.Provider, state.CorrelationId, state.Retention));

        // A waiter takes its responses in the order of the server's times. Nobody has waited for this one to be taken,
        // so the next one of the same publisher can follow at once, and within one tick of the server's clock both
        // would get the same time. Chance would decide which comes first, and a waiter that has got its last response
        // looks at no other. Without the token: the response is stored, and a publish that fails now is made again.
        await Task.Delay(LongerThanAServersClockTick, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>SQL Server's clock advances by about 4 ms at a time on Linux and by up to 16 on Windows, MongoDB's by one.</summary>
    private static readonly TimeSpan LongerThanAServersClockTick = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// The store's live-subscriber count, for a publish.
    /// <para>
    /// This call, the insert, the recovery claim, the check that the response is still stored and the
    /// registration lookup (<see cref="DbRecoveryStateStoreBase.GetAllAsync"/>) are the channel's own
    /// store calls on the publish path. Where one fails with an error the store calls transient, the
    /// error is marked as an outage of the channel (<see cref="ChannelOutage"/>), and the ingress leaves
    /// the response to the transport instead of failing its waiter with it. The marking filter never
    /// matches, so a direct publisher catches what the driver threw; and what a recovery callback throws
    /// passes none of these calls, so it is never marked.
    /// </para>
    /// <para>
    /// One that fails is made again, like the others. It is the first call after a quiet hour, so it meets the
    /// connection that a restart has closed, or the server that is no longer the primary, and a job that publishes its
    /// own response would be run again for that. It does not fail at all while a waiter of this very process is there:
    /// that one is known without a row.
    /// </para>
    /// </summary>
    private async Task<long> CountSubscribersForPublishAsync(string correlationId, CancellationToken cancellationToken)
    {
        try
        {
            return await AsyncResponseRetry.ExecuteAsync(
                token => CountSubscribersAsync(correlationId, token),
                ex => DbChannelStore.IsTransient(ex) && !HasLocalLiveSubscription(correlationId),
                _options.PublishMaxAttempts,
                _options.PublishRetryBaseDelay,
                _options.PublishRetryMaxDelay,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex) && HasLocalLiveSubscription(correlationId))
        {
            return 1L;
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex) && ChannelOutage.Mark(ex))
        {
            throw;
        }
    }

    /// <summary>One look at the subscriber rows. What becomes of it is noted for <see cref="StoreOutageWatch"/>, also when it is made again.</summary>
    private async Task<long> CountSubscribersAsync(string correlationId, CancellationToken cancellationToken)
    {
        var startedAt = _storeOutages.Now;
        var askedAt = Stopwatch.GetTimestamp();
        try
        {
            var subscribers = await _store.CountActiveSubscribersAsync(correlationId, cancellationToken).ConfigureAwait(false);
            // One that took as long as an outage has to last has sat one out, and the heartbeats of the live waiters
            // have as well. How long it took is judged on the real clock, the one the store runs on.
            if (_storeOutages.CostsRows(Stopwatch.GetElapsedTime(askedAt)))
                _storeOutages.Failed(startedAt);
            _storeOutages.Answered();
            return subscribers;
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex))
        {
            _storeOutages.Failed(startedAt);
            throw;
        }
    }

    // The store call the wake listener has asked for (CheckStore), and the Stopwatch timestamp at which the
    // last one was made. The listener's loop alone starts them, one after the other.
    private Task _storeCheck = Task.CompletedTask;
    private long? _storeCheckedAt;

    /// <summary>The longest wait for a call that only asks the store something: a heartbeat's first attempt gets the same.</summary>
    private TimeSpan StoreCheckLimit
        => HeartbeatCallLimit(_options.SubscriberHeartbeatInterval, _options.SubscriberHeartbeatTimeout, lapsedCalls: 0, rowsLeft: TimeSpan.Zero);

    /// <summary>
    /// The wake listener has got an answer from the store. In a process without waiters that is the only
    /// sign that the store is there, for hours maybe, and without it the next short restart would look as
    /// if the store had been away since the last publish.
    /// </summary>
    private protected void WakeListenerAnswered(CancellationToken cancellationToken)
    {
        if (!_storeOutages.ListenerAnswered())
            CheckStore(cancellationToken);
    }

    /// <summary>
    /// Asks the store with an ordinary call whether it is away. What happens to the wake listener does not
    /// say: it has a connection of its own, and it can fail alone (LISTEN never works behind a
    /// transaction-mode pooler) as well as work alone (a server out of connections keeps the ones it has).
    /// Its loop asks when it has failed, and when it has got through while ordinary calls were failing.
    /// <para>
    /// One question at a time, because it can hang, and no more often than the listener itself tries to come
    /// back. It hears of every response that any host publishes. Asked each time, every idle host would burden
    /// a server that has run out of connections with one more attempt to connect per response. A question that
    /// comes too early waits until it is due, and answers for all that come meanwhile.
    /// </para>
    /// </summary>
    private protected void CheckStore(CancellationToken cancellationToken)
    {
        if (_storeCheck.IsCompleted)
            _storeCheck = AskAsync(_storeCheckedAt is { } last ? WakeListenerMaxRetryDelay - Stopwatch.GetElapsedTime(last) : TimeSpan.Zero);

        async Task AskAsync(TimeSpan tooEarlyBy)
        {
            var startedAt = _storeOutages.Now;
            try
            {
                if (tooEarlyBy > TimeSpan.Zero)
                {
                    await Task.Delay(tooEarlyBy, cancellationToken).ConfigureAwait(false);
                    startedAt = _storeOutages.Now;
                }

                _storeCheckedAt = Stopwatch.GetTimestamp();
                await BoundedCall.RunAsync(
                    token => _store.CountActiveSubscribersAsync(StoreCheckCorrelationId, token),
                    StoreCheckLimit,
                    $"Asking the {_providerName} channel's store whether it is there",
                    cancellationToken).ConfigureAwait(false);
                _storeOutages.Answered();
            }
            catch (Exception ex)
            {
                // Anything but an outage is for the call that needs the store to report.
                if (DbChannelStore.IsTransient(ex))
                    _storeOutages.Failed(startedAt);
            }
        }
    }

    /// <summary>
    /// No wait has this id: it is counted to see whether an answer comes, and a row under it is renewed to see
    /// whether rows can be. That one counts for nobody and goes with the expired ones.
    /// </summary>
    private const string StoreCheckCorrelationId = "asyncresponse:store-check";

    private static readonly TimeSpan StoreCheckRowLifetime = TimeSpan.FromSeconds(1);
    private readonly Guid _storeCheckRegistration = Guid.NewGuid();

    /// <summary>
    /// Marks a transient failure of a publish's store call as an outage of the channel, notes it for
    /// <see cref="StoreOutageWatch"/>, and returns <c>false</c>, like <see cref="ChannelOutage.Mark"/>.
    /// </summary>
    private bool MarkIfTransient(Exception exception, long startedAt, bool write = false)
    {
        if (!DbChannelStore.IsTransient(exception))
            return false;

        _storeOutages.Failed(startedAt, write);
        return ChannelOutage.Mark(exception);
    }

    /// <summary>
    /// Notes a transient failure of a write that does not store a response (<see cref="StoreOutageWatch"/>), and
    /// returns <c>false</c>, for an exception filter: the calls with which a wait begins and ends, and the removal
    /// of a registration whose callback has run. In a process without waiters it may be the only call that is made
    /// while the store is away. The position that a new wait draws counts as a write, because a read-only server
    /// refuses that as well. Not marked as an outage of the channel, unlike the calls of a publish: a recovery
    /// callback may start a wait, and its failures are its own.
    /// </summary>
    private bool NoteFailedWrite(Exception exception, long startedAt)
    {
        if (DbChannelStore.IsTransient(exception))
            _storeOutages.Failed(startedAt, write: true);
        return false;
    }

    /// <summary>
    /// Whether THIS process holds a live (not dropped) subscription for the id — proof of a live waiter
    /// whatever the subscriber store says. The store's row lapses once heartbeats have failed for
    /// longer than the heartbeat timeout (a database outage). On a count of zero alone, a publish in
    /// that window would hold the response back, or consume the registration and run the recovery
    /// callback under a waiter that still waits in this very process. Published live instead, the
    /// response reaches it through the same-process fast path.
    /// </summary>
    private bool HasLocalLiveSubscription(string correlationId)
    {
        if (!_subscriptions.TryGetValue(correlationId, out var group))
            return false;

        foreach (var subscription in group.Values)
        {
            if (!subscription.Dropped)
                return true;
        }

        return false;
    }

    private protected void AddSubscription(string correlationId, IDbSubscription subscription)
    {
        // Register with the executor registry BEFORE publishing into the subscription map: every
        // dispatch path consults the map and then enqueues, so a delivery racing a visible-but-
        // unregistered subscription on a correlation id reused within the tombstone lifetime would
        // be silently dropped. In the reversed window (registered, not yet visible) the delivery
        // just waits for the next sweep or falls back to lost-subscriber recovery.
        _executors.OnSubscriptionRegistered(ChannelName(correlationId));
        while (true)
        {
            var group = _subscriptions.GetOrAdd(correlationId, _ => new ConcurrentDictionary<Guid, IDbSubscription>());
            group[subscription.Id] = subscription;

            // A concurrent RemoveSubscription may have unlinked this group between the GetOrAdd
            // and the insert above (its emptiness check cannot see the in-flight insert). If the
            // group this subscription landed in is no longer the mapped one, move it to the live
            // group so it stays reachable to every dispatch path.
            if (_subscriptions.TryGetValue(correlationId, out var current) && ReferenceEquals(current, group))
                return;

            group.TryRemove(subscription.Id, out _);
        }
    }

    private void RemoveSubscription(string correlationId, Guid registrationId)
    {
        if (!_subscriptions.TryGetValue(correlationId, out var group))
            return;

        if (group.TryRemove(registrationId, out _))
            _executors.OnSubscriptionRetired(ChannelName(correlationId));
        UnlinkIfEmpty(correlationId, group);
    }

    // Unlinks an emptied subscription group from the map without orphaning a concurrent
    // registration: the emptiness read and the map removal cannot be one atomic step, so a
    // waiter registered for a reused correlation id in that window would land in an unreachable
    // group and time out despite its response being published. Unlink only our exact group,
    // then re-link (or merge) anything a racing AddSubscription slipped into it.
    private void UnlinkIfEmpty(string correlationId, ConcurrentDictionary<Guid, IDbSubscription> group)
    {
        if (!group.IsEmpty)
            return;

        if (!((ICollection<KeyValuePair<string, ConcurrentDictionary<Guid, IDbSubscription>>>)_subscriptions)
                .Remove(new KeyValuePair<string, ConcurrentDictionary<Guid, IDbSubscription>>(correlationId, group)))
            return;

        if (group.IsEmpty)
            return;

        var merged = _subscriptions.GetOrAdd(correlationId, group);
        if (ReferenceEquals(merged, group))
            return;

        foreach (var entry in group)
            merged[entry.Key] = entry.Value;
    }

    /// <summary>
    /// Most clean-ups one cause runs at once, the disposal of the channel or a response that ends many waits of
    /// one id: each takes a pooled connection.
    /// </summary>
    private const int CleanupStoreConcurrency = 8;

    // The ONE deadline disposal's subscriber deletes share, armed (DisposalDrainTimeout) once every
    // waiter has drained. Only the cleanups disposal runs itself honour it; it stops waiting for a
    // store call that ignores it. Never disposed: a registration racing disposal may still read its
    // token afterwards, and until armed it holds no timer. Deliberately on _timeProvider, although each
    // waiter's drain budget runs on the real clock: the deadline's tests advance a virtual clock.
    private readonly CancellationTokenSource _teardownDeadline;

    // Subscriber deletes the teardown deadline cut short; reported once by DisposeAsync.
    private int _skippedTeardownDeletes;

    // Executor retirements started off the cleanup path (see CleanupCoreAsync). Keyed by the task
    // itself and self-evicting, so a long-lived channel never accumulates completed entries.
    private readonly ConcurrentDictionary<Task, byte> _pendingRetirements = new();

    private void TrackRetirement(Task retirement)
    {
        _pendingRetirements[retirement] = 0;
        _ = retirement.ContinueWith(
            static (completed, state) => ((ConcurrentDictionary<Task, byte>)state!).TryRemove(completed, out _),
            _pendingRetirements,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// The effective minimum interval between full safety-net sweeps, <c>null</c> to sweep on every
    /// poll tick. Defaults to the configured <c>FullSweepInterval</c>. A provider overrides it when its
    /// push wake is not carrying delivery: the throttled sweep is then the ONLY cross-process wake, and
    /// a throttle equal to the delivery-confirmation timeout would route live waiters' responses into
    /// lost-subscriber recovery.
    /// </summary>
    protected virtual TimeSpan? CurrentFullSweepInterval() => _options.FullSweepInterval;

    /// <summary>
    /// How long after a finished history reconciliation the next one may start: the configured
    /// <c>HistoryReconciliationInterval</c>, unless a provider whose own cadence can make use of a
    /// shorter one lowers it.
    /// </summary>
    protected virtual TimeSpan CurrentReconciliationInterval() => _options.HistoryReconciliationInterval;

    /// <summary>
    /// The full-sweep interval while a provider's push wake is expected but not established (a
    /// <c>LISTEN</c> or change stream that is down or reconnecting):
    /// <c>min(FullSweepInterval, DeliveryConfirmationTimeout / 4)</c>, or every tick when
    /// <c>FullSweepInterval</c> is null.
    /// <para>
    /// The sweep is then the only cross-process wake, so the regular throttle — whose 5 s default
    /// equals the publisher's confirmation budget — would let responses be claimed for lost-subscriber
    /// recovery under live waiters. A sweep on EVERY tick would hold up to
    /// <see cref="FullSweepParallelism"/> pooled connections back to back for as long as the wake stays
    /// down. That is exactly when the database can least afford it (an outage or an exhausted pool is
    /// what drops the wake), and the listener would have to reconnect through the same pool. A quarter
    /// of the confirmation budget bounds the wait for the next sweep and leaves three quarters for the
    /// sweep itself (which warns past half the budget) and the delivery claim; on defaults that is one
    /// sweep per 1.25 s instead of per 250 ms tick.
    /// </para>
    /// </summary>
    private protected TimeSpan? WakeDownFullSweepInterval()
    {
        if (_options.FullSweepInterval is not { } configured)
            return null;

        var floor = _options.DeliveryConfirmationTimeout / 4;
        return floor < configured ? floor : configured;
    }

    /// <summary>
    /// Warns, once at construction, when a sweep cadence the provider relies on for cross-process
    /// delivery is more than half of <c>DeliveryConfirmationTimeout</c>. A publisher in another
    /// process waits that long for a waiter's process to claim its response and then claims it for
    /// lost-subscriber recovery itself, so a sweep that may not come round in time routes a live
    /// waiter's response to recovery while the waiter times out — silently, on a configuration the
    /// validator accepts.
    /// <para>
    /// A warning, not a validation error: the relation is a probability, not a certainty (a
    /// response published just before a sweep is still delivered), and a deliberately tiny
    /// confirmation timeout that sends cross-process responses straight to recovery is a
    /// configuration test suites — this repository's own included — use on purpose.
    /// </para>
    /// </summary>
    /// <param name="knob">The options property that sets the cadence.</param>
    /// <param name="interval">Its configured value.</param>
    /// <param name="role">When that cadence carries delivery, for the message.</param>
    private protected void WarnIfSweepCadenceOutrunsConfirmation(string knob, TimeSpan interval, string role)
    {
        if (interval.Ticks <= _options.DeliveryConfirmationTimeout.Ticks / 2)
            return;

        SafeLog.Try(
            (Logger: _logger, Provider: _providerName, Knob: knob, Interval: interval, Timeout: _options.DeliveryConfirmationTimeout, Role: role),
            static state => state.Logger.LogWarning(
                "{Provider} channel: {Knob} ({Interval}) is more than half of DeliveryConfirmationTimeout ({DeliveryConfirmationTimeout}). {SweepRole} " +
                "A response published from another process can then reach its delivery-confirmation deadline before a sweep visits it, and its " +
                "publisher claims it for lost-subscriber recovery while its waiter is still live. Keep the interval well under the confirmation timeout.",
                state.Provider, state.Knob, state.Interval, state.Timeout, state.Role));
    }

    /// <summary>The longest reconnect backoff of a wake listener (the PostgreSQL <c>LISTEN</c> loop, the MongoDB change-stream loop).</summary>
    private protected static readonly TimeSpan WakeListenerMaxRetryDelay = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long an established wake listener must stay up before its failure starts a new run of
    /// reconnect backoff instead of continuing the current one: the backoff's cap, the healthy-run rule
    /// <c>SubscriberSupervisor</c> applies to transport subscribers. If every successful connect
    /// started a new run, the backoff would not hold against a server or proxy that accepts the
    /// <c>LISTEN</c> (or opens the stream) and then drops the session — a crash-looping server, a short
    /// <c>idle_session_timeout</c>: it would be reconnected to every 50–100 ms for good, each time with
    /// an immediate full sweep and a warning. If none did, every flap of a long-lived process would
    /// escalate toward the cap. A field only so a test can shorten it.
    /// </summary>
    private protected readonly TimeSpan _wakeListenerHealthyRun = WakeListenerMaxRetryDelay;

    private void ThrowIfDisposed()
    {
        lock (_listenerGate)
        {
            if (_disposed)
                throw new ObjectDisposedException(_channelTypeName);
        }
    }

    private protected void EnsureListenerStarted()
    {
        lock (_listenerGate)
        {
            // Checked under the same gate DisposeAsync sets it under: a racing registration must
            // never recreate the CTS and loops after disposal tore them down.
            if (_disposed)
                throw new ObjectDisposedException(_channelTypeName);

            if (_listenerCts is not null)
                return;

            var listenerCts = new CancellationTokenSource();
            _listenerCts = listenerCts;
            _dispatchToken = listenerCts.Token;

            // Started with the flow suppressed, in the default context, like any hosted loop. The loops
            // serve every correlation id of the process, but they start lazily from INSIDE the first
            // CreateResponseWaiter call, and Task.Run captures the caller's ExecutionContext: they
            // would run forever as that one request. Every poll, heartbeat and LISTEN round would
            // belong to its long-finished Activity (one trace that never stops growing), and every loop
            // warning would carry its log scope. If the call was made inside an async-flow
            // TransactionScope, the loops' connections would enlist in the caller's transaction while
            // it is open (on SQL Server a second concurrent enlistment promotes to a distributed
            // transaction, which .NET supports on Windows only). (SuppressFlow throws when flow is
            // already suppressed — then there is nothing to suppress.)
            if (ExecutionContext.IsFlowSuppressed())
            {
                StartLoops(listenerCts.Token);
            }
            else
            {
                using (ExecutionContext.SuppressFlow())
                    StartLoops(listenerCts.Token);
            }
        }
    }

    // Called under _listenerGate, synchronously, by EnsureListenerStarted alone.
    private void StartLoops(CancellationToken cancellationToken)
    {
        _listenTask = StartWakeListener(cancellationToken);
        _dispatchTask = Task.Run(() => DispatchLoopAsync(cancellationToken));
        _heartbeatTask = Task.Run(() => HeartbeatLoopAsync(cancellationToken));
    }

    // The REAL clock, deliberately — here, in the dispatch loop's poll and rescan delays, in the
    // history-reconciliation interval, in the late-commit lookback window and in seen-set aging —
    // although waiter timeouts and the delivery-confirmation wait arm on _timeProvider. These
    // loops keep pace with state that lives in the database and moves in real time whatever clock
    // the process was handed: subscriber rows expire on the SERVER's clock, and another process's
    // response becomes visible when ITS transaction commits. A heartbeat parked on a virtual clock
    // that a test never advances lets the rows of live waiters expire server-side (their responses
    // then route to lost-subscriber recovery), and a parked poll never delivers a cross-process
    // response at all. What the injected clock owns is time the process itself defines.
    private async Task HeartbeatLoopAsync(CancellationToken cancellationToken)
    {
        // Consecutive failed rounds. A failed round is retried on a short backoff (capped at one
        // second, and never later than the regular interval) instead of a full interval. The subscriber
        // rows lapse SubscriberHeartbeatTimeout after the last successful round, and once they have,
        // publishers see no live subscriber and can route live waiters' responses to lost-subscriber
        // recovery. A loop parked in a full-interval delay would leave that window open for up to one
        // interval after the database is back. Same shape as the DB transports' lease-renewal retry.
        var failures = 0;
        // Stopwatch timestamp of the last failure logged at Warning. The retry runs about once a second
        // through an outage, and a Warning per retry would say nothing new: the first failure of a run
        // warns, later ones at most once per heartbeat interval, the rest at Debug.
        long? lastFailureWarningAt = null;
        _subscriberRowsRenewedAt = Stopwatch.GetTimestamp();
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(failures == 0 ? _options.SubscriberHeartbeatInterval : HeartbeatRetryDelay(failures), cancellationToken).ConfigureAwait(false);
                var registrations = SnapshotActiveRegistrations();
                if (registrations.Count == 0)
                {
                    // No rows, so none to lose: the next waiter's is written when it registers.
                    failures = 0;
                    _lapsedHeartbeatCalls = 0;
                    _subscriberRowsRenewedAt = Stopwatch.GetTimestamp();
                }
                else
                {
                    try
                    {
                        await RenewSubscriberRowsAsync(registrations, cancellationToken).ConfigureAwait(false);
                        failures = 0;
                    }
                    catch (Exception) when (cancellationToken.IsCancellationRequested)
                    {
                        // The channel is stopping. Judged by the token: SqlClient reports a
                        // cancelled command as a SqlException.
                        return;
                    }
                    catch (Exception ex)
                    {
                        failures++;
                        // The round still compensates below: SQL Server commits per-batch, MongoDB
                        // bulk-writes unordered, and any provider can fail after some upserts landed —
                        // a registration dropped mid-round may already be resurrected even though the
                        // round as a whole threw. Without the re-check after a failure, exactly those
                        // rows would stay phantom until TTL.
                        //
                        // SafeLog on every log line of this loop: a logging provider that throws would
                        // skip the compensation below and then end the loop in the outer catch, whose
                        // own warning throws too. The subscriber rows of every live waiter would lapse,
                        // and their responses would go to lost-subscriber recovery until the process
                        // restarts.
                        if (failures == 1
                            || lastFailureWarningAt is not { } warnedAt
                            || Stopwatch.GetElapsedTime(warnedAt) >= _options.SubscriberHeartbeatInterval)
                        {
                            lastFailureWarningAt = Stopwatch.GetTimestamp();
                            SafeLog.Try(
                                (Logger: _logger, Error: ex, Provider: _providerName, Failures: failures),
                                static state => state.Logger.LogWarning(
                                    state.Error,
                                    "{Provider} subscriber heartbeat failed ({ConsecutiveFailures} consecutive); retrying for all local waiters.",
                                    state.Provider, state.Failures));
                        }
                        else
                        {
                            SafeLog.Try(
                                (Logger: _logger, Error: ex, Provider: _providerName, Failures: failures),
                                static state => state.Logger.LogDebug(
                                    state.Error,
                                    "{Provider} subscriber heartbeat retry {ConsecutiveFailures} failed; retrying for all local waiters (warnings are limited to one per heartbeat interval).",
                                    state.Provider, state.Failures));
                        }
                    }

                    await DeleteRegistrationsDroppedDuringHeartbeatAsync(registrations, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                // Distinct from the inner catch's message, which reports a failed store upsert
                // that the drop compensation below it still runs. Reaching HERE means the round's
                // own bookkeeping broke — the snapshot, or the compensating deletes — so subscriber
                // rows dropped mid-round stay resurrected and suppress lost-subscriber recovery for
                // their correlation ids until the heartbeat timeout. Different cause, different
                // operator response, so it must not read identically.
                SafeLog.Try(
                    (Logger: _logger, Error: ex, Provider: _providerName),
                    static state => state.Logger.LogWarning(
                        state.Error,
                        "{Provider} subscriber heartbeat round failed outside the store upsert (snapshot or drop compensation); subscriber records dropped during this round may linger until the heartbeat timeout.",
                        state.Provider));
            }
        }
    }

    private TimeSpan HeartbeatRetryDelay(int failures)
    {
        var backoff = AsyncResponseRetry.Backoff(failures, HeartbeatRetryBaseDelay, HeartbeatRetryMaxDelay);
        return backoff < _options.SubscriberHeartbeatInterval ? backoff : _options.SubscriberHeartbeatInterval;
    }

    private static readonly TimeSpan HeartbeatRetryBaseDelay = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan HeartbeatRetryMaxDelay = TimeSpan.FromSeconds(1);

    // What the limit of a heartbeat call is worked out from (HeartbeatCallLimit): how many calls ran
    // into theirs since the last round that renewed every row, and the Stopwatch timestamp at which
    // that round started. Touched only by the heartbeat loop.
    private int _lapsedHeartbeatCalls;
    private long _subscriberRowsRenewedAt;

    /// <summary>Most rows one heartbeat call renews: what SQL Server takes in one statement.</summary>
    private const int HeartbeatBatchSize = 1000;

    /// <summary>
    /// One heartbeat round: renews the subscriber row of every given registration, at most
    /// <see cref="HeartbeatBatchSize"/> of them per store call, each call under a limit of its own
    /// (<see cref="HeartbeatCallLimit"/>).
    /// <para>
    /// On a pooled connection a NAT or a failover silently dropped, a call without one hangs for the
    /// provider's command timeout (30 s on Npgsql and SqlClient, no limit on MongoDB), past the
    /// expiry of the rows it was to renew: publishers in other processes then count no live waiter
    /// here and hand every response to lost-subscriber recovery. The limit is not put on the round,
    /// because a round grows with the number of waiters: a long one would be cut at the same place
    /// every time, and the rows behind that place would never be renewed.
    /// </para>
    /// <para>
    /// For the same reason a call that fails does not end the round. Every round starts with the same
    /// rows, so the ones behind a call that fails every time would lapse although nothing is wrong with
    /// them. The round goes on and then fails with the first failure.
    /// </para>
    /// <para>
    /// And while a call stays silent it is made again beside itself (<see cref="HeartbeatRepeatInterval"/>). Its
    /// connection may be dead, and so may the next one be: with a single attempt per limit, three of them would cost
    /// all rows their lives.
    /// </para>
    /// </summary>
    private async Task RenewSubscriberRowsAsync(List<(string CorrelationId, Guid RegistrationId)> registrations, CancellationToken cancellationToken)
    {
        var startedAt = Stopwatch.GetTimestamp();
        Exception? failure = null;
        for (var offset = 0; offset < registrations.Count; offset += HeartbeatBatchSize)
        {
            var limit = HeartbeatCallLimit(
                _options.SubscriberHeartbeatInterval,
                _options.SubscriberHeartbeatTimeout,
                _lapsedHeartbeatCalls,
                rowsLeft: _options.SubscriberHeartbeatTimeout - Stopwatch.GetElapsedTime(_subscriberRowsRenewedAt));
            var callStartedAt = _storeOutages.Now;
            try
            {
                await RenewBatchAsync(
                    registrations.GetRange(offset, Math.Min(HeartbeatBatchSize, registrations.Count - offset)), limit, cancellationToken).ConfigureAwait(false);
                _storeOutages.Answered(write: true);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                // Whatever the reason: rows that are not renewed lapse, here as in every other process.
                _storeOutages.Failed(callStartedAt, write: true);
                if (ex is NoAnswerException)
                    _lapsedHeartbeatCalls++;
                failure ??= ex;
            }
        }

        if (failure is not null)
            ExceptionDispatchInfo.Throw(failure);

        _lapsedHeartbeatCalls = 0;
        _subscriberRowsRenewedAt = startedAt;
    }

    private Task RenewBatchAsync(List<(string CorrelationId, Guid RegistrationId)> batch, TimeSpan limit, CancellationToken cancellationToken)
    {
        var repeat = HeartbeatRepeatInterval();
        return RepeatBesideAsync(
            StoreAttempt<bool>.Begin(RenewAsync, cancellationToken),
            RenewAsync,
            silence: repeat,
            every: 2 * repeat < LongestHeartbeatRepeatInterval ? 2 * repeat : LongestHeartbeatRepeatInterval,
            LongestHeartbeatRepeatInterval,
            limit,
            $"A {_providerName} subscriber heartbeat",
            cancellationToken,
            // The stop cancels the call, and then waits for its end: applied after the rows have been deleted, it
            // would write them again.
            givenUp: CancellationToken.None);

        async Task<bool> RenewAsync(CancellationToken token)
        {
            await _store.HeartbeatSubscribersAsync(_instanceId, batch, _options.SubscriberHeartbeatTimeout, token).ConfigureAwait(false);
            return true;
        }
    }

    /// <summary>
    /// How long a heartbeat call may be silent before it is made again beside itself: a quarter of what it may take
    /// at first (2.5 s on defaults), and then twice as long each time. The rows still outlast five dead connections in
    /// a row. The pause grows because the call may only be slow, and MongoDB works off every copy it has received, also
    /// when nobody waits for it any more: made again at an even pace, it would ask a primary that is short of time for
    /// four times the work.
    /// </summary>
    private TimeSpan HeartbeatRepeatInterval()
    {
        var quarter = HeartbeatCallLimit(_options.SubscriberHeartbeatInterval, _options.SubscriberHeartbeatTimeout, lapsedCalls: 0, rowsLeft: TimeSpan.Zero) / 4;
        return quarter < MinStoreCallTimeout ? MinStoreCallTimeout
            : quarter < LongestHeartbeatRepeatInterval ? quarter
            : LongestHeartbeatRepeatInterval;
    }

    /// <summary>
    /// The pause grows no further than this, so that a heartbeat which hung through an outage gets through soon after it:
    /// the publishers do not wait for long (<c>StoreOutageWatch.RenewalTime</c>).
    /// </summary>
    private static readonly TimeSpan LongestHeartbeatRepeatInterval = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long one store call of a heartbeat round may take.
    /// <para>
    /// Half of the time between the start of a round and the expiry of the rows the one before it
    /// wrote (10 s on defaults). A call that needs longer could not keep its rows valid anyway: they
    /// are stamped when it starts, and renewed only once the same call of the next round is through,
    /// at least two such calls and one <paramref name="interval"/> later. And after a call that hung,
    /// the retry still has the other half.
    /// </para>
    /// <para>
    /// After a call that ran into it the limit doubles, up to <paramref name="timeout"/> (rows
    /// written by a longer call have expired when it commits), so a call the database needs longer
    /// for gets through in the end. It grows within the time the rows have left
    /// (<paramref name="rowsLeft"/>), less a second for another attempt; once less than that is left
    /// the rows lapse whatever the limit, and only a call that gets through brings them back.
    /// </para>
    /// </summary>
    internal static TimeSpan HeartbeatCallLimit(TimeSpan interval, TimeSpan timeout, int lapsedCalls, TimeSpan rowsLeft)
    {
        var half = (timeout - interval) / 2;
        if (half < MinStoreCallTimeout)
            half = MinStoreCallTimeout;

        var limit = half;
        if (lapsedCalls > 0)
        {
            limit = half * (1 << Math.Min(lapsedCalls, MaxLimitDoublings));
            if (limit > timeout)
                limit = timeout > half ? timeout : half;

            var usable = rowsLeft - MinStoreCallTimeout;
            if (usable >= MinStoreCallTimeout && usable < limit)
                limit = usable;
        }

        // The heartbeat timeout is a persisted TTL and may exceed what a timer accepts.
        return limit < AsyncResponseChannelOptions.MaxTimerBackedTimeout ? limit : AsyncResponseChannelOptions.MaxTimerBackedTimeout;
    }

    /// <summary>
    /// How long the deletes after a round may take together: half of what one of its calls may, so
    /// that a call and a delete that both hang still leave the rows time for the retry.
    /// </summary>
    private TimeSpan HeartbeatCleanupLimit()
    {
        var limit = HeartbeatCallLimit(_options.SubscriberHeartbeatInterval, _options.SubscriberHeartbeatTimeout, lapsedCalls: 0, rowsLeft: TimeSpan.Zero) / 2;
        return limit > MinStoreCallTimeout ? limit : MinStoreCallTimeout;
    }

    /// <summary>
    /// The shortest limit a background loop puts on its store calls: below it, healthy calls on a busy database
    /// would be cut. For the same reason a call that takes as long says that the store does not answer properly.
    /// </summary>
    private static readonly TimeSpan MinStoreCallTimeout = TimeSpan.FromSeconds(1);

    private List<(string CorrelationId, Guid RegistrationId)> SnapshotActiveRegistrations()
    {
        // Full (correlation id, registration id) pairs: the heartbeat UPSERTs the subscriber
        // records, so it needs everything required to re-create one the store's expiry pruning
        // (relational pruner / TTL reaper) has already deleted.
        var registrations = new List<(string CorrelationId, Guid RegistrationId)>();
        foreach (var (correlationId, group) in _subscriptions)
        {
            foreach (var subscription in group.Values)
            {
                if (!subscription.Dropped)
                    registrations.Add((correlationId, subscription.Id));
            }
        }

        return registrations;
    }

    /// <summary>
    /// Closes the heartbeat/cleanup race: a subscription can be dropped (and its subscriber row
    /// deleted) AFTER the snapshot above was taken but BEFORE the round's upsert landed — the
    /// upsert then resurrects the deleted row, and until it ages out past the heartbeat timeout
    /// every publisher counts a live waiter that no longer exists, suppressing lost-subscriber
    /// recovery for the correlation id. Both cleanup paths set <c>Dropped</c> BEFORE issuing
    /// their delete, which makes this post-round re-check airtight: either the drop is visible
    /// here and the compensating delete below lands after the resurrecting upsert, or the drop
    /// happened after this check — and then the cleanup's own delete is ordered after the upsert
    /// and removes the row itself. Best-effort like the cleanup delete: a failed compensation
    /// ages out via the heartbeat timeout.
    /// <para>
    /// One bound (<see cref="HeartbeatCleanupLimit"/>) covers all of the deletes: they run inside
    /// the heartbeat loop, so one that hangs would hold the next round past the expiry of every
    /// live waiter's row. The rows left when it lapses age out the same way.
    /// </para>
    /// </summary>
    private async Task DeleteRegistrationsDroppedDuringHeartbeatAsync(
        List<(string CorrelationId, Guid RegistrationId)> heartbeaten,
        CancellationToken cancellationToken)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        bound.CancelAfter(HeartbeatCleanupLimit());
        foreach (var (correlationId, registrationId) in heartbeaten)
        {
            if (IsRegistrationLive(correlationId, registrationId))
                continue;

            SafeLog.Try(
                (Logger: _logger, Provider: _providerName, RegistrationId: registrationId, CorrelationId: correlationId),
                static state => state.Logger.LogDebug(
                    "Deleting {Provider} subscriber {RegistrationId} for correlationId {CorrelationId}: it was dropped while a heartbeat round was in flight.",
                    state.Provider, state.RegistrationId, state.CorrelationId));
            try
            {
                await _store.DeleteSubscriberAsync(correlationId, registrationId, bound.Token).ConfigureAwait(false);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                // The channel is stopping, and the loop with it.
                return;
            }
            catch (Exception ex)
            {
                SafeLog.Try(
                    (Logger: _logger, Error: ex, Provider: _providerName, Record: _subscriberRecordNoun, CorrelationId: correlationId),
                    static state => state.Logger.LogError(state.Error,
                        "Failed to delete {Provider} subscriber {SubscriberRecord} for correlationId {CorrelationId} after its heartbeat-round drop; it ages out via the heartbeat timeout.",
                        state.Provider, state.Record, state.CorrelationId));
                if (bound.IsCancellationRequested)
                    return;
            }
        }
    }

    private bool IsRegistrationLive(string correlationId, Guid registrationId)
        => _subscriptions.TryGetValue(correlationId, out var group)
           && group.TryGetValue(registrationId, out var subscription)
           && !subscription.Dropped;

    private async Task DispatchLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var scope = await CollectDispatchScopeAsync(cancellationToken).ConfigureAwait(false);
                await DispatchPendingMessagesAsync(scope, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                // The channel is stopping, not a pass failing. Judged by the token: SqlClient
                // reports a cancelled command as a SqlException, which would be logged as a failed
                // pass on every stop that finds a query running.
                return;
            }
            catch (Exception ex)
            {
                // SafeLog: this one loop serves every correlation id of the channel, and a logging
                // provider that throws would end it here for good. Every live waiter would then time
                // out while the publishers' confirmations lapse into lost-subscriber recovery.
                SafeLog.Try(
                    (Logger: _logger, Error: ex, Provider: _providerName),
                    static state => state.Logger.LogWarning(state.Error, "{Provider} response dispatch loop failed; retrying after poll delay.", state.Provider));
                await Task.Delay(CurrentPollInterval(), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Waits for the next dispatch trigger and returns its scope. <c>null</c> means scan every
    /// subscribed correlation id — a full sweep requested explicitly (a null signal) or by the
    /// periodic poll that is the missed-wake / cross-process-delivery safety net. A non-null set
    /// scans only the signaled correlation ids, so a flood of wake signals never forces a scan of
    /// every waiter.
    /// <para>
    /// The poll deadline is ABSOLUTE and judged after either wake source. A fresh <c>Task.Delay</c> per
    /// pass would count only when it wins the race: a steady stream of targeted signals would cancel
    /// every delay, and the full sweep would never run. A response published from another process with
    /// no local signal — every cross-process response on SQL Server, any missed or dropped notification
    /// elsewhere — would sit undelivered for as long as unrelated local traffic continues.
    /// </para>
    /// </summary>
    private protected async Task<HashSet<string>?> CollectDispatchScopeAsync(CancellationToken cancellationToken)
    {
        // Armed on the first pass rather than at construction: the loop starts lazily, and a
        // deadline measured from the constructor would already be overdue by then.
        _pollArmedAt ??= Stopwatch.GetTimestamp();

        var signalled = false;
        var untilPoll = CurrentPollInterval() - Stopwatch.GetElapsedTime(_pollArmedAt.Value);
        var pollDue = untilPoll <= TimeSpan.Zero;
        if (!pollDue)
        {
            // The WhenAny loser is cancelled via the per-iteration linked source: an abandoned
            // WaitToReadAsync would otherwise stay parked in the channel's blocked-reader list until
            // the next signal — one per poll interval, accumulating without bound on an idle channel.
            using var iteration = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var delay = Task.Delay(untilPoll, iteration.Token);
            var signal = _signals.Reader.WaitToReadAsync(iteration.Token).AsTask();
            var completed = await Task.WhenAny(delay, signal).ConfigureAwait(false);
            iteration.Cancel();
            if (completed == signal)
            {
                await signal.ConfigureAwait(false);
                signalled = true;
            }
            else
            {
                // The timer is the authority for its own tick: it may fire a hair before the
                // stopwatch agrees, and that tick must not degrade into an empty pass.
                pollDue = true;
            }
        }

        // A signal does not excuse the poll. Re-read the interval while judging it: a signal from
        // a new waiter is what re-arms SQL Server's tight active cadence, and that waiter's first
        // poll must not wait out the idle interval.
        if (pollDue || Stopwatch.GetElapsedTime(_pollArmedAt.Value) >= CurrentPollInterval())
        {
            _pollArmedAt = Stopwatch.GetTimestamp();

            // The timer sweep costs one store query per subscribed correlation id, so with W
            // waiters an idle channel pays W queries per poll tick. FullSweepInterval bounds that:
            // a tick whose sweep is not yet due scans only what was signalled (possibly nothing).
            // Provider-resolved: a provider whose push wake is off or unavailable has no other
            // cross-process delivery path and must sweep every tick.
            if (CurrentFullSweepInterval() is not { } fullSweepInterval
                || _lastFullSweepAt is not { } lastFullSweepAt
                || Stopwatch.GetElapsedTime(lastFullSweepAt) >= fullSweepInterval
                || IsRequestedSweepRetryDue(lastFullSweepAt))
            {
                // Queued signals stay queued: the sweep covers their correlation ids, and the
                // next pass re-scans them as a cheap targeted scope instead of this pass having
                // to reason about signals written while the sweep was running. A refused signal
                // is covered by this sweep too, and so is a request the breaker left unfinished.
                _lastFullSweepAt = Stopwatch.GetTimestamp();
                _fullSweepServesRequest = Interlocked.Exchange(ref _fullSweepRequested, 0) != 0 || _requestedSweepRetryArmed;
                _requestedSweepRetryArmed = false;
                return null;
            }
        }

        var scope = new HashSet<string>(StringComparer.Ordinal);
        var fullSweep = false;
        for (var read = 0; read < MaxSignalsPerPass && _signals.Reader.TryRead(out var correlationId); read++)
        {
            if (string.IsNullOrEmpty(correlationId))
                fullSweep = true;
            else
                scope.Add(correlationId);
        }

        // Judged after the drain: a signal refused while the channel was full named an id that
        // is in none of the entries just read, so only a full sweep is sure to cover it.
        if (Interlocked.Exchange(ref _fullSweepRequested, 0) != 0)
            fullSweep = true;

        if (fullSweep || (signalled && scope.Count == 0))
        {
            // A signal-driven full sweep does the timer sweep's work; stamping it defers the next
            // timer sweep by a full interval instead of re-scanning everything twice in a row.
            _lastFullSweepAt = Stopwatch.GetTimestamp();
            _fullSweepServesRequest = true;
            _requestedSweepRetryArmed = false;
            return null;
        }

        return scope.Count == 0 ? EmptyDispatchScope : scope;
    }

    /// <summary>
    /// Whether a requested full sweep the outage breaker cut short is due again: at the wake-down
    /// floor (<see cref="WakeDownFullSweepInterval"/>) after it, never sooner.
    /// <para>
    /// A requested sweep carries work nothing else will come back for: the signals a full channel
    /// refused, the consumed wakes of a targeted pass the breaker stopped, the notifications published
    /// while no push wake was up. Left to the regular throttle (5 s by default while the push wake is
    /// up, the publisher's whole confirmation budget), the responses of its unvisited ids would be
    /// claimed for lost-subscriber recovery under live waiters. Requested again outright, it would make
    /// the next poll tick sweep in full, and every tick after it while the outage lasts: up to 8
    /// connection attempts per 250 ms tick, past both sweep throttles, on a database that is down or
    /// out of connections. The floor is the cadence the channel already sweeps at whenever its push
    /// wake is down; a sweep that trips again is retried at it again, and one that does not trip ends
    /// the retry.
    /// </para>
    /// </summary>
    private bool IsRequestedSweepRetryDue(long lastFullSweepAt)
        => _requestedSweepRetryArmed
           && WakeDownFullSweepInterval() is { } floor
           && Stopwatch.GetElapsedTime(lastFullSweepAt) >= floor;

    /// <summary>Returned for a poll tick whose full sweep is not yet due: scan nothing. Never mutated.</summary>
    private static readonly HashSet<string> EmptyDispatchScope = [];

    /// <summary>
    /// Most signals one pass folds into its scope. The channel holds this many, so a pass still
    /// takes everything that was queued when it started; the bound only stops it from chasing
    /// writers that refill the channel as fast as it drains, which would keep the dispatch — and
    /// the poll deadline behind it — waiting on the drain.
    /// </summary>
    private const int MaxSignalsPerPass = 1024;

    // Stopwatch timestamps, not wall-clock stamps: both are interval deadlines, and a system
    // clock stepping backwards must not postpone a sweep. Touched only by the dispatch loop.
    private long? _pollArmedAt;
    private long? _lastFullSweepAt;

    // Whether the full sweep CollectDispatchScopeAsync last returned serves a request (a null
    // signal, _fullSweepRequested, or the retry below) rather than only the timer; and whether a
    // requested sweep the breaker cut short is waiting for its retry (IsRequestedSweepRetryDue).
    // Touched only by the dispatch loop.
    private bool _fullSweepServesRequest;
    private bool _requestedSweepRetryArmed;

    private protected async Task DispatchPendingMessagesAsync(HashSet<string>? scope, CancellationToken cancellationToken)
    {
        // Per-correlation isolation: each id is dispatched on its own. Otherwise one id's failure (a
        // transient fault, a poisoned row) would abort the pass at the same place every time, and every
        // id enumerated after it would lose its delivery until the failing waiter goes away. The pass
        // still reports a failure afterwards, so the loop logs it and backs off.
        //
        // Isolation must not turn an outage into one failing store call per waiter per pass, though:
        // SweepFailures trips a breaker once the first ids of a pass all failed transiently (the store
        // is down, not one id poisoned), the rest of the pass is left to the next one, and the reported
        // exception carries only the first few failures.
        if (scope is not null)
        {
            // The not-yet-due poll tick: nothing to scan, and nothing to allocate for it.
            if (scope.Count == 0)
                return;

            // A publish signals exactly one correlation id, so a targeted scan must cost O(scope), not
            // O(live waiters): a walk over the whole registry would make publishing quadratic under
            // load. That one id is dispatched directly: this runs on every publish and registration.
            if (scope.Count == 1)
            {
                foreach (var correlationId in scope)
                    await DispatchSignalledAsync(correlationId, cancellationToken).ConfigureAwait(false);
                return;
            }

            // A burst of wakes runs side by side, like the full sweep below. Where a push wake
            // carries delivery this pass IS cross-process delivery, and one id after another it
            // would take ids × round trip: at a few hundred responses a second that can outlast
            // the publishers' delivery-confirmation budget, and the responses at its end are then
            // claimed for lost-subscriber recovery under live waiters.
            var failures = new SweepFailures();
            var reached = await DispatchConcurrentlyAsync(SubscribedGroups(scope), failures, cancellationToken).ConfigureAwait(false);
            if (failures.Tripped)
            {
                // These ids' signals are consumed: only a full sweep is sure to come back for the
                // ones this pass skipped.
                Interlocked.Exchange(ref _fullSweepRequested, 1);
            }
            else
                RescanTransientlyFailed(failures, cancellationToken);
            failures.ThrowIfAny(_providerName, notAttempted: Math.Max(0, scope.Count - reached));
            return;
        }

        // The full sweep costs at least one store query per subscribed correlation id. Walked
        // sequentially it would take waiters × round trip, and past the publisher's
        // delivery-confirmation budget every response only this sweep delivers (every cross-process
        // response on SQL Server; a lost wake elsewhere) would be claimed for lost-subscriber recovery
        // under its live waiter. So its ids run side by side.
        var startedAt = Stopwatch.GetTimestamp();
        var servesRequest = _fullSweepServesRequest;
        _fullSweepServesRequest = false;
        var sweepFailures = new SweepFailures();
        var visited = await DispatchConcurrentlyAsync(_subscriptions, sweepFailures, cancellationToken).ConfigureAwait(false);

        // An idle channel keeps ticking over an empty map, so only sweeps that visited a waiter count.
        // One with any failure, tripped or not, measured the failure (a connect or server-selection
        // timeout per failed id) and not the sweep: recorded, it would advise an operator in a database
        // outage to reduce the number of waiters.
        if (visited > 0 && !sweepFailures.HasFailures)
            ReportFullSweep(Stopwatch.GetElapsedTime(startedAt), visited);
        if (sweepFailures.Tripped)
        {
            // The ids this sweep did not reach: a timer sweep's wait for the next one, but a
            // requested sweep's are retried at the wake-down floor (IsRequestedSweepRetryDue).
            if (servesRequest)
                _requestedSweepRetryArmed = true;
        }
        else
            RescanTransientlyFailed(sweepFailures, cancellationToken);
        sweepFailures.ThrowIfAny(_providerName, notAttempted: sweepFailures.Tripped ? Math.Max(0, _subscriptions.Count - visited) : 0);
    }

    /// <summary>The targeted pass of a single signalled id: its failure is the pass's failure, and a transient one is rescanned.</summary>
    private async Task DispatchSignalledAsync(string correlationId, CancellationToken cancellationToken)
    {
        if (!_subscriptions.TryGetValue(correlationId, out var group))
            return;

        var (_, failure) = await TryDispatchPendingCorrelationAsync(correlationId, group, cancellationToken).ConfigureAwait(false);
        if (failure is null)
            return;

        if (DbChannelStore.IsTransient(failure))
            ScheduleFailureRescan(correlationId, cancellationToken);
        ExceptionDispatchInfo.Capture(failure).Throw();
    }

    /// <summary>The scope's ids this process holds a waiter for; the rest have nothing to scan.</summary>
    private IEnumerable<KeyValuePair<string, ConcurrentDictionary<Guid, IDbSubscription>>> SubscribedGroups(HashSet<string> scope)
    {
        foreach (var correlationId in scope)
        {
            if (_subscriptions.TryGetValue(correlationId, out var group))
                yield return new KeyValuePair<string, ConcurrentDictionary<Guid, IDbSubscription>>(correlationId, group);
        }
    }

    /// <summary>
    /// Dispatches the given correlation ids, at most <see cref="FullSweepParallelism"/> at a time,
    /// recording each outcome in <paramref name="failures"/>; once its breaker trips no further id
    /// is started. Returns how many ids queried the store.
    /// <para>
    /// Distinct ids share no scan state (each group owns its cursor, the seen sets lock, admission
    /// is non-blocking) and each id's own executor keeps its delivery order, so a bounded number
    /// can run side by side.
    /// </para>
    /// </summary>
    private async Task<int> DispatchConcurrentlyAsync(
        IEnumerable<KeyValuePair<string, ConcurrentDictionary<Guid, IDbSubscription>>> groups,
        SweepFailures failures,
        CancellationToken cancellationToken)
    {
        var visited = 0;
        // The breaker stops only the scheduling of further ids; the ids already in flight finish
        // on the loop's own token.
        using var breaker = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        try
        {
            await Parallel.ForEachAsync(
                groups,
                new ParallelOptions { MaxDegreeOfParallelism = FullSweepParallelism, CancellationToken = breaker.Token },
                async (entry, _) =>
                {
                    // Judged per id as well as through the token: a worker that took its next id
                    // just as the breaker tripped leaves it alone.
                    if (failures.Tripped)
                        return;
                    var (queried, failure) = await TryDispatchPendingCorrelationAsync(entry.Key, entry.Value, cancellationToken).ConfigureAwait(false);
                    // Every subscription dropped (waiters mid-cleanup): nothing was asked of the store,
                    // so the outcome says nothing about it. Such an id settles at once while failing
                    // ones wait out a connect timeout. Counted as a success, it would land early in the
                    // first wave and keep the breaker from ever tripping during the outage it exists
                    // for.
                    if (!queried)
                        return;
                    Interlocked.Increment(ref visited);
                    if (failures.Record(entry.Key, failure))
                        breaker.Cancel();
                }).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (failures.Tripped && !cancellationToken.IsCancellationRequested)
        {
            // Tripped: the unvisited ids wait for a later pass, reported by the caller.
        }

        return Volatile.Read(ref visited);
    }

    /// <summary>
    /// One correlation id's pass; returns its failure instead of throwing it (cancellation of the
    /// loop still propagates), and whether it queried the store at all — <c>false</c> when every
    /// subscription of the id is already dropped.
    /// </summary>
    private async Task<(bool Queried, Exception? Failure)> TryDispatchPendingCorrelationAsync(
        string correlationId,
        ConcurrentDictionary<Guid, IDbSubscription> group,
        CancellationToken cancellationToken)
    {
        var startedAt = _storeOutages.Now;
        try
        {
            var queried = await DispatchPendingCorrelationAsync(correlationId, group, cancellationToken).ConfigureAwait(false);
            if (queried)
                _storeOutages.Answered();
            return (queried, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            if (DbChannelStore.IsTransient(ex))
                _storeOutages.Failed(startedAt);
            return (true, ex);
        }
    }

    /// <summary>
    /// Schedules a rescan of every id whose pass failed transiently in a pass the breaker did not trip.
    /// That pass consumed the id's wake — a NOTIFY, a change event, a local publish — so nothing else
    /// comes back for it before the next full sweep. With the push wake up that is
    /// <c>FullSweepInterval</c> away (5 s by default, the publisher's whole confirmation budget), and a
    /// response behind one dead pooled connection after a failover would be claimed for lost-subscriber
    /// recovery under its live waiter. A tripped pass is covered by the full sweep it requests; a
    /// non-transient failure (a poisoned row) would only fail again.
    /// </summary>
    private void RescanTransientlyFailed(SweepFailures failures, CancellationToken cancellationToken)
    {
        foreach (var correlationId in failures.TransientlyFailedIds)
            ScheduleFailureRescan(correlationId, cancellationToken);
    }

    /// <summary>
    /// The per-correlation outcomes of one dispatch pass: reported as one exception once the pass
    /// is over, and a breaker that trips when the first <see cref="FullSweepParallelism"/> ids to
    /// settle all failed with a transient store fault.
    /// <para>
    /// With every id dispatched on its own, a database outage would cost one failing store call (a
    /// connection attempt, up to its timeout) per subscribed correlation id per pass, and one exception
    /// per id in the Warning the loop logs: megabytes of stack traces every poll tick at 1,000 waiters.
    /// A first wave in which every id failed transiently says the store is down, not that one id is
    /// poisoned: the rest of the pass is skipped, and only the first <see cref="MaxReportedFailures"/>
    /// failures travel with the exception. A poisoned id or a non-transient fault never trips it, so
    /// the isolation still holds for those.
    /// </para>
    /// </summary>
    private sealed class SweepFailures
    {
        private readonly List<Exception> _reported = [];
        private int _count;
        private int _settled;
        private int _leadingTransientFailures;
        private volatile bool _tripped;
        private List<string>? _transientlyFailed;

        public bool Tripped => _tripped;

        /// <summary>Whether any settled id failed, tripped or not.</summary>
        public bool HasFailures
        {
            get { lock (_reported) return _count > 0; }
        }

        /// <summary>The ids whose pass failed with a transient store fault; read once the pass is over.</summary>
        public IReadOnlyList<string> TransientlyFailedIds
        {
            get { lock (_reported) return _transientlyFailed?.ToArray() ?? []; }
        }

        /// <summary>
        /// Records one settled id that queried the store (<c>null</c> = dispatched); <c>true</c>
        /// when this outcome tripped the breaker.
        /// </summary>
        public bool Record(string correlationId, Exception? failure)
        {
            // One lock for the settle order AND the trip decision: no id can settle between the
            // wave's last failure and the trip, so an id that starts after it sees Tripped, and at
            // most one id per other worker is still in flight when it trips.
            lock (_reported)
            {
                // Settle order, not start order: the breaker judges the first ids to come back.
                var order = ++_settled;
                if (failure is null)
                    return false;

                _count++;
                if (_reported.Count < MaxReportedFailures)
                    _reported.Add(failure);

                var transient = DbChannelStore.IsTransient(failure);
                if (transient)
                    (_transientlyFailed ??= []).Add(correlationId);

                // Reaching the wave size counts only transient failures among the first ids to
                // settle, so it means every one of them failed transiently — a success or a
                // non-transient failure in that wave leaves the count short for good.
                if (_tripped
                    || order > FullSweepParallelism
                    || !transient
                    || ++_leadingTransientFailures < FullSweepParallelism)
                {
                    return false;
                }

                _tripped = true;
                return true;
            }
        }

        public void ThrowIfAny(string providerName, int notAttempted)
        {
            lock (_reported)
            {
                if (_count == 0)
                    return;
                if (_count == 1 && !_tripped)
                    ExceptionDispatchInfo.Capture(_reported[0]).Throw();

                var attached = _count > _reported.Count
                    ? $" (the first {_reported.Count} attached, and {_count - _reported.Count} more)"
                    : string.Empty;
                var rest = Tripped
                    ? $"; the first {FullSweepParallelism} to settle all failed transiently, so the store looks unavailable and the remaining {notAttempted} were left to a later pass"
                    : "; every other id was still dispatched";
                throw new AggregateException($"The {providerName} dispatch pass failed for {_count} correlation ids{attached}{rest}.", _reported);
            }
        }
    }

    /// <summary>Most per-correlation failures one pass's exception carries; the message counts the rest.</summary>
    private const int MaxReportedFailures = 3;

    /// <summary>Most correlation ids one dispatch pass, targeted or full, runs concurrently (each holds one store connection while it runs).</summary>
    private const int FullSweepParallelism = 8;

    private static readonly Histogram<double> FullSweepDuration = AsyncResponseDiagnostics.Meter.CreateHistogram<double>(
        "asyncresponse.channel.sweep.duration",
        unit: "s",
        description: "Duration of one database-channel full dispatch sweep over every subscribed correlation id. A sweep approaching DeliveryConfirmationTimeout lets cross-process responses be claimed for lost-subscriber recovery under live waiters.");

    // Stopwatch timestamp of the last slow-sweep warning; touched only by the dispatch loop.
    private long? _lastSlowSweepWarningAt;

    private void ReportFullSweep(TimeSpan duration, int correlationIds)
    {
        // Through the guarded recorder: a metrics listener that throws must not end the dispatch
        // loop this sweep belongs to.
        AsyncResponseDiagnostics.Record(FullSweepDuration, duration.TotalSeconds, new KeyValuePair<string, object?>("channel", _activityTag));

        // Half the confirmation budget: past it, a response the sweep reaches last is claimed for
        // recovery before its waiter is handed it. Rate-limited — a persistently slow sweep runs
        // every poll tick on SQL Server, and one line a minute says as much as one per tick.
        if (duration <= _options.DeliveryConfirmationTimeout / 2
            || (_lastSlowSweepWarningAt is { } lastWarning && Stopwatch.GetElapsedTime(lastWarning) < SlowSweepWarningInterval))
        {
            return;
        }

        _lastSlowSweepWarningAt = Stopwatch.GetTimestamp();
        SafeLog.Try(
            (Logger: _logger, Provider: _providerName, Count: correlationIds, Duration: duration, Budget: _options.DeliveryConfirmationTimeout),
            static state => state.Logger.LogWarning(
                "{Provider} full dispatch sweep over {CorrelationIdCount} correlation ids took {Duration}, more than half the {DeliveryConfirmationTimeout} delivery-confirmation timeout. " +
                "Cross-process responses only the sweep delivers can be claimed for lost-subscriber recovery under live waiters; reduce the number of concurrent waiters per process or raise DeliveryConfirmationTimeout.",
                state.Provider, state.Count, state.Duration, state.Budget));
    }

    private static readonly TimeSpan SlowSweepWarningInterval = TimeSpan.FromMinutes(1);

    // The group owns its scan progress: removing the last subscription also makes the cursor
    // collectible, without another per-correlation registry or a cleanup race on reused ids.
    private readonly ConditionalWeakTable<ConcurrentDictionary<Guid, IDbSubscription>, DispatchScan> _dispatchScans = new();
    private const int MaxForwardPagesPerPass = 16;
    private static readonly Guid LastMessageId = new("ffffffff-ffff-ffff-ffff-ffffffffffff");

    private sealed class MessageCursor
    {
        public DateTimeOffset? CreatedAtUtc;
        public Guid? Id;
        public void Advance(DbChannelMessage message) { CreatedAtUtc = message.CreatedAtUtc; Id = message.Id; }
    }

    // Cursor positions compared by creation time only: the stores order ids by their own binary
    // rules, which Guid.CompareTo does not reproduce, so within one tick all that is knowable is
    // whether the last row read is a different one.
    private static bool IsBehind(MessageCursor cursor, MessageCursor reference)
        => cursor.CreatedAtUtc is { } at && reference.CreatedAtUtc is { } referenceAt && at < referenceAt;

    private static bool IsAhead(MessageCursor cursor, MessageCursor reference)
        => cursor.CreatedAtUtc is { } at
           && (reference.CreatedAtUtc is not { } referenceAt || at > referenceAt || (at == referenceAt && cursor.Id != reference.Id));

    private sealed class DispatchScan
    {
        public HashSet<Guid> Registrations = [];
        public MessageCursor Forward = new();
        public bool ForwardCaughtUp;
        // Stopwatch timestamp of the last pass whose forward read moved past every row seen
        // before it, or whose lookback revisit the executor refused — what opens the late-commit
        // lookback window (see LateCommitLookback).
        public long? ForwardAdvancedAt;
        // Stopwatch timestamp of the last pass that revisited the whole lookback window: at most
        // one per poll interval (capped at the lookback) does (see LookbackRescanDelay).
        public long? WindowRevisitedAt;
        public MessageCursor? Reconciliation;
        public DateTimeOffset? ReconciliationEndUtc;
        public Guid? ReconciliationEndId;
        // Stopwatch timestamp the reconciliation interval runs from: a pure interval over
        // commits that land in real time, so a wall clock stepping back must not postpone it and
        // a virtual clock nobody advances must not suspend it.
        public long ReconciledAt = Stopwatch.GetTimestamp();
        // Set by a work item whose delivery failed; RewindToUtcTicks says how far back the next
        // pass must start for it (MaxValue: not known, start over).
        public int RewindRequested;
        public long RewindToUtcTicks = long.MaxValue;
        // Reads of this id that ran into their time limit since the last pass whose reads all
        // answered in time (see LateReadLimit).
        public int LapsedReads;
        // The page reads that a pass stopped waiting for and that may still answer (see LateRead): of the
        // id's new rows, and of its retained history.
        public LateRead? LateRead;
        public LateRead? LateHistory;
        // Ids this scan admitted to the executor whose work item has not finished yet. Rows are marked
        // seen only when their work item runs, so without this the lookback window, the last-tick
        // revisit and reconciliation would admit a row that is still waiting in the executor once more
        // on every pass: behind a slow Until predicate, duplicates that take executor slots ahead of
        // new rows. Dropped (never cleared) on a reset: a new registration set must re-admit what the
        // old one queued, since a queued item delivers only to the subscriptions it captured; each item
        // removes itself from the set it was added to. Created by the first admission: a scan is built
        // and reset once per correlation id's lifecycle, and most admit a row or two.
        public ConcurrentDictionary<Guid, byte>? Queued;

        /// <summary>Gives up the page read of the new rows that is still under way, if there is one.</summary>
        public void DropLateRead()
        {
            LateRead?.Drop();
            LateRead = null;
        }

        /// <summary>The same for the page of history.</summary>
        public void DropLateHistory()
        {
            LateHistory?.Drop();
            LateHistory = null;
        }

        /// <summary>
        /// Asks the next pass to read again from the row created at <paramref name="createdAtUtc"/>;
        /// of several requests the earliest row decides.
        /// </summary>
        public void RequestRewind(DateTimeOffset createdAtUtc)
        {
            // The position before the flag, so that a pass which sees the flag finds the position.
            var ticks = createdAtUtc.UtcTicks;
            for (var earliest = Volatile.Read(ref RewindToUtcTicks); ticks < earliest; earliest = Volatile.Read(ref RewindToUtcTicks))
            {
                if (Interlocked.CompareExchange(ref RewindToUtcTicks, ticks, earliest) == earliest)
                    break;
            }

            Interlocked.Exchange(ref RewindRequested, 1);
        }
    }

    /// <summary>
    /// How far behind its last row a caught-up forward read looks while the cursor is fresh:
    /// half the delivery-confirmation budget, at most two seconds.
    /// <para>
    /// A row's <c>created_at</c> is stamped when its INSERT runs, not when it commits. A response whose
    /// insert was stamped before a row this scan already read, but whose transaction committed after
    /// that read, lands BEHIND the cursor, where no forward read sees it again — only history
    /// reconciliation, which runs one page per pass a whole interval after the last one (5 s by
    /// default, the same as the publisher's confirmation budget). Left to that, its publisher in
    /// another process would win the recovery claim first: the lost-subscriber callback would run under
    /// a live waiter, and reconciliation would lose the delivery claim and drop the row. A commit
    /// slower than this window from its stamp still waits for reconciliation.
    /// </para>
    /// </summary>
    private TimeSpan LateCommitLookback()
    {
        var half = _options.DeliveryConfirmationTimeout / 2;
        return half < MaxLateCommitLookback ? half : MaxLateCommitLookback;
    }

    private static readonly TimeSpan MaxLateCommitLookback = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long until a pass may revisit the whole lookback window again, the last full revisit having
    /// run <paramref name="sinceRevisit"/> ago; <c>null</c> when this pass may. The throttle is the
    /// poll interval, but never longer than the lookback: the window is open for only twice the
    /// lookback. A poll interval of a few seconds (allowed, and unrelated to the confirmation budget
    /// the lookback derives from) would put a throttled late commit's rescan past its close, and leave
    /// the commit to history reconciliation while its publisher's confirmation lapses into
    /// lost-subscriber recovery under a live waiter. The rescan is due when the throttle ends, not a
    /// whole interval after the throttled pass.
    /// </summary>
    internal static TimeSpan? LookbackRescanDelay(TimeSpan pollInterval, TimeSpan lookback, TimeSpan sinceRevisit)
    {
        var throttle = pollInterval < lookback ? pollInterval : lookback;
        return sinceRevisit < throttle ? throttle - sinceRevisit : null;
    }

    /// <summary>
    /// One correlation id's pass; <c>false</c> when the store was not queried: no subscription of the id is
    /// live, or the page it needs is being read already.
    /// </summary>
    private async Task<bool> DispatchPendingCorrelationAsync(
        string correlationId,
        ConcurrentDictionary<Guid, IDbSubscription> group,
        CancellationToken cancellationToken)
    {
        // The oldest watermark is folded into the pass that builds the list: this runs per correlation
        // id on every sweep tick AND on every publish's targeted scan, so a separate LINQ Min() would
        // add an enumerator allocation and a delegate call per element to the dispatch hot path, over a
        // list this loop has in hand anyway.
        var subscriptions = new List<IDbSubscription>(group.Count);
        var oldestStartedAtUtc = DateTimeOffset.MaxValue;
        foreach (var subscription in group.Values)
        {
            if (subscription.Dropped)
                continue;

            subscriptions.Add(subscription);
            if (subscription.StartedAtUtc < oldestStartedAtUtc)
                oldestStartedAtUtc = subscription.StartedAtUtc;
        }
        if (subscriptions.Count == 0)
            return false;

        var since = oldestStartedAtUtc.AddSeconds(-1);
        // Seen entries age out on the real monotonic clock (see MarkSeen), a little past the
        // server-side retention they stand in for.
        var seenMaxAge = _options.MessageRetention + TimeSpan.FromMinutes(1);
        foreach (var subscription in subscriptions)
            subscription.PruneSeen(seenMaxAge);

        var scan = _dispatchScans.GetOrCreateValue(group);
        // Only a registration the scan has not served yet moves it back. One that left changes nothing
        // for the others: every row behind the cursor was admitted with them among its recipients.
        long? joinedFrom = null;
        foreach (var subscription in subscriptions)
        {
            if (!scan.Registrations.Contains(subscription.Id))
                joinedFrom = Math.Min(joinedFrom ?? long.MaxValue, subscription.StartedAtUtc.AddSeconds(-1).UtcTicks);
        }

        // Taken in any case: a pending rewind left behind by a pass that goes back for a new
        // registration would send the next pass back a second time.
        var rewindRequested = Interlocked.Exchange(ref scan.RewindRequested, 0) != 0;
        var rewindTo = rewindRequested ? Interlocked.Exchange(ref scan.RewindToUtcTicks, long.MaxValue) : long.MaxValue;
        if (rewindRequested && rewindTo == long.MaxValue)
        {
            // How far back is not known: start over.
            scan.DropLateRead();
            scan.DropLateHistory();
            scan.Forward = new MessageCursor();
            scan.ForwardCaughtUp = false;
            scan.ForwardAdvancedAt = null;
            scan.WindowRevisitedAt = null;
            scan.Reconciliation = null;
            scan.ReconciledAt = Stopwatch.GetTimestamp();
        }

        if (joinedFrom is { } joined)
        {
            // A new waiter can be given rows from one second before its own start on
            // (IsWithinWatermark), so the scan goes back that far. From the start of the history it
            // would read up to MessageRetention of rows nobody can be given, ahead of every new row of
            // the id.
            rewindTo = Math.Min(rewindTo, joined);
            scan.Registrations = [.. subscriptions.Select(static subscription => subscription.Id)];
            // What is queued goes to the waiters it was queued for, so it is admitted again for this one.
            scan.Queued = null;
            // Rows read before it registered may have been taken by an earlier waiter since, and an
            // open row in that answer would hand the new one a consumed response.
            scan.DropLateRead();
            scan.DropLateHistory();
        }

        if (rewindTo != long.MaxValue)
        {
            // Back to just before the earliest row in question: the first a new waiter can be given, or
            // one whose delivery failed. A millisecond, the coarsest precision a provider stores its
            // instants with: anything finer could be rounded onto the row itself and leave it behind the
            // cursor. Rows read again are screened by the seen and queued sets.
            var before = new DateTimeOffset(Math.Max(0, rewindTo - TimeSpan.TicksPerMillisecond), TimeSpan.Zero);
            if (scan.Forward.CreatedAtUtc > before)
            {
                scan.Forward = new MessageCursor { CreatedAtUtc = before, Id = LastMessageId };
                scan.ForwardCaughtUp = false;
                scan.DropLateRead(); // It reads a later page.
            }
        }

        // The page this pass would start with is still being read. Its reader signals the id when that is over.
        if (scan.LateRead is { IsOver: false })
            return false;

        // Normal polls and targeted signals continue after the last admitted page.
        // A snapshot, not the live cursor: a walk that continues from an earlier pass advances
        // the cursor object in place, and this pass must still see where it started.
        var previousForward = new MessageCursor { CreatedAtUtc = scan.Forward.CreatedAtUtc, Id = scan.Forward.Id };
        if (scan.ForwardCaughtUp && scan.Forward.CreatedAtUtc is { } lastTick && lastTick > DateTimeOffset.MinValue)
        {
            // A database clock tick can contain several random ids. A newly committed message in the
            // LAST tick must not wait for history reconciliation merely because its id sorts before the
            // previous message. Revisit that tick, not the entire history. The provider may truncate
            // the sub-tick timestamp to milliseconds/microseconds; the maximum id excludes rows at that
            // preceding, truncated timestamp.
            //
            // While the cursor is fresh, revisit a whole lookback window behind it instead: a late
            // commit stamped inside it becomes visible within the window's length of the read that
            // moved the cursor past it. The box stays open for TWICE the window, since the wake for
            // such a commit lands only after the commit itself; after that, idle polls fall back to the
            // single last tick, so they stay cheap. Re-read rows are screened before admission:
            // processed ones by the seen sets, admitted ones still waiting in the executor by the
            // scan's queued set, so none is enqueued twice.
            //
            // The whole window is revisited at most once per poll interval — and at least once per
            // lookback (see LookbackRescanDelay). Every publish and every wake signals a pass, and a
            // steady stream keeps the window open. Re-read on each pass, an id that receives R
            // responses a second (an Until progress stream) would read about 2R rows per pass, so 2R²
            // per second, envelopes included for rows still queued. A pass inside the throttle revisits
            // the last tick only and schedules a rescan of the id for when the throttle is over, so a
            // late commit whose own wake was the last signal is still found while the window is open.
            var lookback = LateCommitLookback();
            var revisitWindow = false;
            if (scan.ForwardAdvancedAt is { } advancedAt
                && Stopwatch.GetElapsedTime(advancedAt) < lookback + lookback
                && lastTick - DateTimeOffset.MinValue > lookback)
            {
                if (scan.WindowRevisitedAt is { } revisitedAt
                    && LookbackRescanDelay(CurrentPollInterval(), lookback, Stopwatch.GetElapsedTime(revisitedAt)) is { } rescanIn)
                    ScheduleLookbackRescan(correlationId, rescanIn, cancellationToken);
                else
                {
                    scan.WindowRevisitedAt = Stopwatch.GetTimestamp();
                    revisitWindow = true;
                }
            }
            var revisitFrom = revisitWindow ? lastTick - lookback : lastTick.AddTicks(-1);
            scan.Forward = new MessageCursor { CreatedAtUtc = revisitFrom, Id = LastMessageId };
        }
        scan.ForwardCaughtUp = false;
        var forwardReadAny = false;
        var readingSince = Stopwatch.GetTimestamp();
        for (var page = 0; page < MaxForwardPagesPerPass; page++)
        {
            var (more, admitted, _) = await DispatchPageAsync(scan.Forward).ConfigureAwait(false);
            if (!admitted)
            {
                // A refused page inside the revisit window: put the cursor back where this pass found
                // it, caught up, as if the revisit had not run. Left at the window's start, every
                // rescan would re-read the whole window from there, open or not, and re-offer the same
                // rows to the executor that has just refused them. The refused rows lie behind the
                // restored cursor, where only a revisit of the window finds them, so the refusal keeps
                // the window open. Otherwise it would age out behind an executor that stays full for
                // longer than twice the lookback, and leave a refused late row to reconciliation.
                // Re-reads are screened by the seen and queued sets.
                if (IsBehind(scan.Forward, previousForward))
                {
                    scan.Forward = previousForward;
                    scan.ForwardCaughtUp = true;
                    scan.ForwardAdvancedAt = Stopwatch.GetTimestamp();
                }
                ReadsAnsweredInTime();
                return true;
            }
            if (!more)
            {
                scan.ForwardCaughtUp = true;
                break;
            }
            if (page == MaxForwardPagesPerPass - 1)
                ScheduleBackpressureRescan(correlationId, cancellationToken);
            else if (Stopwatch.GetElapsedTime(readingSince) >= DispatchReadLimit(_options.DeliveryConfirmationTimeout, lapsedReads: 0))
            {
                // Many pages of a slow database take as long as one that does not answer. The other ids have
                // their turn, and this one comes back for the rest.
                SignalDispatcher(correlationId);
                break;
            }
        }
        // Expired/pruned tail, or a lookback revisit that ended inside the range already read: do
        // not walk backward on idle polls.
        if (!forwardReadAny || IsBehind(scan.Forward, previousForward))
            scan.Forward = previousForward;
        else if (IsAhead(scan.Forward, previousForward))
            scan.ForwardAdvancedAt = Stopwatch.GetTimestamp();

        // Creation keys are NOT commit order: a transaction can become visible behind the
        // cursor, even with the same timestamp and a lower id, and another process may already
        // have acknowledged it. Reconcile retained history periodically, one page per pass.
        // Both unacked and acked rows participate; filtering acked rows would break fan-out.
        if (scan.Reconciliation is null
            && Stopwatch.GetElapsedTime(scan.ReconciledAt) >= CurrentReconciliationInterval()
            && scan.Forward.Id is not null)
        {
            scan.Reconciliation = new MessageCursor();
            scan.ReconciliationEndUtc = scan.Forward.CreatedAtUtc;
            scan.ReconciliationEndId = scan.Forward.Id;
        }
        // A page of history that is still on its way holds up nothing else of the id.
        if (scan.Reconciliation is { } reconciliation && scan.LateHistory is not { IsOver: false })
        {
            var (more, admitted, reachedEnd) = await DispatchPageAsync(reconciliation, reconcile: true).ConfigureAwait(false);
            if (admitted && (!more || reachedEnd))
            {
                scan.Reconciliation = null;
                scan.ReconciledAt = Stopwatch.GetTimestamp();
            }
            else
                ScheduleBackpressureRescan(correlationId, cancellationToken);
        }

        ReadsAnsweredInTime();
        return true;

        void ReadsAnsweredInTime()
        {
            // Not while a page of history has yet to answer: one that needs longer than its limit is given more
            // time from one attempt to the next, however quick the reads of new rows are.
            if (scan.LateHistory is null)
                scan.LapsedReads = 0;
        }

        async Task<(bool More, bool Admitted, bool ReachedEnd)> DispatchPageAsync(MessageCursor cursor, bool reconcile = false)
        {
            var request = new PageRequest(since, _options.PendingMessageBatchSize, cursor.CreatedAtUtc, cursor.Id);
            var (messages, late) = await ReadPageAsync(correlationId, scan, request, history: reconcile, subscriptions, cancellationToken).ConfigureAwait(false);

            List<DbChannelMessage>? eligible = null;
            foreach (var message in messages)
            {
                // The store was asked for ONE exact correlation id, but "exact" is the database's
                // opinion: under a case-insensitive (or accent-insensitive) collation it answers a
                // query for "FOO" with the rows of "foo" as well. Delivering those would hand one
                // waiter another waiter's response, so the id is re-checked ordinally here, where the
                // library's own comparison rules apply. The SQL channels refuse such a column at first
                // use; for a MongoDB collection with such a default collation there is only a warning.
                if (!string.Equals(message.CorrelationId, correlationId, StringComparison.Ordinal))
                {
                    // SafeLog: a logging provider that throws must not fail the whole page, on every pass.
                    SafeLog.Try(
                        (Logger: _logger, Provider: _providerName, Returned: DiagnosticText.EscapedExcerpt(message.CorrelationId, AsyncResponseChannelOptions.MaxCorrelationIdLength), Requested: correlationId),
                        static state => state.Logger.LogError(
                            "The {Provider} channel store returned a message for correlationId '{ReturnedCorrelationId}' when asked for '{RequestedCorrelationId}'. " +
                            "The correlation-id column is not using a case-sensitive/binary collation, so distinct correlation ids collide in the database. " +
                            "The message was NOT delivered to the wrong waiter. Re-create the AsyncResponse tables or collections (or alter the correlation_id columns) with a binary collation — on MongoDB, the simple collation.",
                            state.Provider, state.Returned, state.Requested));
                    continue;
                }

                // Reconciliation, the lookback window and last-tick overlap revisit seen headers
                // and rows still queued from an earlier pass; keep those out of the executor
                // queue. The work item re-checks after admission as well.
                if (scan.Queued?.ContainsKey(message.Id) == true || !WouldDeliverToAnySubscription(message, subscriptions))
                    continue;

                // Without its envelope there is nothing to deliver now: the row was pruned, or has expired, before
                // that was read. One that is still there is found again by the next history reconciliation.
                if (message.EnvelopeJson is not null)
                    (eligible ??= []).Add(message);
            }

            if (eligible is not null && !EnqueueEligible(correlationId, scan, eligible, subscriptions, cancellationToken))
                return (false, false, false); // Retry this page: never advance past refused work.

            if (messages.Count > 0)
            {
                cursor.Advance(messages[^1]);
                if (!reconcile)
                    forwardReadAny = true;
            }
            var reachedEnd = reconcile && messages.Any(message =>
                message.Id == scan.ReconciliationEndId || message.CreatedAtUtc > scan.ReconciliationEndUtc);
            // A late page shows the table as it was when its read began. The passes that found it under way
            // have used up the wakes of what was stored since, so this one reads on, however short the page.
            // Not in the history, which no pass has waited for.
            return ((late && !reconcile) || messages.Count == _options.PendingMessageBatchSize, true, reachedEnd);
        }
    }

    /// <summary>
    /// Admits the rows of one page to the correlation id's executor, in page order. Returns <c>false</c>
    /// when the executor is full (the page's remaining rows are left in the store, in order, and
    /// a rescan is scheduled), which ends the correlation id's scan for this sweep.
    /// </summary>
    private bool EnqueueEligible(
        string correlationId,
        DispatchScan scan,
        List<DbChannelMessage> eligible,
        List<IDbSubscription> subscriptions,
        CancellationToken cancellationToken)
    {
        var queued = scan.Queued ??= new ConcurrentDictionary<Guid, byte>(concurrencyLevel: 1, capacity: eligible.Count);
        foreach (var message in eligible)
        {
            // Work-item class, not a lambda: a queued closure would chain display classes
            // pinning this paging frame (batch list, cursors, watermark) for as long as the
            // item sits in the executor's bounded queue.
            //
            // Admission never waits. This loop reads for every id of the process, so waiting for room in
            // ONE id's executor would hold up all of them: a waiter that is stuck in a slow Until
            // predicate, under a stream of progress, fills its 1,024 places. The rest of such an id's
            // rows stay unclaimed in the store, in order (nothing later is enqueued ahead of them), and
            // a rescan of just this id is scheduled for when the executor has had a poll interval to
            // drain.
            //
            // Marked queued BEFORE the admission: an admitted item can run and unmark itself
            // before TryEnqueue even returns, and a mark set after that would never be cleared.
            queued.TryAdd(message.Id, 0);
            var outcome = _executors.TryEnqueue(
                ChannelName(correlationId),
                new LocalDispatchWorkItem(this, message, subscriptions, cancellationToken, queued).InvokeAsync);
            if (outcome != SerialExecutorRegistry.TryEnqueueOutcome.Accepted)
                queued.TryRemove(message.Id, out _);
            if (outcome == SerialExecutorRegistry.TryEnqueueOutcome.Full)
            {
                ScheduleBackpressureRescan(correlationId, cancellationToken);
                return false;
            }
        }

        return true;
    }

    /// <summary>One page of an id's rows.</summary>
    private readonly record struct PageRequest(DateTimeOffset Since, int Limit, DateTimeOffset? AfterCreatedAtUtc, Guid? AfterId)
    {
        /// <summary>
        /// Whether this page can stand in for <paramref name="other"/>. It may begin earlier, as it does
        /// once the oldest waiter has left: every waiter is given only what its own watermark allows.
        /// </summary>
        public bool Covers(in PageRequest other) => Since <= other.Since && this with { Since = other.Since } == other;
    }

    /// <summary>
    /// A page read that its pass stopped waiting for, so that the dispatch loop could go on. It goes on without the
    /// loop, and a later pass of the id, which asks for the same page, takes its rows
    /// (<see cref="ReadPageAsync"/>). The dispatch loop alone puts it into the scan and takes it out.
    /// </summary>
    /// <param name="page">What is read.</param>
    /// <param name="rows">The rows. Ends without them when the read has failed, has run out of time or is dropped.</param>
    /// <param name="waiting">Ends the wait for <paramref name="rows"/>. Nothing else hangs on it.</param>
    private sealed class LateRead(PageRequest page, Task<IReadOnlyList<DbChannelMessage>> rows, CancellationTokenSource waiting)
    {
        private volatile bool _dropped;

        public PageRequest Page => page;
        public Task<IReadOnlyList<DbChannelMessage>> Rows => rows;
        public bool IsOver => rows.IsCompleted;

        /// <summary>Nobody waits for the rows any more.</summary>
        public bool IsDropped => _dropped;

        public void Drop()
        {
            _dropped = true;
            try
            {
                waiting.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // It was over already.
            }
        }

        /// <summary>Called once it is over.</summary>
        public void Release() => waiting.Dispose();
    }

    // Page reads that go on without the loop. Each holds a pooled connection, two when it is made again beside
    // itself, so there are never more of them than reads in a pass (FullSweepParallelism); one more is cut off
    // instead.
    private int _lateReads;

    /// <summary>
    /// Reads the next page of an id's rows, the new ones or its retained history. The dispatch loop waits for it for
    /// half of the confirmation timeout, so that one id does not hold up the others: one loop reads for every waiter
    /// of the process, and while it waits no wake is served, and publishers in other processes give their waiters up.
    /// Then the pass fails, like after any read that ran out of time (a transient fault: the id is scanned again, and
    /// the outage breaker counts it), but the read goes on, and a later pass of the id takes its rows. Cut off and
    /// read again from the start, a page that needs longer than the loop waits (large envelopes, a slow database)
    /// would never get through.
    /// </summary>
    /// <returns>The page, and whether a read that an earlier pass began has brought it.</returns>
    private async Task<(IReadOnlyList<DbChannelMessage> Rows, bool Late)> ReadPageAsync(
        string correlationId,
        DispatchScan scan,
        PageRequest page,
        bool history,
        List<IDbSubscription> subscriptions,
        CancellationToken cancellationToken)
    {
        if ((history ? scan.LateHistory : scan.LateRead) is { } late)
        {
            Keep(null);
            if (late.Rows.IsCompletedSuccessfully && late.Page.Covers(page))
                return (await late.Rows.ConfigureAwait(false), true);
            late.Drop(); // Of no use: it has ended without rows, or reads another page.
        }

        var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var read = new StoreAttempt<IReadOnlyList<DbChannelMessage>>(
            LoadPageAsync(correlationId, page, subscriptions, scan.Queued, cancellation.Token), cancellation);
        var patience = DispatchReadLimit(_options.DeliveryConfirmationTimeout, lapsedReads: 0);
        await ((Task)read.Outcome).WaitAsync(patience, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (read.Outcome.IsCompleted || cancellationToken.IsCancellationRequested)
        {
            read.GiveUp();
            cancellationToken.ThrowIfCancellationRequested();
            return (await read.Outcome.ConfigureAwait(false), false);
        }

        var goesOn = LateReadLimit(_options.DeliveryConfirmationTimeout, scan.LapsedReads);
        scan.LapsedReads++;
        if (goesOn > TimeSpan.Zero && TryTakeLateReadSlot(history))
            Keep(GoOnWithoutTheLoop(correlationId, page, subscriptions, scan.Queued, read, goesOn, cancellationToken));
        else
            read.GiveUp();

        throw new TimeoutException($"The {_providerName} dispatch read for correlationId {correlationId} did not answer within {patience}; the pass went on without it.");

        void Keep(LateRead? read)
        {
            if (history)
                scan.LateHistory = read;
            else
                scan.LateRead = read;
        }
    }

    /// <summary>
    /// One page with everything that is needed to deliver it. Acknowledged rows stay in it for the waiters of other
    /// processes, but travel without their envelopes, which are fetched for those alone that a waiter here still needs.
    /// </summary>
    private async Task<IReadOnlyList<DbChannelMessage>> LoadPageAsync(
        string correlationId,
        PageRequest page,
        List<IDbSubscription> subscriptions,
        ConcurrentDictionary<Guid, byte>? queued,
        CancellationToken cancellationToken)
    {
        var rows = await _store.LoadMessagesAsync(correlationId, page.Since, page.Limit, page.AfterCreatedAtUtc, page.AfterId, cancellationToken).ConfigureAwait(false);
        List<Guid>? needed = null;
        foreach (var row in rows)
        {
            if (row.EnvelopeJson is null
                && string.Equals(row.CorrelationId, correlationId, StringComparison.Ordinal)
                && queued?.ContainsKey(row.Id) != true
                && WouldDeliverToAnySubscription(row, subscriptions))
            {
                (needed ??= []).Add(row.Id);
            }
        }

        if (needed is null)
            return rows;

        var whole = new Dictionary<Guid, DbChannelMessage>(needed.Count);
        foreach (var row in await _store.LoadMessagesByIdAsync(correlationId, needed, cancellationToken).ConfigureAwait(false))
            whole[row.Id] = row;
        return [.. rows.Select(row => row.EnvelopeJson is null && whole.TryGetValue(row.Id, out var found) ? found : row)];
    }

    private bool TryTakeLateReadSlot(bool history)
    {
        // History leaves half of the slots to the pages that a publisher is waiting for.
        if (Interlocked.Increment(ref _lateReads) <= (history ? FullSweepParallelism / 2 : FullSweepParallelism))
            return true;

        Interlocked.Decrement(ref _lateReads);
        return false;
    }

    /// <summary>
    /// Lets <paramref name="read"/> go on for <paramref name="goesOn"/>. It has been silent for half of the
    /// confirmation timeout; after another quarter it is made again beside itself, and again after each three
    /// quarters (<see cref="RepeatBesideAsync"/>).
    /// </summary>
    private LateRead GoOnWithoutTheLoop(
        string correlationId,
        PageRequest page,
        List<IDbSubscription> subscriptions,
        ConcurrentDictionary<Guid, byte>? queued,
        StoreAttempt<IReadOnlyList<DbChannelMessage>> read,
        TimeSpan goesOn,
        CancellationToken cancellationToken)
    {
        var quarter = _options.DeliveryConfirmationTimeout / 4;
        var waiting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var rows = RepeatBesideAsync(
            read,
            token => LoadPageAsync(correlationId, page, subscriptions, queued, token),
            silence: quarter,
            every: 3 * quarter,
            longest: 3 * quarter,
            goesOn,
            "The page read",
            cancellationToken,
            waiting.Token);
        var late = new LateRead(page, rows, waiting);
        _ = SeeToItsEndAsync();
        return late;

        async Task SeeToItsEndAsync()
        {
            await ((Task)rows).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            late.Release();
            Interlocked.Decrement(ref _lateReads);
            // Also when it ended without rows: the passes that found it under way have used up the id's wakes.
            if (!late.IsDropped)
                SignalDispatcher(correlationId);
        }
    }

    /// <summary>One attempt at a store call that nobody has to wait for to the end.</summary>
    /// <param name="outcome">The call.</param>
    /// <param name="cancellation">What <paramref name="outcome"/> is cancelled with; owned by the attempt.</param>
    private sealed class StoreAttempt<T>(Task<T> outcome, CancellationTokenSource cancellation)
    {
        public static StoreAttempt<T> Begin(Func<CancellationToken, Task<T>> call, CancellationToken stopping)
        {
            var cancellation = CancellationTokenSource.CreateLinkedTokenSource(stopping);
            return new StoreAttempt<T>(call(cancellation.Token), cancellation);
        }

        public Task<T> Outcome => outcome;

        /// <summary>
        /// Ends the attempt if it is still on its way, so that its driver lets go of the connection, and observes
        /// whatever it ends with. Called once, also for one that has ended.
        /// </summary>
        public void GiveUp() => _ = EndAsync();

        private async Task EndAsync()
        {
            // CancelAsync runs the callbacks on the pool: a driver's can block (Npgsql opens a second
            // connection to send the cancel request), and the caller may be one of the channel's loops.
            if (!outcome.IsCompleted)
                await cancellation.CancelAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await ((Task)outcome).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            cancellation.Dispose();
        }
    }

    /// <summary>
    /// Waits for <paramref name="first"/>, a store call that does no harm when it is made twice, and makes it again
    /// beside it, on another connection, for as long as there is no answer.
    /// <para>
    /// On a pooled connection that a firewall or a failover silently dropped, a call never gets a reply, and one
    /// such event takes all the connections of a pool: the next attempt may meet another dead one. So there is
    /// always a next. The first is not cancelled before <paramref name="limit"/>: it may only be slow, and starting
    /// over would never let it finish. So it decides when it ends, the others only when they succeed.
    /// </para>
    /// </summary>
    /// <param name="first">The attempt that is under way.</param>
    /// <param name="again">Makes the same call.</param>
    /// <param name="silence">How long to wait before the second attempt, and after one that failed.</param>
    /// <param name="every">How long that one gets before the next takes its place; each further one gets twice as long.</param>
    /// <param name="longest">The longest time that one of them gets.</param>
    /// <param name="limit">When to give up, counted from now.</param>
    /// <param name="what">What is called, to begin the sentence "… did not answer within 10s".</param>
    /// <param name="stopping">Cancels the attempts.</param>
    /// <param name="givenUp">Ends the wait.</param>
    /// <exception cref="NoAnswerException">The limit is over.</exception>
    private static async Task<T> RepeatBesideAsync<T>(
        StoreAttempt<T> first,
        Func<CancellationToken, Task<T>> again,
        TimeSpan silence,
        TimeSpan every,
        TimeSpan longest,
        TimeSpan limit,
        string what,
        CancellationToken stopping,
        CancellationToken givenUp)
    {
        var startedAt = Stopwatch.GetTimestamp();
        StoreAttempt<T>? second = null;
        try
        {
            var wait = silence;
            while (true)
            {
                var left = limit - Stopwatch.GetElapsedTime(startedAt);
                var isLast = left <= wait;
                if (isLast)
                    wait = left > TimeSpan.Zero ? left : TimeSpan.Zero;
                Task answer = second is null ? first.Outcome : Task.WhenAny(first.Outcome, second.Outcome);
                await answer.WaitAsync(wait, givenUp).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (second is { Outcome.IsCompletedSuccessfully: true })
                    return await second.Outcome.ConfigureAwait(false);
                if (first.Outcome.IsCompleted)
                    return await first.Outcome.ConfigureAwait(false);

                givenUp.ThrowIfCancellationRequested();
                var failed = second is { Outcome.IsCompleted: true };
                if (isLast && !failed)
                    throw new NoAnswerException($"{what} did not answer within {limit}.");

                second?.GiveUp();
                second = failed ? null : StoreAttempt<T>.Begin(again, stopping);
                wait = failed ? silence : every;
                if (!failed)
                    every = 2 * every < longest ? 2 * every : longest;
            }
        }
        finally
        {
            first.GiveUp();
            second?.GiveUp();
        }
    }

    /// <summary>A store call got no answer within its limit, as told apart from a driver that says so itself.</summary>
    private sealed class NoAnswerException(string message) : TimeoutException(message);

    /// <summary>
    /// How long a page read may go on after the loop has stopped waiting for it: until it has had the whole
    /// confirmation timeout. That doubles with every read of the id that ran out of time
    /// (<paramref name="lapsedReads"/>), up to 16 times, so that a page needing longer still gets through.
    /// Zero where the loop itself waits for as long as the drivers do.
    /// </summary>
    internal static TimeSpan LateReadLimit(TimeSpan confirmationTimeout, int lapsedReads)
    {
        if (confirmationTimeout / 2 < MinStoreCallTimeout)
            return TimeSpan.Zero;

        var limit = 2 * DispatchReadLimit(confirmationTimeout, lapsedReads) - DispatchReadLimit(confirmationTimeout, lapsedReads: 0);
        return limit < AsyncResponseChannelOptions.MaxTimerBackedTimeout ? limit : AsyncResponseChannelOptions.MaxTimerBackedTimeout;
    }

    /// <summary>
    /// How long one dispatch read may take: half of <paramref name="confirmationTimeout"/>, which
    /// leaves the responses that arrived meanwhile the other half. It doubles with every read of the
    /// id that ran into it (<paramref name="lapsedReads"/>), up to 16 times, so a page that is
    /// merely slow (large envelopes, an overloaded database) gets the time it needs instead of being
    /// cut short on every pass. A confirmation budget under two seconds cannot be served by cutting
    /// reads without cutting healthy ones; the limit is then the relational drivers' own default.
    /// <para>
    /// The loop itself waits for the first of these limits at most, because a page that needs longer is read
    /// on without it (<see cref="LateReadLimit"/>). A delivery claim is made again by the same rule
    /// (<see cref="ClaimForDeliveryAsync"/>).
    /// </para>
    /// </summary>
    internal static TimeSpan DispatchReadLimit(TimeSpan confirmationTimeout, int lapsedReads)
    {
        var half = confirmationTimeout / 2;
        if (half < MinStoreCallTimeout)
            return DefaultCommandTimeout;

        var limit = half * (1 << Math.Min(lapsedReads, MaxLimitDoublings));
        return limit < AsyncResponseChannelOptions.MaxTimerBackedTimeout ? limit : AsyncResponseChannelOptions.MaxTimerBackedTimeout;
    }

    private const int MaxLimitDoublings = 4;

    /// <summary>The command timeout Npgsql and SqlClient use unless the application sets one.</summary>
    private static readonly TimeSpan DefaultCommandTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Would any live subscription actually take this message? Used both as the sweep's
    /// pre-enqueue filter and as the dispatch work item's own guard, so the two can never drift.
    /// </summary>
    private static bool WouldDeliverToAnySubscription(DbChannelMessage message, IReadOnlyList<IDbSubscription> subscriptions)
    {
        foreach (var subscription in subscriptions)
        {
            if (WouldDeliver(message, subscription))
                return true;
        }

        return false;
    }

    private static bool WouldDeliver(DbChannelMessage message, IDbSubscription subscription)
        => !subscription.Dropped && IsWithinWatermark(subscription, message) && !subscription.HasSeen(message.Id);

    /// <returns>When the response was stored, by the database's clock.</returns>
    private async Task<DateTimeOffset> PublishMessageAsync(
        Guid messageId,
        string correlationId,
        string envelopeJson,
        CancellationToken cancellationToken)
    {
        // The insert itself carries the remote wake where the provider has one (a NOTIFY rides the
        // PostgreSQL insert; MongoDB change streams observe it) and the SQL Server sweep polls it
        // up. Only the local fast path and a targeted local signal are needed on top. The store
        // returns the message as the row says it: created_at by the server's clock, which the
        // waiters' watermarks are on, and for a publish retry that finds the row stored already, its
        // settlement columns too, because the response may have been consumed since.
        //
        // The fast path is for the waits that were there before the insert was sent. The row can be
        // taken as soon as it is committed, before its reply arrives. A wait that registers in between
        // may be the next one on the same id, and the copy in hand does not say that the response has
        // been consumed. Such a wait gets what it is entitled to from the table, by the signal below.
        var waiting = LiveLocalSubscriptions(correlationId);
        DbChannelMessage message;
        var startedAt = _storeOutages.Now;
        try
        {
            message = await _store.InsertMessageAsync(messageId, correlationId, envelopeJson, _options.MessageRetention, cancellationToken)
                .ConfigureAwait(false);
            _storeOutages.Answered(write: true);
        }
        catch (Exception ex) when (MarkIfTransient(ex, startedAt, write: true))
        {
            throw;
        }

        if (waiting is not null)
            TryDispatchLocalSubscribers(message, waiting);
        SignalDispatcher(correlationId);
        return message.CreatedAtUtc;
    }

    private protected async Task DispatchMessageToSubscribersAsync(
        DbChannelMessage message,
        IReadOnlyList<IDbSubscription> subscriptions,
        CancellationToken cancellationToken)
    {
        // Only subscriptions that are still live, inside their delivery watermark, and have not
        // already processed this message. Skipping when there is nothing to deliver also avoids a
        // redundant claim on every re-sweep.
        if (!WouldDeliverToAnySubscription(message, subscriptions))
            return;

        // Take the message for live delivery. The claim sets acked_at unless the publisher already
        // routed it to recovery (recovery_claimed); losing the claim means recovery owns it, so it is
        // not delivered to the waiter and handled a second time.
        //
        // Claim-then-dispatch is deliberate — keep this ordering. The in-process handoff is
        // at-most-once by design: a crash between the claim and the waiter's continuation can only lose
        // delivery to waiters in THIS dying process, which no ordering could save (their continuations
        // die with it), while pre-registered fan-out waiters in other processes still receive the acked
        // message (IsWithinWatermark admits acked_at > started_at). Dispatch-then-ack behind an
        // expiring claim would, whenever the ack is late or lost, hand a consumed message to a later
        // waiter of the same id, which the strict acked exclusion in IsWithinWatermark prevents.
        // Durability across process death belongs to the layer above: flow re-execution, publish-time
        // recovery routing, and the step timeout.
        //
        // The channel's token stops a claim that has not been SENT, never one that has (the stores
        // see to that). A driver told to cancel a claim the server has applied reports a failure
        // (SqlClient, MongoDB). At host stop that would leave the response acknowledged and its
        // publisher told "delivered", while disposal's drain sees the item finish and cancels the
        // waiter as if nothing had been delivered. A sent claim that hangs or fails meanwhile
        // leaves open whether the server applied it, so its waiters are faulted as indeterminate
        // instead: by the drain budget, or here. One that ends before it is sent (it got no
        // connection, say) took nothing: its waiters end cancelled like any other's, and the
        // response is still there for recovery.
        //
        // Before the stop, the rewind reads the row again and a new claim finds out. Until it has, the
        // waiter keeps the open claim in mind: whatever ends the wait first, the database staying away
        // until the host stops for one, must not report that nothing was delivered.
        cancellationToken.ThrowIfCancellationRequested();
        var sent = false;
        bool claimed;
        try
        {
            claimed = await ClaimForDeliveryAsync(message.Id, onSending: () => Volatile.Write(ref sent, true), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Volatile.Read(ref sent))
        {
            foreach (var subscription in subscriptions)
            {
                if (!WouldDeliver(message, subscription))
                    continue;

                if (cancellationToken.IsCancellationRequested)
                    subscription.FaultIndeterminate(ex, "while the channel was stopping");
                else
                    subscription.KeepOpenClaim(message.Id, ex);
            }

            throw;
        }

        if (!claimed)
        {
            foreach (var subscription in subscriptions)
            {
                if (!subscription.Dropped)
                    subscription.MarkSeen(message.Id);
            }
            return;
        }

        // Wake the publisher immediately if it is waiting in this process — no acked_at polling needed.
        if (_pendingConfirmations.TryGetValue(message.Id, out var confirmation))
            confirmation.TrySetResult(true);

        // Every waiter gets the message, whatever becomes of the ones before it. The claim above has
        // stamped acked_at and told the publisher, so the message is consumed: no later sweep and no
        // recovery will see it, and a waiter that is left out here waits until its timeout. So a fault
        // of one (in the captured-context wrapper, or in a clean-up) is kept, and thrown once all of
        // them have been served.
        //
        // For the same reason the clean-up of a wait that has ended is started at once, but awaited only
        // after that. It makes two store calls, and on a dead connection each can take as long as the
        // driver waits. It is awaited all the same, before the id's next message, which must not find the
        // registration of a wait that is over.
        List<Exception>? failures = null;
        List<Task>? cleanups = null;
        // Each clean-up takes a pooled connection, and an id can have many waiters.
        var cleanupTurns = subscriptions.Count > CleanupStoreConcurrency ? new SemaphoreSlim(CleanupStoreConcurrency) : null;
        foreach (var subscription in subscriptions)
        {
            if (subscription.Dropped || !IsWithinWatermark(subscription, message) || !subscription.MarkSeen(message.Id))
                continue;

            subscription.CleanupTurns = cleanupTurns;
            try
            {
                await subscription.ProcessUnderContextAsync(message).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                failures = AddDeliveryFailure(failures, ex, message.CorrelationId);
            }

            if (subscription.Cleanup is { IsCompletedSuccessfully: false } cleanup)
                (cleanups ??= []).Add(cleanup);
        }

        for (var i = 0; i < cleanups?.Count; i++)
        {
            try
            {
                await cleanups[i].ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failures = AddDeliveryFailure(failures, ex, message.CorrelationId);
            }
        }

        // Always aggregated, never a bare rethrow of failures[0]: a rethrow would reset that
        // exception's stack trace, and AggregateException carries every inner one intact.
        if (failures is not null)
            throw new AggregateException($"Delivering the response for correlationId {message.CorrelationId} failed for {failures.Count} waiter(s).", failures);
    }

    private List<Exception> AddDeliveryFailure(List<Exception>? failures, Exception failure, string correlationId)
    {
        // SafeLog: a logging provider that throws must not keep the response from the other waiters.
        SafeLog.Try(
            (Logger: _logger, Error: failure, Provider: _providerName, CorrelationId: correlationId),
            static state => state.Logger.LogError(
                state.Error,
                "Delivering the {Provider} response for correlationId {CorrelationId} to one waiter failed; the remaining waiters for this correlation id still receive it.",
                state.Provider,
                state.CorrelationId));
        (failures ??= []).Add(failure);
        return failures;
    }

    /// <summary>
    /// The delivery claim of one message, made again beside one that does not answer.
    /// <para>
    /// On a pooled connection that a firewall or a failover silently dropped, a claim never gets a reply:
    /// the drivers give up after their command timeout (30 s on Npgsql and SqlClient), or not at all
    /// (MongoDB). The id's later responses wait behind it, and the publisher gives the waiter up. So after
    /// half of the confirmation timeout the claim goes out once more, on another connection. The first one
    /// is not cancelled: it may only be slow, on a replica set waiting for its majority for one, and
    /// starting over would never let it finish. Two claims for one message do no harm, as those of two
    /// processes do none; one applied late finds the stamp of the other.
    /// </para>
    /// <para>
    /// So the first one decides when it ends, the other one only when it succeeds: a claim that got no
    /// connection from a busy pool says nothing about one that is running.
    /// </para>
    /// <para>
    /// While the channel stops no further claim is made. What was sent may still finish, for as long as
    /// the disposal's drain waits for it.
    /// </para>
    /// </summary>
    private async Task<bool> ClaimForDeliveryAsync(Guid messageId, Action onSending, CancellationToken cancellationToken)
    {
        var startedAt = _storeOutages.Now;
        var first = new DeliveryClaim(_store, messageId, onSending, cancellationToken);
        DeliveryClaim? second = null;
        try
        {
            var lapses = 0;
            var wait = DispatchReadLimit(_options.DeliveryConfirmationTimeout, lapses);
            while (!cancellationToken.IsCancellationRequested)
            {
                Task ended = second is null ? first.Outcome : Task.WhenAny(first.Outcome, second.Outcome);
                await ended.WaitAsync(wait, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                // Before anything else: from here on an unsent claim ends with the token.
                if (cancellationToken.IsCancellationRequested)
                    break;

                if (first.Outcome.IsCompleted || second is { Outcome.IsCompletedSuccessfully: true })
                {
                    var claimed = await (first.Outcome.IsCompletedSuccessfully ? first : second is { Outcome.IsCompletedSuccessfully: true } ? second : first)
                        .Outcome.ConfigureAwait(false);
                    _storeOutages.Answered(write: true);
                    return claimed;
                }

                _storeOutages.Failed(startedAt, write: true);
                var failed = second is { Outcome.IsCompleted: true };
                second?.GiveUp();
                second = null;
                if (failed)
                {
                    wait = CurrentPollInterval(); // A pause, and then another one.
                    continue;
                }

                second = new DeliveryClaim(_store, messageId, onSending, cancellationToken);
                wait = DispatchReadLimit(_options.DeliveryConfirmationTimeout, ++lapses);
            }

            // Stopping. A claim that had not been sent yet says nothing about the other one by ending.
            if (second is null)
                return await first.Outcome.ConfigureAwait(false);

            var earlier = await Task.WhenAny(first.Outcome, second.Outcome).ConfigureAwait(false);
            var other = earlier == first.Outcome ? second.Outcome : first.Outcome;
            return await (earlier.IsCompletedSuccessfully ? earlier : other).ConfigureAwait(false);
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex))
        {
            _storeOutages.Failed(startedAt, write: true);
            throw;
        }
        finally
        {
            first.GiveUp();
            second?.GiveUp();
        }
    }

    /// <summary>One delivery claim on its way, which can be given up even when it has been sent.</summary>
    private sealed class DeliveryClaim
    {
        private readonly CancellationTokenSource _givenUp = new();
        private readonly CancellationTokenSource _unsent;

        public DeliveryClaim(DbChannelStore store, Guid messageId, Action onSending, CancellationToken stopping)
        {
            _unsent = CancellationTokenSource.CreateLinkedTokenSource(stopping, _givenUp.Token);
            Outcome = store.TryClaimForDeliveryAsync(messageId, _unsent.Token, onSending, _givenUp.Token);
        }

        public Task<bool> Outcome { get; }

        /// <summary>
        /// Ends the claim if it is still on its way, so that its connection is free again; whether the
        /// server applies it does not matter any more. Called once, also for a claim that has ended.
        /// </summary>
        public void GiveUp()
        {
            if (Outcome.IsCompleted)
                Release();
            else
                _ = EndAsync();
        }

        private async Task EndAsync()
        {
            // On the pool, not on the caller's thread: a driver's callbacks can block (see StoreAttempt).
            await _givenUp.CancelAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await ((Task)Outcome).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            Release();
        }

        private void Release()
        {
            _ = Outcome.Exception; // Observed: the other claim's outcome was used.
            _unsent.Dispose();
            _givenUp.Dispose();
        }
    }

    /// <summary>
    /// Per-subscription delivery watermark. The sweep queries with the OLDEST waiter's watermark on a
    /// shared correlation id, so without this filter a late-joining waiter would receive retained
    /// messages created before it registered. Same 1s tolerance as the query watermark.
    /// <para>
    /// The creation-time tolerance alone re-admits history: a message created inside the 1s skew window
    /// may already have been delivered and acked for a PREVIOUS waiter of the same correlation id, and
    /// per-subscription seen-tracking cannot dedupe what a different subscription processed. Waiters
    /// that take part in a delivery (cross-process fan-out included) were registered before its claim
    /// stamped <c>acked_at</c>, so a message acked before this subscription existed is history. The
    /// acked comparison has no skew tolerance: under skew, strictness can only make a waiter whose
    /// registration raced another process's in-flight ack keep waiting for its own response, whereas a
    /// tolerance would hand it a consumed one.
    /// </para>
    /// <para>
    /// The comparison must be STRICTLY greater, because equal timestamps are routine: a server clock's
    /// resolution is far coarser than its column precision. SQL Server stamps <c>datetime2(7)</c> from
    /// <c>SYSUTCDATETIME()</c>, whose clock advances in ticks of about 5 ms, and MongoDB's <c>$$NOW</c>
    /// is millisecond-resolution. A waiter that reuses a correlation id within one tick of the previous
    /// waiter's ack registers at exactly <c>acked_at</c>, and a non-strict comparison would hand it the
    /// response its predecessor consumed. Registration comes after that ack in real time and the clock
    /// is non-decreasing, so <c>acked_at &lt;= started_at</c> holds for all history.
    /// </para>
    /// <para>
    /// The same-tick equality can also be a genuine cross-process fan-out delivery (this waiter
    /// registered and another process's claim stamped <c>acked_at</c> inside one clock tick), and no
    /// timestamp can separate the two cases. The store's monotonic ack sequence arbitrates that tie,
    /// and only that tie: every delivery claim stamps <c>acked_seq</c> from the same source the
    /// subscription drew <c>StartedSeq</c> from at registration.
    /// </para>
    /// <para>
    /// The sequence must NOT outrank unequal timestamps. A claim draws its value BEFORE it becomes
    /// visible — MongoDB from a separate counter document, SQL Server in a <c>DECLARE</c> ahead of an
    /// <c>UPDATE</c> that may block on a row lock, and even PostgreSQL's <c>nextval</c> evaluates
    /// before the commit — so a claim can draw <c>41</c>, stall, and land AFTER a waiter registered at
    /// <c>42</c>. Ranked above timestamps, the sequence would exclude that delivery as history even
    /// though <c>acked_at</c> truthfully post-dates the registration tick.
    /// </para>
    /// <para>
    /// Inside the tie the sequence never replays history: a claim visible before a same-tick
    /// registration drew its value before the registration drew its own, so its <c>acked_seq</c> is the
    /// lower one. All it can get wrong is a claim whose stall ends exactly in the registration's tick:
    /// that delivery counts as history. So does every tie with a row that has no <c>acked_seq</c>,
    /// because a version without the sequence acked it. A fan-out waiter left out that way recovers
    /// through its step timeout and the idempotent-restart contract.
    /// </para>
    /// </summary>
    private static bool IsWithinWatermark(IDbSubscription subscription, DbChannelMessage message)
    {
        if (message.CreatedAtUtc < subscription.StartedAtUtc.AddSeconds(-1))
            return false;

        if (message.AckedAtUtc is null)
            return true;

        // Timestamps are primary: strictly later tick = delivered, strictly earlier = history.
        if (message.AckedAtUtc > subscription.StartedAtUtc)
            return true;
        if (message.AckedAtUtc < subscription.StartedAtUtc)
            return false;

        // Same-tick tie: the monotonic ack sequence arbitrates when the claim carries one.
        if (message.AckedSeq is { } ackedSeq)
            return ackedSeq > subscription.StartedSeq;

        // Acked by a version without the sequence: the tie counts as history.
        return false;
    }

    /// <summary>The id's live waits in this process; <c>null</c> when there are none.</summary>
    private List<IDbSubscription>? LiveLocalSubscriptions(string correlationId)
    {
        if (!_subscriptions.TryGetValue(correlationId, out var group))
            return null;

        List<IDbSubscription>? live = null;
        foreach (var subscription in group.Values)
        {
            if (!subscription.Dropped)
                (live ??= new List<IDbSubscription>(group.Count)).Add(subscription);
        }

        return live;
    }

    private void TryDispatchLocalSubscribers(DbChannelMessage message, IReadOnlyList<IDbSubscription> subscriptions)
    {
        // They may have ended while the insert was on its way, or have the message already.
        if (!WouldDeliverToAnySubscription(message, subscriptions))
            return;

        // Same-process fast path: skips the wake round trip / sweep latency but still runs on the
        // per-correlation serial executor — completion predicates are guaranteed serial, in-order
        // invocation on every channel, and a direct dispatch here could otherwise run concurrently
        // with a sweep-enqueued dispatch of a different message for the same subscription. MarkSeen
        // keeps the sweep from double-processing this message.
        //
        // NON-BLOCKING admission, like the sweep's: awaiting executor capacity here could mean waiting
        // out the retirement of a sibling waiter's executor (up to 30 s + 30 s behind a slow Until
        // predicate), and a serial ingress would stall for as long. The row is already stored, so a
        // full or mid-retirement executor just leaves it to the targeted signal the publish sends next;
        // the sweep admits it in store order. The work item runs on the CHANNEL's dispatch token, never
        // the publisher's: a publisher that gives up after its response was stored must not abort the
        // local delivery of it.
        _ = _executors.TryEnqueue(
            ChannelName(message.CorrelationId),
            new LocalDispatchWorkItem(this, message, subscriptions, _dispatchToken).InvokeAsync);
    }

    /// <summary>
    /// Registers an in-process delivery completion for a message id. Disposing it removes the entry,
    /// so a publish that throws or completes never leaks the registration.
    /// </summary>
    private protected PendingConfirmation BeginConfirmation(Guid messageId)
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingConfirmations[messageId] = tcs;
        return new PendingConfirmation(this, messageId, tcs);
    }

    /// <summary>
    /// Confirms a published response reached a live waiter. Returns <c>true</c> once a waiter has
    /// acknowledged it; on confirmation timeout, atomically claims the message for the lost-subscriber
    /// path and returns <c>false</c> only if that claim wins — so the recovery callback and a
    /// slow-but-live waiter are mutually exclusive.
    /// <para>
    /// The claim takes the response away from the waiter, so it is made only where a callback is registered.
    /// When waits are registered for the id and none has one, the message is left as it is and this
    /// returns <c>true</c>: a waiter that is alive but busy, or cut off, takes it when it is ready.
    /// </para>
    /// <para>
    /// A callback that is registered may not take this response all the same (progress, or a failure where only
    /// a resume is registered), and a lookup that keeps failing says nothing about callbacks. The claim is made
    /// then too: it keeps the waiter from getting this response as well as the one that is published again. So
    /// <c>false</c> is no permission to end the publish: the caller looks the registrations up once more, and the
    /// response goes to a callback, back to the waits that are left (<see cref="KeepForItsWaiterAsync"/>), or the
    /// publish fails.
    /// </para>
    /// </summary>
    /// <exception cref="RecoveryStateUnconfirmedException">
    /// Nobody can tell whether the response was taken, or whether a waiter had the time to take it. It has to be
    /// published again.
    /// </exception>
    private protected async Task<bool> TryConfirmDeliveryAsync(PendingConfirmation confirmation, CancellationToken cancellationToken)
    {
        var acknowledged = await WaitForAcknowledgementAsync(confirmation, cancellationToken).ConfigureAwait(false);
        if (acknowledged is true)
            return true;

        if (confirmation.CorrelationId is { } correlationId
            && (await RegistrationLookup.MakeAsync(this, correlationId, cancellationToken).ConfigureAwait(false)).NoneCanRecover)
        {
            await EnsureStillStoredAsync(confirmation, cancellationToken).ConfigureAwait(false);
            SafeLog.Try(
                (Logger: _logger, Provider: _providerName, CorrelationId: correlationId, Timeout: _options.DeliveryConfirmationTimeout, Retention: _options.MessageRetention),
                static state => state.Logger.LogWarning(
                    "No waiter took the {Provider} response for correlationId {CorrelationId} within {DeliveryConfirmationTimeout}. Its wait has no recovery callback, so the response stays stored for its waiter, for {MessageRetention} at most.",
                    state.Provider, state.CorrelationId, state.Timeout, state.Retention));
            return true;
        }

        // Idempotent: it sets recovery_claimed only while acked_at is null, and delivery claims refuse
        // a recovery-claimed row, so a retry after a lost reply finds its own claim.
        if (await RunAfterInsertAsync(token => _store.TryClaimForRecoveryAsync(confirmation.MessageId, token), write: true, cancellationToken).ConfigureAwait(false))
        {
            if (acknowledged is false)
                return false;

            // The store is back only now, so a waiter that is alive has had no time to take the response. It cannot
            // be given this one any more: the next publish gives it one copy, or finds out that it is gone.
            throw new RecoveryStateUnconfirmedException(confirmation.CorrelationId, new InvalidOperationException(
                $"The {_providerName} channel's store was away while the response for correlationId '{confirmation.CorrelationId}' waited for " +
                "its waiter, which may be alive and has not had the time to take it. Its recovery callback was not run. Publish the response again."));
        }

        // The claim matches no row when a waiter has taken the message, and when the message is gone.
        await EnsureStillStoredAsync(confirmation, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Fails the publish when its stored response has vanished before anybody took it: a failover to a
    /// replica that never had the row, whose commit had not travelled yet. The publisher still holds the
    /// response, so it is told to publish it again instead of that it was delivered.
    /// </summary>
    private async Task EnsureStillStoredAsync(PendingConfirmation confirmation, CancellationToken cancellationToken)
    {
        if (await RunAfterInsertAsync(token => _store.MessageExistsAsync(confirmation.MessageId, token), write: false, cancellationToken).ConfigureAwait(false))
            return;

        throw new RecoveryStateUnconfirmedException(confirmation.CorrelationId, new InvalidOperationException(
            $"The response stored for correlationId '{confirmation.CorrelationId}' is no longer in the {_providerName} channel's store, and no waiter " +
            "is known to have taken it. A database failover can lose a row that had just been written. Publish the response again."));
    }

    /// <summary>
    /// A store call of a publish whose response is stored already, on the insert's retry policy.
    /// Without it a single transient fault would fail the publish, and the ingress's own retry would
    /// publish the response again under a NEW message id: an Until waiter would receive it twice.
    /// </summary>
    private async Task<bool> RunAfterInsertAsync(Func<CancellationToken, Task<bool>> call, bool write, CancellationToken cancellationToken)
    {
        var startedAt = _storeOutages.Now;
        try
        {
            var result = await AsyncResponseRetry.ExecuteAsync(
                call,
                DbChannelStore.IsTransient,
                _options.PublishMaxAttempts,
                _options.PublishRetryBaseDelay,
                _options.PublishRetryMaxDelay,
                cancellationToken).ConfigureAwait(false);
            _storeOutages.Answered(write);
            return result;
        }
        catch (Exception ex) when (MarkIfTransient(ex, startedAt, write))
        {
            throw;
        }
    }

    private protected void SignalDispatcher(string? correlationId = null)
    {
        // Every process receives every wake on the database (each NOTIFY, each change event)
        // whether or not it holds a waiter for the id, and only a local subscription can use one:
        // a targeted scan of an unsubscribed id reads nothing. Dropping those here — the single
        // choke point every wake source goes through — keeps the cluster-wide wake rate out of
        // the bounded channel. A registration racing this check is safe: a new waiter signals its
        // own id right after it becomes discoverable (CreateResponseWaiterCore).
        if (!string.IsNullOrEmpty(correlationId) && !_subscriptions.ContainsKey(correlationId))
            return;

        if (!_signals.Writer.TryWrite(correlationId))
            Interlocked.Exchange(ref _fullSweepRequested, 1);
    }

    /// <summary>
    /// Correlation ids whose executor was at capacity during a sweep and that have a rescan
    /// pending. One pending rescan per id: a saturated id is re-signalled once per poll interval,
    /// not once per sweep that found it full.
    /// </summary>
    private readonly ConcurrentDictionary<string, byte> _backpressureRescans = new(StringComparer.Ordinal);

    /// <summary>
    /// Re-signals a targeted scan of <paramref name="correlationId"/> after one poll interval —
    /// the time the sweep would otherwise have waited for the saturated executor, spent letting
    /// every other correlation id deliver instead. The messages themselves stay in the store
    /// (unclaimed, unseen) until that scan enqueues them, in their original order.
    /// </summary>
    private void ScheduleBackpressureRescan(string correlationId, CancellationToken cancellationToken)
    {
        if (!_backpressureRescans.TryAdd(correlationId, 0))
            return;

        // Scheduled before the log line: a logging provider that throws must not leave the id's dedupe
        // entry behind with no rescan to clear it, which would bar every later one.
        _ = RescanAfterDelayAsync(correlationId, CurrentPollInterval(), _backpressureRescans, cancellationToken);

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            SafeLog.Try(
                (Logger: _logger, Provider: _providerName, CorrelationId: correlationId),
                static state => state.Logger.LogDebug(
                    "{Provider} dispatch for correlationId {CorrelationId} is at executor capacity; the remaining messages are left in the store and this id is rescanned after the poll interval.",
                    state.Provider, state.CorrelationId));
        }
    }

    /// <summary>
    /// Correlation ids with a lookback-window rescan pending (<see cref="ScheduleLookbackRescan"/>).
    /// Separate from <see cref="_backpressureRescans"/>: a backpressure rescan a whole poll interval
    /// out must not postpone one due when the window's throttle ends.
    /// </summary>
    private readonly ConcurrentDictionary<string, byte> _lookbackRescans = new(StringComparer.Ordinal);

    /// <summary>
    /// Re-signals a targeted scan of <paramref name="correlationId"/> after <paramref name="delay"/>,
    /// when the lookback window's revisit throttle ends (see <see cref="LookbackRescanDelay"/>). One
    /// pending rescan per id: the throttle ends at the same instant for every pass it held back.
    /// </summary>
    private void ScheduleLookbackRescan(string correlationId, TimeSpan delay, CancellationToken cancellationToken)
    {
        if (!_lookbackRescans.TryAdd(correlationId, 0))
            return;

        // Scheduled before the log line, for the same reason as the backpressure rescan.
        _ = RescanAfterDelayAsync(correlationId, delay, _lookbackRescans, cancellationToken);

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            SafeLog.Try(
                (Logger: _logger, Provider: _providerName, CorrelationId: correlationId, Delay: delay),
                static state => state.Logger.LogDebug(
                    "{Provider} dispatch for correlationId {CorrelationId} revisited its late-commit lookback window moments ago; the window is revisited again in {Delay}.",
                    state.Provider, state.CorrelationId, state.Delay));
        }
    }

    /// <summary>
    /// Correlation ids whose pass failed transiently and that have a rescan pending
    /// (<see cref="ScheduleFailureRescan"/>). Separate from <see cref="_backpressureRescans"/>:
    /// a pending failure rescan must not postpone a backpressure rescan due sooner.
    /// </summary>
    private readonly ConcurrentDictionary<string, byte> _failureRescans = new(StringComparer.Ordinal);

    /// <summary>
    /// Re-signals a targeted scan of <paramref name="correlationId"/>, whose pass failed
    /// transiently, after the wake-down floor (<see cref="WakeDownFullSweepInterval"/>) — never
    /// after the poll interval: an outage too small to trip the breaker (fewer than 8 waiters)
    /// would otherwise retry every failed id on every 250 ms tick, past both sweep throttles.
    /// Only while the full-sweep throttle is longer than that floor; otherwise the next full sweep
    /// comes back for the id first. One pending rescan per id.
    /// </summary>
    private void ScheduleFailureRescan(string correlationId, CancellationToken cancellationToken)
    {
        if (WakeDownFullSweepInterval() is not { } delay
            || CurrentFullSweepInterval() is not { } fullSweepInterval
            || fullSweepInterval <= delay
            || !_failureRescans.TryAdd(correlationId, 0))
        {
            return;
        }

        _ = RescanAfterDelayAsync(correlationId, delay, _failureRescans, cancellationToken);
    }

    private async Task RescanAfterDelayAsync(
        string correlationId,
        TimeSpan delay,
        ConcurrentDictionary<string, byte> pending,
        CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Listener stopping: nothing to rescan for.
        }
        finally
        {
            pending.TryRemove(correlationId, out _);
        }

        if (!cancellationToken.IsCancellationRequested)
            SignalDispatcher(correlationId);
    }

    /// <summary>
    /// Waits until a waiter has acknowledged the published response.
    /// <para>
    /// A live waiter gets <c>DeliveryConfirmationTimeout</c> for that, of a store that answers. Its process needs
    /// the store as much as this one does, and after a standstill it notices later that the store is back: at its
    /// next poll, or when its listener has reconnected. So when the store has failed a poll, or kept one waiting
    /// for a second or more, the time is over only once the store has answered for that long without a break. That
    /// makes the wait longer once: by twice the timeout at most, and by one timeout when the store does not come
    /// back at all. A transport may hold the response for as long as this takes, so it ends when the host stops.
    /// </para>
    /// </summary>
    /// <returns>
    /// <c>true</c> once it is acknowledged; <c>false</c> when it is not, although a waiter had the time for it;
    /// <c>null</c> when the store has not come back by the end, or the host stops before a waiter has had that
    /// time, which says nothing about the waiters.
    /// </returns>
    private async Task<bool?> WaitForAcknowledgementAsync(PendingConfirmation confirmation, CancellationToken cancellationToken)
    {
        // Intervals, so monotonic timestamps: a system clock that is stepped forward must not end the wait. On the
        // injected clock, which a test can drive.
        var timeout = _options.DeliveryConfirmationTimeout;
        var startedAt = _timeProvider.GetTimestamp();
        var wasAway = false;
        long? answeringSince = startedAt; // null while the store does not answer.
        long? extendedAt = null;
        var cameBack = false; // Since then.
        while (true)
        {
            var left = Left();
            if (left > TimeSpan.Zero)
            {
                try
                {
                    // Fast path: an in-process delivery trips the completion and we return without a query. A
                    // WaitAsync, not a delay raced by WhenAny, which would leave its timer and its registration
                    // on the caller's token behind on every publish.
                    var pollInterval = _options.DeliveryConfirmationPollInterval;
                    return await confirmation.Delivered.WaitAsync(left < pollInterval ? left : pollInterval, _timeProvider, cancellationToken).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    // Nothing local within this poll interval; fall through to the store check.
                }
            }
            else if (confirmation.Delivered.IsCompletedSuccessfully)
            {
                return true;
            }

            // Slow path: a delivery in another process only set acked_at, so poll for it. How long the store takes
            // for an answer is judged on the real clock, the one it runs on.
            var askedAt = Stopwatch.GetTimestamp();
            switch (await IsAcknowledgedToleratingTransientFaultsAsync(confirmation.MessageId, cancellationToken).ConfigureAwait(false))
            {
                case true:
                    return true;
                case null:
                    wasAway = true;
                    answeringSince = null;
                    break;
                case false when answeringSince is null || Stopwatch.GetElapsedTime(askedAt) >= MinStoreCallTimeout:
                    wasAway = true;
                    answeringSince = _timeProvider.GetTimestamp();
                    break;
            }

            cameBack |= extendedAt is not null && answeringSince is not null;
            if (left > TimeSpan.Zero)
                continue;
            if (!wasAway)
                return false;

            extendedAt ??= _timeProvider.GetTimestamp();
            if (Left() <= TimeSpan.Zero)
                return (answeringSince is null && !cameBack) || _hostStopping.IsCancellationRequested ? null : false;
        }

        TimeSpan Left()
        {
            if (extendedAt is not { } extended)
                return timeout - _timeProvider.GetElapsedTime(startedAt);
            if (_hostStopping.IsCancellationRequested)
                return TimeSpan.Zero;

            var atMost = (answeringSince is null && !cameBack ? timeout : 2 * timeout) - _timeProvider.GetElapsedTime(extended);
            var ofTheWaiter = answeringSince is { } since ? timeout - _timeProvider.GetElapsedTime(since) : atMost;
            return ofTheWaiter < atMost ? ofTheWaiter : atMost;
        }
    }

    /// <summary>
    /// One acknowledgement poll; <c>null</c> when the store failed it with a transient fault. That does not
    /// fail the publish: the response is stored already, and published again, under a new message id, it would
    /// reach an <c>Until</c> waiter twice. Nothing is lost by polling on: the recovery claim at the end of the
    /// wait decides atomically who gets the response.
    /// </summary>
    private async Task<bool?> IsAcknowledgedToleratingTransientFaultsAsync(Guid messageId, CancellationToken cancellationToken)
    {
        var startedAt = _storeOutages.Now;
        try
        {
            var acknowledged = await _store.IsMessageAcknowledgedAsync(messageId, cancellationToken).ConfigureAwait(false);
            _storeOutages.Answered();
            return acknowledged;
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex))
        {
            _storeOutages.Failed(startedAt);
            SafeLog.Try(
                (Logger: _logger, Error: ex, Provider: _providerName, MessageId: messageId),
                static state => state.Logger.LogDebug(state.Error, "{Provider} delivery-confirmation poll for message {MessageId} failed transiently; polling on.", state.Provider, state.MessageId));
            return null;
        }
    }

    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static void OnWaiterTimeout(object? state)
        => ((IWaiterTimeoutState)state!).Schedule();

    private async Task HandleWaiterTimeoutAsync<T>(
        DbSubscription<T> subscription,
        Activity? activity,
        string correlationId) where T : IAsyncResponsePayload
    {
        // Reported only once the drain confirms the timeout actually won: an in-flight delivery ahead
        // of the drain marker can still hand the waiter its response, and a "timeout" log, span error
        // and counter for a wait that carries a result would be false diagnostics. SafeLog: a throwing
        // provider here would skip the cleanup behind it, and the waiter's subscription, subscriber row
        // and executor would stay registered for good.
        await subscription.DrainThenCleanupCoreAsync(
            deleteRecoveryState: true,
            new TimeoutException($"Timed out waiting for response for correlationId {correlationId}."),
            onTerminalSettled: () =>
            {
                SafeLog.Try(
                    (Logger: _logger, Provider: _providerName, CorrelationId: correlationId),
                    static state => state.Logger.LogWarning("Timed out waiting for {Provider} response for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
                SafeLog.Try(() => AsyncResponseDiagnostics.SetError(activity, "timeout", $"Timed out waiting for response for correlationId {correlationId}."));
                SafeLog.Try(() => AsyncResponseDiagnostics.RecordWaiterTimeout(_activityTag));
            }).ConfigureAwait(false);
    }

    private interface IWaiterTimeoutState
    {
        void Schedule();
    }

    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private sealed class WaiterTimeoutState<T>(
        DbAsyncResponseChannelBase owner,
        DbSubscription<T> subscription,
        Activity? activity,
        string correlationId) : IWaiterTimeoutState where T : IAsyncResponsePayload
    {
        public void Schedule()
            => _ = Task.Run(async () =>
            {
                try
                {
                    await owner.HandleWaiterTimeoutAsync(subscription, activity, correlationId).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // Fire-and-forget: nothing awaits this task, so an escaped fault would vanish.
                    SafeLog.Try(
                        (Logger: owner._logger, Error: ex, Provider: owner._providerName, CorrelationId: correlationId),
                        static state => state.Logger.LogError(state.Error, "Error handling {Provider} waiter timeout for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
                }
            });
    }

    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private sealed class LocalDispatchWorkItem(
        DbAsyncResponseChannelBase owner,
        DbChannelMessage message,
        IReadOnlyList<IDbSubscription> subscriptions,
        CancellationToken cancellationToken,
        ConcurrentDictionary<Guid, byte>? queued = null)
    {
        public async Task InvokeAsync()
        {
            try
            {
                await InvokeCoreAsync().ConfigureAwait(false);
            }
            finally
            {
                // Settled (delivered, seen, or failed into a rewind): a later read may admit the
                // row again, and the seen sets decide from here on.
                queued?.TryRemove(message.Id, out _);
            }
        }

        private async Task InvokeCoreAsync()
        {
            try
            {
                await owner.DispatchMessageToSubscribersAsync(message, subscriptions, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // The channel is stopping — its dispatch token is the only token a work item runs on.
                // Not a delivery failure and nothing left to rescan for; if it escaped,
                // ChannelSerialExecutor would log every item still queued at a graceful shutdown as an
                // executor error.
                SafeLog.Try(
                    (Logger: owner._logger, Provider: owner._providerName, message.CorrelationId),
                    static state => state.Logger.LogDebug(
                        "Local {Provider} response dispatch for correlationId {CorrelationId} stopped with the channel.",
                        state.Provider,
                        state.CorrelationId));
            }
            catch (Exception ex)
            {
                if (owner._subscriptions.TryGetValue(message.CorrelationId, out var group)
                    && owner._dispatchScans.TryGetValue(group, out var scan))
                {
                    // Unmarked before the rewind is asked for: the pass that serves it must be free
                    // to admit this row again.
                    queued?.TryRemove(message.Id, out _);
                    scan.RequestRewind(message.CreatedAtUtc);
                    owner.ScheduleBackpressureRescan(message.CorrelationId, cancellationToken);
                }
                SafeLog.Try(
                    (Logger: owner._logger, Error: ex, Provider: owner._providerName, message.CorrelationId, Hint: owner._localDispatchRetryHint),
                    static state => state.Logger.LogDebug(
                        state.Error,
                        "Local {Provider} response dispatch failed for correlationId {CorrelationId}; {RetryHint}.",
                        state.Provider,
                        state.CorrelationId,
                        state.Hint));
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        CancellationTokenSource? cts;
        Task? listenTask;
        Task? dispatchTask;
        Task? heartbeatTask;
        lock (_listenerGate)
        {
            // Set under the gate so EnsureListenerStarted can never observe "not disposed" and
            // then recreate the CTS/loops this teardown is about to stop.
            _disposed = true;
            cts = _listenerCts;
            listenTask = _listenTask;
            dispatchTask = _dispatchTask;
            heartbeatTask = _heartbeatTask;
            _listenerCts = null;
            _listenTask = null;
            _dispatchTask = null;
            _heartbeatTask = null;
        }

        if (cts is not null)
        {
            // Neither is waited for to the end. The callbacks of the token run one after the other, and a driver's
            // can block: Npgsql opens another connection for its cancel request, and waits for a host that has gone
            // silent. The loops start nothing new from here on.
            var cancelling = cts.CancelAsync();
            var loops = Task.WhenAll(new[] { listenTask, dispatchTask, heartbeatTask }.OfType<Task>());
            var limit = _options.DisposalDrainTimeout < LoopStopLimit ? _options.DisposalDrainTimeout : LoopStopLimit;
            try
            {
                await loops.WaitAsync(limit).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (TimeoutException) when (!loops.IsCompleted)
            {
                SafeLog.Try(
                    (Logger: _logger, Provider: _providerName, Limit: limit),
                    static state => state.Logger.LogWarning(
                        "The {Provider} channel's background loops did not end within {Limit}: the database does not answer. The channel's waiters are ended without waiting for them.",
                        state.Provider, state.Limit));
            }
            catch (Exception ex)
            {
                // A loop that died of anything but the cancellation is reported, never rethrown:
                // escaping here, it would skip every waiter's cleanup below, so their response tasks
                // would never settle and their executors would never be retired at host stop.
                SafeLog.Try(
                    (Logger: _logger, Error: ex, Provider: _providerName),
                    static state => state.Logger.LogError(state.Error, "A {Provider} channel background loop had failed before disposal; cleaning up its waiters anyway.", state.Provider));
            }

            _ = DisposeOnceUnusedAsync(cts, cancelling, loops);
        }

        // Three phases, so teardown is bounded by budgets rather than by the number of waiters.
        // 1) Drain every waiter at once — across ids and among siblings on one id. A drain only
        //    waits for the in-flight delivery on the waiter's executor (no connection), so K
        //    waiters wedged in an Until predicate cost one DisposalDrainTimeout, not K.
        // 2) Clean every waiter up, the subscriber deletes (a pooled connection each) at most
        //    CleanupStoreConcurrency at once, all under ONE deadline armed now. A delete still
        //    queued or running when it lapses is skipped: the row stops counting as a live
        //    subscriber once SubscriberHeartbeatTimeout passes without a heartbeat, which this
        //    disposal has already stopped — the same fate as a delete that fails, or a process
        //    that is killed. Settlement, unlinking, executor retirement and the span's stop run
        //    for every waiter either way.
        // 3) Retire every correlation id's executor at once (each bounded by the registry's own
        //    drain budgets).
        var snapshot = _subscriptions.ToArray();
        var waiters = snapshot.SelectMany(static entry => entry.Value.Values).ToArray();
        await Task.WhenAll(waiters.Select(static subscription => subscription.DrainForDisposalAsync().AsTask())).ConfigureAwait(false);

        try
        {
            _teardownDeadline.CancelAfter(_options.DisposalDrainTimeout);
        }
        catch (ArgumentOutOfRangeException)
        {
            // Unreachable past options validation; an unarmable budget must not skip the waiters'
            // cleanup below, so the deletes then run without a deadline (still gated).
        }

        using (var storeGate = new SemaphoreSlim(CleanupStoreConcurrency, CleanupStoreConcurrency))
            await Task.WhenAll(waiters.Select(subscription => subscription.CleanupForDisposalAsync(storeGate).AsTask())).ConfigureAwait(false);

        var skipped = Interlocked.Exchange(ref _skippedTeardownDeletes, 0);
        if (skipped > 0)
        {
            SafeLog.Try(
                (Logger: _logger, Count: skipped, Provider: _providerName, Record: _subscriberRecordNoun, Budget: _options.DisposalDrainTimeout),
                static state => state.Logger.LogWarning(
                    "Disposal skipped {Count} subscriber {SubscriberRecord} deletes that did not finish within {Budget}; the {Provider} records expire after the subscriber heartbeat timeout.",
                    state.Count, state.Record, state.Budget, state.Provider));
        }

        await Task.WhenAll(snapshot.Select(entry => _executors.RemoveAsync(ChannelName(entry.Key)).AsTask())).ConfigureAwait(false);

        // Retirements for subscriptions that cleaned themselves up (a response landing during
        // shutdown) unlink their correlation id before scheduling, so the loop above never sees
        // them. Awaiting them here is what makes disposal mean "every executor is retired" rather
        // than "every executor still in the map is retired". Their bodies swallow, so this cannot
        // throw; the drain budgets inside RemoveAsync bound how long it can take.
        var retirements = _pendingRetirements.Keys.ToArray();
        if (retirements.Length > 0)
            await Task.WhenAll(retirements).ConfigureAwait(false);

        static async Task DisposeOnceUnusedAsync(CancellationTokenSource source, Task cancelling, Task loops)
        {
            await Task.WhenAll(cancelling, loops).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            source.Dispose();
        }
    }

    /// <summary>
    /// How long the disposal waits for the channel's loops. They end within milliseconds when the database answers,
    /// and within a few seconds when a driver has to give a connection up.
    /// </summary>
    private static readonly TimeSpan LoopStopLimit = TimeSpan.FromSeconds(5);

    /// <summary>Scopes an in-process delivery completion; <see cref="Dispose"/> unregisters it.</summary>
    private protected readonly struct PendingConfirmation(
        DbAsyncResponseChannelBase owner,
        Guid messageId,
        TaskCompletionSource<bool> tcs) : IDisposable
    {
        public Guid MessageId => messageId;
        public Task<bool> Delivered => tcs.Task;

        /// <summary>The published response's correlation id; what decides at the deadline whether anything can recover it.</summary>
        public string? CorrelationId { get; init; }

        public void Dispose() => owner._pendingConfirmations.TryRemove(messageId, out _);
    }

    private protected interface IDbSubscription
    {
        Guid Id { get; }
        DateTimeOffset StartedAtUtc { get; }
        long StartedSeq { get; }
        bool Dropped { get; }
        Func<DbChannelMessage, Task> ProcessUnderContextAsync { get; set; }
        bool HasSeen(Guid messageId);
        bool MarkSeen(Guid messageId);
        void PruneSeen(TimeSpan maxAge);
        Task ProcessAsync(DbChannelMessage message);

        /// <summary>The wait's clean-up, once it has begun.</summary>
        Task? Cleanup { get; }

        /// <summary>What the clean-up's store calls queue for when many waits end at once; <c>null</c> when they need not.</summary>
        SemaphoreSlim? CleanupTurns { set; }

        void FaultIndeterminate(Exception claimFailure, string when);
        void KeepOpenClaim(Guid messageId, Exception claimFailure);
        ValueTask CleanupOnceAsync(bool deleteRecoveryState);
        ValueTask DrainThenCleanupAsync(bool deleteRecoveryState, Exception? terminalIfUndelivered = null);
        ValueTask DrainForDisposalAsync();
        ValueTask CleanupForDisposalAsync(SemaphoreSlim storeGate);
        ValueTask DropLocalAsync(CancellationToken cancellationToken);
    }

    /// <summary>Most characters of a remote failure's message the waiter's activity status quotes.</summary>
    private const int RemoteFailureStatusMaxLength = 512;

    private sealed class DbSubscription<T> : IDbSubscription where T : IAsyncResponsePayload
    {
        private readonly DbAsyncResponseChannelBase _owner;
        private readonly string _correlationId;
        private readonly Func<T, ValueTask<bool>> _completionPredicate;
        private readonly TaskCompletionSource<T> _tcs;
        private readonly Activity? _activity;
        private readonly HashSet<Guid> _seen = [];
        private readonly Queue<(Guid Id, long SeenAt)> _seenOrder = [];
        private readonly object _seenGate = new();

        // Messages whose delivery claim was sent and failed: the store may have applied it, and nobody has
        // found out since. Guarded by _seenGate, because the claim that does find out marks the message seen.
        private Dictionary<Guid, Exception>? _openClaims;
        private int _cleanupStarted;
        private volatile bool _dropped;

        /// <summary>True once cleanup began — the arm-last waiter-timeout guard reads this.</summary>
        internal bool CleanupStarted => Volatile.Read(ref _cleanupStarted) != 0;
        private readonly object _cleanupGate = new();
        private Task? _cleanupTask;
        private bool _recoveryStateDeleted;

        public DbSubscription(
            DbAsyncResponseChannelBase owner,
            string correlationId,
            Guid registrationId,
            DateTimeOffset startedAtUtc,
            long startedSeq,
            Func<T, ValueTask<bool>> completionPredicate,
            TaskCompletionSource<T> tcs,
            Activity? activity)
        {
            _owner = owner;
            _correlationId = correlationId;
            Id = registrationId;
            StartedAtUtc = startedAtUtc;
            StartedSeq = startedSeq;
            _completionPredicate = completionPredicate;
            _tcs = tcs;
            _activity = activity;
            ProcessUnderContextAsync = ProcessAsync;
        }

        public Guid Id { get; }
        public DateTimeOffset StartedAtUtc { get; }
        public long StartedSeq { get; }
        public bool Dropped => _dropped;
        public Func<ValueTask>? TimeoutRegistration { get; set; }
        public CancellationTokenSource? TimeoutCancellation { get; set; }
        public Func<DbChannelMessage, Task> ProcessUnderContextAsync { get; set; }

        public bool HasSeen(Guid messageId)
        {
            lock (_seenGate)
            {
                return _seen.Contains(messageId);
            }
        }

        public bool MarkSeen(Guid messageId)
        {
            lock (_seenGate)
            {
                _openClaims?.Remove(messageId);
                if (!_seen.Add(messageId))
                    return false;

                // Use the local observation time, not the database creation time. This keeps the
                // pruning queue monotonic and avoids immediate eviction when app and DB clocks differ.
                // A monotonic Stopwatch stamp, not the injected clock: an entry stands in for a row the
                // SERVER retains for MessageRetention of real time. A wall clock stepped forward, or a
                // virtual clock a test advanced past the retention, would evict the seen set of a live
                // waiter while the rows are still there, and the last-tick overlap and reconciliation
                // would deliver them again. PruneSeen ages entries on the same Stopwatch.
                _seenOrder.Enqueue((messageId, Stopwatch.GetTimestamp()));
                return true;
            }
        }

        public void PruneSeen(TimeSpan maxAge)
        {
            lock (_seenGate)
            {
                while (_seenOrder.TryPeek(out var entry) && Stopwatch.GetElapsedTime(entry.SeenAt) >= maxAge)
                {
                    _seenOrder.Dequeue();
                    _seen.Remove(entry.Id);
                }
            }
        }

        public async Task ProcessAsync(DbChannelMessage message)
        {
            if (_dropped)
                return;

            var finished = false;
            try
            {
                // JsonSafety, not the raw reader: a parse failure is logged below and handed to the
                // waiter, and the reader's own message quotes inbound property names and dictionary
                // keys (docs/security.md, "never logs a message body"). Size and position only.
                // A header-only sweep row never reaches delivery: the sweep hydrates it first.
                var envelopeJson = message.EnvelopeJson
                    ?? throw new InvalidOperationException($"The {_owner._providerName} channel message {message.Id} reached delivery without its envelope.");
                var envelope = JsonSafety.SafeDeserialize(envelopeJson, AsyncResponseEnvelopeJson.TypeInfo<T>());
                if (envelope is null)
                {
                    finished = true;
                    var error = new JsonException($"Failed to deserialize envelope for correlationId {_correlationId}.");
                    AsyncResponseDiagnostics.SetError(_activity, "deserialize_failure", error.Message);
                    _tcs.TrySetException(error);
                }
                else if (!AsyncResponseEnvelopeSchema.IsReadable(envelope.SchemaVersion))
                {
                    finished = true;
                    var error = new InvalidOperationException(
                        $"Response envelope for correlationId {_correlationId} has schema version {envelope.SchemaVersion}, " +
                        $"which this build does not support (current: {AsyncResponseEnvelopeSchema.Current}).");
                    AsyncResponseDiagnostics.SetError(_activity, "schema_mismatch", error.Message);
                    _tcs.TrySetException(error);
                }
                else if (!envelope.Success)
                {
                    finished = true;
                    var remoteFailure = new Exception(envelope.ExceptionMessage ?? "Unknown error during asynchronous processing.");
                    if (!string.IsNullOrEmpty(envelope.ExceptionStackTrace))
                        remoteFailure.Data["RemoteStackTrace"] = RemoteStackTrace.Cap(envelope.ExceptionStackTrace, _owner._options.MaxRemoteStackTraceLength);
                    // The status quotes a capped, escaped excerpt: the message is REMOTE text (up to
                    // the inbound size limit, CR/LF included), the same exposure the stack trace
                    // cap exists for. The waiter's exception still carries it verbatim.
                    AsyncResponseDiagnostics.SetError(_activity, "remote_failure", DiagnosticText.EscapedExcerpt(remoteFailure.Message, RemoteFailureStatusMaxLength));
                    _tcs.TrySetException(remoteFailure);
                }
                else
                {
                    finished = await _completionPredicate(envelope.Payload!).ConfigureAwait(false);
                    if (finished)
                        _tcs.TrySetResult(envelope.Payload!);
                }
            }
            catch (Exception ex)
            {
                finished = true;
                // Faulted before the log: a throwing provider would otherwise leave the cleanup below
                // to cancel the waiter instead of failing it with the error.
                AsyncResponseDiagnostics.SetError(_activity, ex);
                _tcs.TrySetException(ex);
                SafeLog.Try(
                    (Logger: _owner._logger, Error: ex, Provider: _owner._providerName, CorrelationId: _correlationId),
                    static state => state.Logger.LogError(state.Error, "Error processing {Provider} response for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
            }
            finally
            {
                // Not awaited here: whoever hands the message out awaits it once every waiter of the id has it.
                if (finished)
                    _ = BeginCleanup(deleteRecoveryState: true, storeGate: null);
            }
        }

        /// <summary>
        /// Ends the wait with its outcome unknown: a delivery claim sent for it failed
        /// (<paramref name="when"/> completes that sentence), so the response may already be taken from
        /// the store. Left to the cleanup, the wait would end cancelled, which tells its caller that
        /// nothing was delivered.
        /// </summary>
        public void FaultIndeterminate(Exception claimFailure, string when)
        {
            if (!_tcs.TrySetException(new AsyncResponseIndeterminateDeliveryException(_correlationId, _owner._options.DisposalDrainTimeout)))
                return;

            AsyncResponseDiagnostics.SetError(_activity, "indeterminate_delivery", $"A delivery claim failed {when}.");
            SafeLog.Try(
                (Logger: _owner._logger, Error: claimFailure, Provider: _owner._providerName, CorrelationId: _correlationId, When: when),
                static state => state.Logger.LogWarning(
                    state.Error,
                    "A {Provider} delivery claim for correlationId {CorrelationId} failed {When}, so it is unknown whether the response was taken; faulting the waiter as indeterminate.",
                    state.Provider, state.CorrelationId, state.When));
        }

        /// <summary>
        /// Notes that a delivery claim was sent for this wait and failed. The claim that is made again
        /// settles it (<see cref="MarkSeen"/>); if the wait ends before that, its outcome is unknown.
        /// </summary>
        public void KeepOpenClaim(Guid messageId, Exception claimFailure)
        {
            lock (_seenGate)
            {
                if (!_seen.Contains(messageId))
                    (_openClaims ??= [])[messageId] = claimFailure;
            }
        }

        private Exception? OpenClaim()
        {
            lock (_seenGate)
            {
                return _openClaims?.Values.FirstOrDefault();
            }
        }

        /// <summary>
        /// Task-latched so EVERY caller completes only when the one real cleanup has finished —
        /// a fire-once flag alone would let a disposing waiter racing the timeout return before
        /// the response task was settled.
        /// </summary>
        public ValueTask CleanupOnceAsync(bool deleteRecoveryState) => CleanupLatchedAsync(deleteRecoveryState, storeGate: null);

        /// <summary>
        /// Channel disposal's cleanup, once <see cref="DrainForDisposalAsync"/> ran: keeps the
        /// recovery state, and admits the subscriber delete through <paramref name="storeGate"/>.
        /// </summary>
        public ValueTask CleanupForDisposalAsync(SemaphoreSlim storeGate) => CleanupLatchedAsync(deleteRecoveryState: false, storeGate);

        public Task? Cleanup
        {
            get { lock (_cleanupGate) return _cleanupTask; }
        }

        public SemaphoreSlim? CleanupTurns { private get; set; }

        private ValueTask CleanupLatchedAsync(bool deleteRecoveryState, SemaphoreSlim? storeGate)
        {
            var task = BeginCleanup(deleteRecoveryState, storeGate);
            return task.IsCompletedSuccessfully ? ValueTask.CompletedTask : new ValueTask(task);
        }

        /// <summary>Starts the one clean-up there is, or finds it under way.</summary>
        private Task BeginCleanup(bool deleteRecoveryState, SemaphoreSlim? storeGate)
        {
            lock (_cleanupGate)
            {
                return _cleanupTask ??= CleanupCoreAsync(deleteRecoveryState, storeGate);
            }
        }

        /// <summary>
        /// Dispose-path cleanup: DRAINS the per-correlation serial executor before settling. A
        /// delivery may be mid <c>Until</c>-predicate holding a message the claim already acked;
        /// the marker work item completes only after that in-flight item finished, so by the time
        /// cleanup cancels, the task is either settled by the delivery or genuinely undelivered —
        /// never a cancellation stealing a consumed response. Must NOT be called from dispatch
        /// code (which runs ON the executor): the dispatch-triggered cleanup calls
        /// <see cref="CleanupOnceAsync"/> directly, its task already settled.
        /// <para>
        /// The drain is bounded by <c>DisposalDrainTimeout</c> — a single budget covering marker
        /// ADMISSION too, since a full bounded queue behind a wedged item blocks the enqueue
        /// itself. A lapsed budget must not fall back to the cleanup's cancel: the wedged delivery
        /// holds a message the claim already consumed, and "canceled" would tell a re-attaching
        /// caller nothing was delivered. It faults the task with the explicit indeterminate
        /// contract instead, routing durable flows to a fresh idempotent restart. An enqueue
        /// suppressed by the registry's tombstone is the opposite case — the retired executor
        /// finished everything it ever admitted, so nothing is in flight and the plain cancel
        /// below is truthful. Unless a delivery claim was sent for this wait earlier and its reply was
        /// lost: the store may have applied it, so that ends the wait as indeterminate too.
        /// </para>
        /// <para>
        /// With <paramref name="deleteRecoveryState"/> <c>false</c> the recovery registration stays
        /// armed (channel disposal, and <see cref="IRecoveryRetainingWaiter"/>). A delivery the drain
        /// still lets finish has settled the wait and runs its own cleanup first, which deletes the
        /// registration as usual; and whichever cleanup is latched first decides, so a later call
        /// never deletes what an earlier one kept.
        /// </para>
        /// </summary>
        public ValueTask DrainThenCleanupAsync(bool deleteRecoveryState, Exception? terminalIfUndelivered = null)
            => DrainThenCleanupCoreAsync(deleteRecoveryState, terminalIfUndelivered, onTerminalSettled: null);

        /// <summary>
        /// <see cref="DrainThenCleanupAsync"/> plus <paramref name="onTerminalSettled"/>, invoked
        /// (before the cleanup stops the wait's span) only when <paramref name="terminalIfUndelivered"/>
        /// is what settled the waiter, i.e. it won against any in-flight delivery.
        /// </summary>
        public async ValueTask DrainThenCleanupCoreAsync(bool deleteRecoveryState, Exception? terminalIfUndelivered, Action? onTerminalSettled)
        {
            await DrainAsync(endWait: !deleteRecoveryState).ConfigureAwait(false);

            // Settle AFTER the drain, never before it. A delivery already inside the per-correlation
            // executor may hold a message the claim acked — the publisher was told "delivered" and the
            // watermark excludes it from every later sweep, so it exists nowhere else. Faulted first, a
            // timeout could beat that in-flight delivery and report a consumed response as a timeout;
            // here TrySet loses if the delivery won. (A lapsed drain budget has already faulted the
            // task as indeterminate, and TrySet is a no-op behind it.)
            if (terminalIfUndelivered is not null && _tcs.TrySetException(terminalIfUndelivered))
                onTerminalSettled?.Invoke();

            await CleanupOnceAsync(deleteRecoveryState).ConfigureAwait(false);
        }

        /// <summary>
        /// The drain half of <see cref="DrainThenCleanupAsync"/>: waits (at most one
        /// <c>DisposalDrainTimeout</c>) for any delivery in flight on the waiter's executor, and
        /// faults the waiter as indeterminate when that cannot be proven, or when an earlier delivery
        /// claim is still open (<see cref="KeepOpenClaim"/>). Holds no connection, so
        /// channel disposal runs it for every waiter at once. Never throws.
        /// </summary>
        public ValueTask DrainForDisposalAsync() => DrainAsync(endWait: false);

        /// <summary>
        /// <see cref="DrainForDisposalAsync"/>; with <paramref name="endWait"/> the marker also
        /// drops the subscription, in executor order. A waiter that leaves its recovery
        /// registration armed needs that: a message queued behind the marker is then left
        /// unclaimed, and its publisher routes it to that registration. Dropped only by the
        /// cleanup, which follows on another thread, the subscription could still claim such a
        /// message and then discard it, with its publisher told it had been delivered. (Channel
        /// disposal does not need it: its token stops every new claim.)
        /// </summary>
        private async ValueTask DrainAsync(bool endWait)
        {
            if (Volatile.Read(ref _cleanupStarted) == 0)
            {
                var drainTimeout = _owner._options.DisposalDrainTimeout;
                var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                try
                {
                    using var budget = new CancellationTokenSource(drainTimeout);
                    var accepted = await _owner._executors.EnqueueAsync(_owner.ChannelName(_correlationId), () =>
                    {
                        if (endWait)
                            _dropped = true;
                        drained.TrySetResult();
                        return Task.CompletedTask;
                    }, budget.Token).ConfigureAwait(false);
                    if (accepted)
                        await drained.Task.WaitAsync(budget.Token).ConfigureAwait(false);
                }
                catch (Exception drainEx)
                {
                    // Budget lapse — or an unforeseen drain failure: either way the marker never
                    // ran, so an in-flight delivery cannot be ruled out (only accepted=false
                    // proves the executor finished everything). Settlement unproven means the
                    // cleanup's cancel below would be a false "nothing was delivered" — fault
                    // with the explicit indeterminate contract instead. A TrySetResult from the
                    // late-finishing dispatch loses against this and is dropped; its cleanup
                    // call is a no-op behind the latch. Faulted BEFORE the logs: a logging
                    // provider that throws must not leave the cleanup's cancel to report a
                    // consumed response as "nothing was delivered".
                    AsyncResponseDiagnostics.SetError(_activity, "indeterminate_delivery", "Disposal drain did not prove settlement.");
                    _tcs.TrySetException(new AsyncResponseIndeterminateDeliveryException(_correlationId, drainTimeout));
                    SafeLog.Try(
                        (Logger: _owner._logger, Provider: _owner._providerName, CorrelationId: _correlationId, DrainTimeout: drainTimeout, Error: drainEx),
                        static state =>
                        {
                            state.Logger.LogWarning(
                                "Disposal drain for {Provider} correlationId {CorrelationId} did not prove settlement within {DrainTimeout}; faulting the waiter as indeterminate.",
                                state.Provider, state.CorrelationId, state.DrainTimeout);
                            if (state.Error is not OperationCanceledException)
                                state.Logger.LogDebug(state.Error, "Dispatch drain failed for correlationId {CorrelationId}.", state.CorrelationId);
                        });
                }

                // Nothing is in flight, but a claim that was may have taken the response all the same.
                if (OpenClaim() is { } claimFailure)
                    FaultIndeterminate(claimFailure, "after it had been sent, and the wait ended before another one found out what became of it");
            }
        }

        private async Task CleanupCoreAsync(bool deleteRecoveryState, SemaphoreSlim? storeGate)
        {
            // The flag is kept alongside the task latch: dispatch cores and white-box tests gate
            // on it, and a pre-set flag (test isolation) must keep skipping the network cleanup.
            if (Interlocked.Exchange(ref _cleanupStarted, 1) != 0)
                return;

            // A waiter disposed before any terminal signal must not leave ResponseTask pending
            // forever for callers that hold it directly — the timeout dies with this cleanup, so
            // nothing else could ever complete the task. This also covers channel DisposeAsync at
            // host shutdown, which runs this cleanup over every in-flight subscription and would
            // otherwise hang still-awaiting WaitAsync callers. Cancellation is a no-op after a
            // normal completion, timeout, fault, or a delivery drained by DrainThenCleanupAsync.
            _tcs.TrySetCanceled();

            var turns = storeGate is null ? CleanupTurns : null;
            try
            {
                _dropped = true;
                if (turns is not null)
                    await turns.WaitAsync().ConfigureAwait(false);

                // Delete the recovery state BEFORE removing the subscription (locally and in the
                // subscriber store). In the reverse order a publish landing in the window sees
                // "no subscriber, state present" and fires a spurious recovery callback for a wait
                // that already reached a terminal state. In this order the window shows a
                // subscriber that drops the message — a late or duplicate terminal message is
                // droppable; a resurrected recovery callback is not. (Shutdown/redeploy paths and a
                // waiter that ends before its wait does pass deleteRecoveryState: false and keep
                // the state for lost-subscriber recovery.)
                if (deleteRecoveryState)
                    await DeleteRecoveryStateOnceAsync().ConfigureAwait(false);

                var deletingAt = _owner._storeOutages.Now;
                try
                {
                    await DeleteSubscriberBeforeTeardownDeadlineAsync(storeGate).ConfigureAwait(false);
                    _owner._storeOutages.Answered();
                }
                catch (OperationCanceledException) when (storeGate is not null && _owner._teardownDeadline.IsCancellationRequested)
                {
                    // Cut short by channel disposal's deadline: not a failure. DisposeAsync reports
                    // the count once; the record expires via the heartbeat timeout.
                    Interlocked.Increment(ref _owner._skippedTeardownDeletes);
                }
                catch (Exception ex)
                {
                    _owner.NoteFailedWrite(ex, deletingAt);
                    // Best-effort: an orphaned subscriber record ages out via the heartbeat timeout.
                    SafeLog.Try(
                        (Logger: _owner._logger, Error: ex, Provider: _owner._providerName, Record: _owner._subscriberRecordNoun, CorrelationId: _correlationId),
                        static state => state.Logger.LogError(state.Error, "Failed to delete {Provider} subscriber {SubscriberRecord} for correlationId {CorrelationId}.", state.Provider, state.Record, state.CorrelationId));
                }
            }
            finally
            {
                turns?.Release();

                // Purely local teardown runs no matter which network call above failed — the
                // cleanup latch is already set, so a skipped removal would leak the subscription
                // map entry and the executor until process exit.
                _owner.RemoveSubscription(_correlationId, Id);

                // Schedule the executor retirement on the thread pool; do not await directly —
                // dispatch-loop deliveries run this cleanup ON the executor, and RemoveAsync waits
                // for the executor's drain loop to finish, which would be a circular await.
                // TRACKED, though: RemoveSubscription above already unlinked this correlation id,
                // so DisposeAsync's own retirement loop will not see it, and an untracked
                // retirement could still be inside its 30-second drain budget when the host tears
                // down the logger and exits — logging into a disposed logger, or being killed
                // mid-drain. DisposeAsync awaits whatever is still outstanding here. Retired only
                // once no sibling subscription on this correlation id remains registered: the
                // executor is shared, and the last cleanup out retires it.
                var channelName = _owner.ChannelName(_correlationId);
                _owner.TrackRetirement(Task.Run(async () =>
                {
                    try
                    {
                        await _owner._executors.RetireIfUnreferencedAsync(channelName).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        // SafeLog: DisposeAsync awaits this task and relies on it never faulting.
                        SafeLog.Try(
                            (Logger: _owner._logger, Error: ex, Channel: channelName),
                            static state => state.Logger.LogError(state.Error, "Failed to retire the executor for channel {Channel}.", state.Channel));
                    }
                }));

                if (TimeoutRegistration is not null)
                    await TimeoutRegistration().ConfigureAwait(false);
                TimeoutCancellation?.Dispose();
                AsyncResponseDiagnostics.StopActivity(_activity);
            }
        }

        /// <summary>
        /// Deletes the wait's recovery registration, once. Called by the latched cleanup, and after
        /// it by a registration that lost the latch to channel disposal (CreateResponseWaiterCore).
        /// Never throws.
        /// </summary>
        public async Task DeleteRecoveryStateOnceAsync()
        {
            if (_recoveryStateDeleted)
                return;

            _recoveryStateDeleted = true;
            var deletingAt = _owner._storeOutages.Now;
            try
            {
                await _owner._recoveryStateStore.TryDeleteAsync(_correlationId, Id).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _owner.NoteFailedWrite(ex, deletingAt);
                // Best-effort: the state expires on its own, and a transient store failure must
                // not skip the teardown after it — nor may a logging provider that throws.
                SafeLog.Try(
                    (Logger: _owner._logger, Error: ex, Provider: _owner._providerName, CorrelationId: _correlationId),
                    static state => state.Logger.LogError(state.Error, "Failed to delete {Provider} recovery state for correlationId {CorrelationId}.", state.Provider, state.CorrelationId));
            }
        }

        /// <summary>
        /// The subscriber delete, bounded by the channel's teardown deadline (never armed outside
        /// disposal): through <paramref name="storeGate"/> when disposal runs it, and abandoned —
        /// not awaited — once the deadline lapses, since a store may not honour the token.
        /// </summary>
        private async Task DeleteSubscriberBeforeTeardownDeadlineAsync(SemaphoreSlim? storeGate)
        {
            // Only the cleanups disposal runs itself take the deadline. A waiter's own cleanup
            // keeps its unbounded delete: one latched after disposal read the skipped count (a
            // registration that raced disposal and cleans itself up) would otherwise skip its
            // delete at once and leave an orphan nobody reports.
            if (storeGate is null)
            {
                await _owner._store.DeleteSubscriberAsync(_correlationId, Id, CancellationToken.None).ConfigureAwait(false);
                return;
            }

            var deadline = _owner._teardownDeadline.Token;
            await storeGate.WaitAsync(deadline).ConfigureAwait(false);
            try
            {
                deadline.ThrowIfCancellationRequested();
                // Not on the deadline's own token: a driver's reaction to that can block, and keep the deletes
                // beside this one from ending with the deadline.
                var delete = StoreAttempt<bool>.Begin(DeleteAsync, CancellationToken.None);
                try
                {
                    await delete.Outcome.WaitAsync(deadline).ConfigureAwait(false);
                }
                catch (Exception ex) when (deadline.IsCancellationRequested)
                {
                    throw new OperationCanceledException("The subscriber delete missed the disposal deadline.", ex, deadline);
                }
                finally
                {
                    delete.GiveUp();
                }
            }
            finally
            {
                storeGate.Release();
            }

            async Task<bool> DeleteAsync(CancellationToken token)
            {
                await _owner._store.DeleteSubscriberAsync(_correlationId, Id, token).ConfigureAwait(false);
                return true;
            }
        }

        public async ValueTask DropLocalAsync(CancellationToken cancellationToken)
        {
            _dropped = true;
            await _owner._store.DeleteSubscriberAsync(_correlationId, Id, cancellationToken).ConfigureAwait(false);
        }
    }
}

/// <summary>
/// What this process has seen of its store going away, so that a publish can tell a subscriber count of
/// zero that proves nobody is waiting from one that an outage left behind. A waiter keeps its row alive
/// by renewing it. After an outage longer than the row lasts the count stays at zero until the waiter's
/// next renewal, and a publisher that gets through before it would run the recovery callback of a waiter
/// that is alive.
/// <para>
/// So for a while after an outage a zero proves nothing: for as long as a live waiter may need to renew
/// its row (<see cref="RenewalTime"/>), counted from the store's first answer. It may have come back
/// any time since the last failure, and a process that calls it seldom learns of that late: counted
/// from the failure, the time could be over before the waiters have had any of it. An outage is a
/// stretch without an answer that is long enough to cost a live waiter its row, and in which calls kept
/// failing, or one hung. A failure whose repetition gets through at once is none, whatever came before
/// it: a deadlock, or a pooled connection that was closed in a quiet hour. A process that has never had
/// an answer cannot tell how long the store has been away; there any failure counts.
/// </para>
/// <para>
/// That has to end, or the callback of a waiter that is really gone would never run while the store
/// keeps failing now and then. Outages that follow each other closely share one such while, counted in
/// time the store does answer, and the next one is granted after as much time again.
/// </para>
/// <para>
/// Failed writes are kept apart, and only a write that succeeds ends them. A database that has turned
/// read-only, or whose disk is full, answers every count, and no waiter can renew its row. A process that
/// has nothing to write would never learn that this is over, so before it trusts a zero it tries
/// (<see cref="AWriteFailedLast"/>).
/// </para>
/// <para>
/// Only ordinary calls count as failed or answered. The wake listener has a connection of its own, which
/// can fail alone and work alone (<see cref="ListenerAnswered"/>).
/// </para>
/// </summary>
internal sealed class StoreOutageWatch(DbChannelOptions options, TimeProvider clock)
{
    /// <summary>Failures all within less time than this are one incident, not a store that is away.</summary>
    private static readonly TimeSpan ShortestFailure = TimeSpan.FromMilliseconds(500);

    private readonly object _gate = new();

    // Timestamps of the clock: the last answer to an ordinary call, and to the wake listener.
    private long? _answeredAt;
    private long? _listenerAnsweredAt;
    private Failures _reads;
    private Failures _writes;

    // The end of the last outage (the first answer after it), and how long the store had answered since
    // the first one of its series when it began.
    private long? _endedAt;
    private TimeSpan _answeredInSeries;

    /// <summary>The failed reads, or writes, that no successful one has ended yet.</summary>
    private struct Failures
    {
        public long? Since;
        public long LastAt;

        // The last answer of any kind before them, and the first one after them. A write that fails can be
        // followed by reads that are answered, long before a write succeeds again.
        public long? AnsweredBefore;
        public long? AnsweredAgainAt;
    }

    /// <summary>The time now, for the start of a call that may fail.</summary>
    public long Now => clock.GetTimestamp();

    /// <summary>What a row has left after a heartbeat interval: an outage that costs a live waiter its row lasts at least half of that.</summary>
    private TimeSpan RowLasts => options.SubscriberHeartbeatTimeout - options.SubscriberHeartbeatInterval;

    /// <summary>
    /// How long a live waiter's next renewal may take once the store is back: two heartbeat intervals, 20 s at least,
    /// and never more than what a row has left after an interval (20 s on defaults either way). Its next round is due
    /// within one interval. A heartbeat that failed is repeated within a second, and one that hangs is made again
    /// beside itself within ten (<c>LongestHeartbeatRepeatInterval</c>). It does not grow with
    /// <c>SubscriberHeartbeatTimeout</c>: a publish may have to wait all of it out, and the response, or the job that
    /// publishes it, with it.
    /// </summary>
    private TimeSpan RenewalTime
    {
        get
        {
            var enough = 2 * options.SubscriberHeartbeatInterval;
            if (enough < ShortestRenewalTime)
                enough = ShortestRenewalTime;
            return enough < RowLasts ? enough : RowLasts;
        }
    }

    private static readonly TimeSpan ShortestRenewalTime = TimeSpan.FromSeconds(20);

    /// <summary>
    /// The longest time for which a publish waits while a zero proves nothing. What a live waiter needs on default
    /// options fits (<see cref="RenewalTime"/>), and it is shorter than the 30 s after which some brokers deliver a
    /// message again. It ends a wait that has no other end: while the heartbeats of this very process are refused, each
    /// of them starts the time of the live waiters again.
    /// </summary>
    public static readonly TimeSpan LongestWait = TimeSpan.FromSeconds(25);

    // Since when a zero has proven nothing, as far as anybody has asked. An outage that ends starts it again, because
    // the live waiters have their time from then on.
    private long? _inDoubtSince;
    private long? _reportedAt;

    /// <summary>The store answered an ordinary call; <paramref name="write"/> when the call wrote something.</summary>
    public void Answered(bool write = false)
    {
        var now = Now;
        lock (_gate)
        {
            _answeredAt = now;
            _reads.AnsweredAgainAt ??= now;
            _writes.AnsweredAgainAt ??= now;
            End(ref _reads, now);
            if (write)
                End(ref _writes, now);
        }
    }

    /// <summary>Whether a store that has been silent for this long may have cost a live waiter its row.</summary>
    public bool CostsRows(TimeSpan silence) => silence >= RowLasts / 2;

    /// <summary>
    /// The store answered the wake listener. That counts as an answer as long as no ordinary call has failed
    /// since the last one. Otherwise this returns <c>false</c>: the listener's connection may be the only one
    /// that still works, so the caller has to find out with an ordinary call.
    /// </summary>
    public bool ListenerAnswered()
    {
        lock (_gate)
        {
            if (_reads.Since is not null || _writes is { Since: not null, AnsweredAgainAt: null })
                return false;

            _listenerAnsweredAt = Now;
            return true;
        }
    }

    /// <summary>
    /// Whether the last thing this process tried to write has failed, so that no answered count shows whether
    /// the waiters can renew their rows.
    /// </summary>
    public bool AWriteFailedLast
    {
        get
        {
            lock (_gate)
            {
                return _writes.Since is not null;
            }
        }
    }

    /// <summary>A call that began at <paramref name="startedAt"/> failed for want of the store, or got no answer in time.</summary>
    public void Failed(long startedAt, bool write = false)
    {
        var now = Now;
        lock (_gate)
        {
            ref var failures = ref write ? ref _writes : ref _reads;
            // Writes that failed belong to an incident that is over once the store has answered for a while,
            // although nothing has been written since.
            if (failures.Since is null
                || (failures.AnsweredAgainAt is { } again && clock.GetElapsedTime(again, now) >= options.SubscriberHeartbeatTimeout))
            {
                // What the listener has heard since this call began says nothing about the call: it has hung all
                // the while, in front of a locked table for one, and the waiters' heartbeats with it.
                var answeredBefore = _listenerAnsweredAt is { } heard
                    ? Math.Max(_answeredAt ?? long.MinValue, Math.Min(heard, startedAt))
                    : _answeredAt;
                failures = new Failures { Since = Math.Max(startedAt, _answeredAt ?? startedAt), AnsweredBefore = answeredBefore };
            }

            failures.LastAt = now;
            failures.AnsweredAgainAt = null;
        }
    }

    /// <summary>Whether a live waiter may be missing from the subscriber table because of an outage.</summary>
    public bool RowsMayHaveLapsed() => TimeLeftToRenew() > TimeSpan.Zero;

    /// <summary>For how much longer that may be so; zero when a count can be trusted.</summary>
    public TimeSpan TimeLeftToRenew()
    {
        var now = Now;
        lock (_gate)
        {
            var left = _endedAt is { } endedAt ? RenewalTime - _answeredInSeries - clock.GetElapsedTime(endedAt, now) : TimeSpan.Zero;
            if (IsOutage(_writes, now) && RenewalTime - clock.GetElapsedTime(_writes.AnsweredAgainAt ?? now, now) is var afterWrites && afterWrites > left)
                left = afterWrites;
            if (left <= TimeSpan.Zero)
            {
                _inDoubtSince = null;
                return TimeSpan.Zero;
            }

            _inDoubtSince ??= now;
            return left;
        }
    }

    /// <summary>
    /// Whether a zero has proven nothing for <see cref="LongestWait"/>. That is one time for the whole process: a
    /// publish that comes later does not wait all of it again.
    /// </summary>
    public bool HasTakenTooLong
    {
        get
        {
            lock (_gate)
            {
                return _inDoubtSince is { } since && clock.GetElapsedTime(since) >= LongestWait;
            }
        }
    }

    /// <summary>Whether a publish that waits for it has to say so: one a minute, of the many that may wait after an outage.</summary>
    public bool IsToBeReported()
    {
        var now = Now;
        lock (_gate)
        {
            if (_reportedAt is { } last && clock.GetElapsedTime(last, now) < TimeSpan.FromMinutes(1))
                return false;

            _reportedAt = now;
            return true;
        }
    }

    /// <summary>Lets time pass on the clock that all of this is counted on.</summary>
    public Task DelayAsync(TimeSpan delay, CancellationToken cancellationToken) => Task.Delay(delay, clock, cancellationToken);

    private bool IsOutage(in Failures failures, long now)
        => failures.Since is { } since
           && (failures.AnsweredBefore is not { } answeredBefore
               || (clock.GetElapsedTime(since, failures.LastAt) >= ShortestFailure
                   && clock.GetElapsedTime(answeredBefore, failures.AnsweredAgainAt ?? now) >= RowLasts / 2));

    private void End(ref Failures failures, long now)
    {
        if (IsOutage(failures, now))
        {
            // One that ran into the last one (reads and writes fail together) has no answered time between.
            var answered = _endedAt is { } endedAt
                ? _answeredInSeries + TimeSpan.FromTicks(Math.Max(0, clock.GetElapsedTime(endedAt, failures.Since!.Value).Ticks))
                : TimeSpan.MaxValue;
            _answeredInSeries = answered < 2 * RenewalTime ? answered : TimeSpan.Zero;
            var end = failures.AnsweredAgainAt ?? now;
            _endedAt = Math.Max(_endedAt ?? end, end);
            _inDoubtSince = null;
        }

        failures = default;
    }
}
