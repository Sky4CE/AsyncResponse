using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;

namespace AsyncResponse.Channels.NATS;

/// <summary>
/// NATS-backed response channel:
/// <list type="bullet">
/// <item><description>Delivers responses over NATS Core request/reply on a subject keyed by
/// correlation id: a waiter subscribes and acks each message, and the publisher requests so the NATS
/// "no responders" signal reports precisely when nobody is listening.</description></item>
/// <item><description>Persists <see cref="RecoveryState"/> in a JetStream Key-Value bucket so a
/// response arriving after the waiter died (e.g. a redeploy) is routed through the lost-subscriber
/// dispatcher, which asks the payload's OnRecovery and invokes the resume or failure
/// callback with the materialized payload (or keeps the registration armed for a checkpoint).</description></item>
/// </list>
/// </summary>
internal sealed class NatsAsyncResponseChannel : IAsyncResponsePublisher, IRawAsyncResponsePublisher, IRecoverableAsyncResponseSubscriber, IActiveSubscriberProbe, IResponseChannelStartupProbe, IAsyncDisposable, IDisposable
{
    private readonly INatsResponseChannelClient _client;
    private readonly IRecoveryStateStore _recoveryStateStore;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly LostSubscriberCallbackDispatcher _lostSubscriberDispatcher;
    private readonly NatsSubjectSchema _subjects;
    private readonly NatsAsyncResponseChannelOptions _options;
    private readonly ILogger<NatsAsyncResponseChannel> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly CancellationToken _hostStopping;

    /// <summary>Creates a NATS-backed async-response channel.</summary>
    public NatsAsyncResponseChannel(
        IServiceScopeFactory scopeFactory,
        INatsResponseChannelClient client,
        IRecoveryStateStore recoveryStateStore,
        IOptions<NatsAsyncResponseChannelOptions> options,
        AsyncResponseContextPropagation propagation,
        ILogger<NatsAsyncResponseChannel> logger,
        TimeProvider? timeProvider = null,
        IHostApplicationLifetime? hostLifetime = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _hostStopping = hostLifetime?.ApplicationStopping ?? CancellationToken.None;
        _options = options.Value;
        _options.Validate();
        _client = client;
        _recoveryStateStore = recoveryStateStore;
        _propagation = propagation;
        _subjects = new NatsSubjectSchema(_options.SubjectPrefix);
        _logger = logger;
        _lostSubscriberDispatcher = new LostSubscriberCallbackDispatcher(scopeFactory, propagation, logger, _timeProvider);
        _owedDeletes = new OwedDeletes(logger, "NATS", _timeProvider);

        // The liveness probe's post-reconnect grace follows the connection's own reconnects (see
        // ReconnectGrace), and so do the deletes that failed while it was away. The registration lives as
        // long as the client: both are container singletons, and disposing the client unhooks the
        // connection events behind it.
        _ = client.WatchReconnects(() =>
        {
            Volatile.Write(ref _reconnectedAt, _timeProvider.GetTimestamp());
            Interlocked.Exchange(ref _connectionIsBack, NewSignal()).TrySetResult();
        });

        // Recovery keys are not scoped by SubjectPrefix, so a prefix chosen to isolate a
        // deployment isolates its response subjects but not its registrations: every deployment
        // left on the default bucket shares one keyspace.
        if (!string.Equals(_options.SubjectPrefix, NatsAsyncResponseChannelOptions.DefaultSubjectPrefix, StringComparison.Ordinal)
            && string.Equals(_options.RecoveryBucket, NatsAsyncResponseChannelOptions.DefaultRecoveryBucket, StringComparison.Ordinal))
        {
            SafeLog.Try(() => _logger.LogWarning(
                "The NATS channel's SubjectPrefix is '{SubjectPrefix}' but its RecoveryBucket is still the default '{RecoveryBucket}'. Recovery registrations are keyed by correlation id only, " +
                "so every deployment sharing this bucket sees the others' registrations (their long waits reported as stale by each watchdog, a shared correlation id's registration consumed by the wrong one). " +
                "Give each deployment its own RecoveryBucket as well.",
                _options.SubjectPrefix,
                _options.RecoveryBucket));
        }
    }

    /// <summary>
    /// Reports — once per channel — a wait that outlives its own registration. The registration is
    /// saved once and never refreshed, and the KV bucket's <c>MaxAge</c> (= RecoveryStateExpiry, fixed
    /// when the bucket was created) removes it then whatever expiry it carries, so the tail of a longer
    /// wait has no recovery: a response landing there after the waiter's process died finds no
    /// registration and is acknowledged and dropped. Warned rather than refused: a live waiter still
    /// receives its response, and a refusal would break durable-flow steps whose own timeout
    /// (DefaultStepTimeout, an explicit step timeout) is longer than the expiry, although only the
    /// recovery of their tail is at stake.
    /// </summary>
    private void WarnIfWaitOutlivesRegistration(TimeSpan timeout)
    {
        if (timeout <= _options.RecoveryStateExpiry || Interlocked.Exchange(ref _warnedWaitOutlivesRegistration, 1) != 0)
            return;

        SafeLog.Try((Logger: _logger, Timeout: timeout, Expiry: _options.RecoveryStateExpiry), static s => s.Logger.LogWarning(
            "A NATS channel wait with timeout {Timeout} outlives its recovery registration: the KV bucket's MaxAge ({RecoveryStateExpiry}, NatsAsyncResponseChannelOptions.RecoveryStateExpiry) " +
            "removes it first, so a response arriving after that point for a waiter whose process died is dropped instead of recovered. Raise RecoveryStateExpiry (recreating the bucket) or shorten the timeout. " +
            "Reported once per channel.",
            s.Timeout,
            s.Expiry));
    }

    private int _warnedWaitOutlivesRegistration;

    /// <summary>
    /// Refuses the host start while a JetStream stream captures the channel's response subjects. Such a stream
    /// stores every response, for its own consumers as well, and acknowledges it, so NATS never reports "no
    /// responders": a response whose waiter is gone cannot be told from a delivered one, and is not
    /// recovered. At the start and not at a wait, because a rollout then stops at its first host. A plain
    /// subscriber does similar harm, and so does a user that may not hear the answers to its requests; both can be
    /// over in a minute, so they are reported and refuse nothing.
    /// </summary>
    async Task IResponseChannelStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
    {
        if (_client.IsDeafToItself)
        {
            throw new InvalidOperationException(
                "NatsOpts.Echo is false on the connection that the NATS channel uses, so the server keeps the responses this process publishes from its own waiters: it reports that nobody listens, and the recovery callback runs beside the live waiter. " +
                "Leave Echo at true, its default, and give code that needs false a connection of its own.");
        }

        if (_client.InboxPrefix is { Length: > 0 } prefix && !prefix.StartsWith("_INBOX", StringComparison.Ordinal))
        {
            SafeLog.Try((Logger: _logger, Prefix: prefix), static state => state.Logger.LogWarning(
                "The connection that the NATS channel uses has the InboxPrefix {InboxPrefix}. Hosts of this application whose connections have another one do not take it for an inbox, and do not acknowledge the responses that this host publishes: " +
                "each takes DeliveryConfirmationTimeout and up to 2 more seconds, and counts as delivered without a proof. Let the prefix begin with _INBOX_, for example _INBOX_worker. This does not matter when every host has this very prefix.",
                state.Prefix));
        }

        NatsSubjectCapture? capture;
        try
        {
            capture = await _client.FindCapturingStreamAsync(_subjects.AnyResponseSubject, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(() => _logger.LogWarning(
                ex,
                "Could not ask NATS at startup whether a JetStream stream captures the channel's response subjects {Subject}; continuing. If one does, it is reported as soon as it answers a response, " +
                "and responses whose waiters are gone are redelivered instead of recovered. The check needs a reachable server with JetStream, and a user that may publish to $JS.API.STREAM.LIST and subscribe to its inbox.",
                _subjects.AnyResponseSubject));

            // The check has tried to connect. While the server is away, the next question would only hold up the start.
            if (_client.IsDisconnected)
                return;
            capture = null;
        }

        if (capture is { } found)
        {
            throw new InvalidOperationException(
                $"JetStream stream '{found.Stream}' captures '{found.Subject}' and with it the NATS channel's response subjects '{_options.SubjectPrefix}.response.>'. " +
                "It stores every response and answers in place of the waiters, so responses whose waiter is gone cannot be recovered. " +
                $"Take these subjects out of the stream, or give the channel a {nameof(NatsAsyncResponseChannelOptions)}.{nameof(NatsAsyncResponseChannelOptions.SubjectPrefix)} that no stream captures.");
        }

        await WarnIfNobodyCannotBeHeardAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Recovery rests on one answer of the server: "no responders". Asks for it once, on a response subject that no
    /// waiter uses. Later on each response that nobody has acknowledged asks again.
    /// </summary>
    private async Task WarnIfNobodyCannotBeHeardAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (!await _client.MissesNoRespondersAsync(_subjects.AnyResponseSubject, cancellationToken).ConfigureAwait(false))
                return;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            // The warning about the streams has said that the server cannot be asked.
            SafeLog.Try((Logger: _logger, Error: ex), static state => state.Logger.LogDebug(state.Error, "Could not ask NATS at startup whether anybody listens on a response subject that no waiter uses."));
            return;
        }

        SafeLog.Try((Logger: _logger, _options.SubjectPrefix, _client.InboxPrefix), static state => state.Logger.LogWarning(
            "NATS does not tell this host when nobody listens: a message to a subject below {SubjectPrefix}.response that no waiter uses was not answered with \"no responders\". Either something other than the channel's waiters listens there " +
            "(a wildcard subscription such as nats sub \">\", an audit service), or this host's NATS user may not subscribe to its inbox ({InboxPrefix}.>), where the answers arrive. " +
            "Until that is changed, a response whose waiter is gone is not recovered but handed back for redelivery. Keep other listeners off {SubjectPrefix}.response.>, and grant the user its inbox or set NatsOpts.InboxPrefix to the one it may use.",
            state.SubjectPrefix,
            state.InboxPrefix ?? "_INBOX",
            state.SubjectPrefix));
    }

    private readonly Throttle _endedSubscriptions = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// For a wait whose subscription the server has ended (its permission was withdrawn, or is missing since a
    /// reconnect), and which has callbacks. Its request has been sent, so it does not fail: that would delete the
    /// registration, and make a flow undo the step or send the request again. The response is recovered instead.
    /// </summary>
    private void ReportEndedSubscription(string correlationId, Exception refusal)
    {
        if (!_endedSubscriptions.TryPass())
            return;

        SafeLog.Try((Logger: _logger, Refusal: refusal.Message, CorrelationId: correlationId), static state => state.Logger.LogError(
            "{Refusal} The server has ended the subscription of a wait (correlationId {CorrelationId}), so this process does not hear its response any more. The wait goes on, and whoever publishes the response recovers it through the wait's callbacks. " +
            "Reported once a minute, for all waits.",
            state.Refusal,
            state.CorrelationId));
    }

    // The correlation ids that WarnNobodyAcknowledged has named. Forgotten all at once when there are
    // many: a second line for one of them is no harm.
    private const int MaxRememberedUnacknowledged = 1_000;
    private readonly ConcurrentDictionary<string, bool> _warnedUnacknowledged = new(StringComparer.Ordinal);

    /// <summary>
    /// Says that a response counts as delivered although nobody acknowledged it, once per correlation id.
    /// The waiter may only be busy. If it is not there any more, nothing else will ever tell.
    /// </summary>
    private void WarnNobodyAcknowledged(string correlationId, string subject)
    {
        if (_warnedUnacknowledged.Count >= MaxRememberedUnacknowledged)
            _warnedUnacknowledged.Clear();
        if (!_warnedUnacknowledged.TryAdd(correlationId, true))
            return;

        SafeLog.Try((Logger: _logger, CorrelationId: correlationId, Subject: subject), static state => state.Logger.LogWarning(
            "Nobody acknowledged the response for correlationId {CorrelationId}, although something listens on {Subject}, so it counts as delivered. That is right when the waiter is only busy. " +
            "The response is lost when the waiter's host vanished without closing its connection, or when what listens is no waiter but a subscriber on this very subject. Reported once per correlation id.",
            state.CorrelationId,
            state.Subject));
    }

    /// <summary>Longest excerpt of a remote failure message copied into the wait span's status.</summary>
    private const int MaxRemoteFailureStatusLength = 256;

    /// <summary>The longest wait for one round trip to the server when a wait is handed over.</summary>
    private static readonly TimeSpan LongestDrain = TimeSpan.FromSeconds(2);

    // ---------------------------------------------------------------------------------------
    // IAsyncResponseSubscriber / IRecoverableAsyncResponseSubscriber

    /// <inheritdoc/>
    public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(
        string correlationId,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(correlationId, resumeCallback: null, failureCallback: null, completionPredicate, timeout);

    /// <inheritdoc/>
    public Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback = null,
        ReflectionCallDto? failureCallback = null,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(correlationId, resumeCallback, failureCallback, completionPredicate, timeout);

    /// <summary>
    /// The public <c>ResponseTask</c> surface: internal loop-fault settlements are marked with
    /// <see cref="NatsConsumeLoopException"/> so registration can abort atomically, but callers observe
    /// the original exception.
    /// </summary>
    private static async Task<T> UnwrapConsumeLoopFaults<T>(Task<T> task) where T : IAsyncResponsePayload
    {
        try
        {
            return await task.ConfigureAwait(false);
        }
        catch (NatsConsumeLoopException loopFault)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(loopFault.InnerException!).Throw();
            throw; // unreachable
        }
    }

    private async Task<IAsyncResponseWaiter<T>> CreateResponseWaiterCore<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback,
        ReflectionCallDto? failureCallback,
        Func<T, ValueTask<bool>>? completionPredicate,
        TimeSpan? timeout) where T : IAsyncResponsePayload
    {
        CorrelationIdGuard.ThrowIfUnusable(correlationId);

        // Recovery callbacks only make sense if the payload can say whether a late response should
        // resume or fail the flow. On this durable channel that decision is real (it survives a
        // redeploy), so require the override rather than letting the conservative default silently
        // route every recovered response to the failure callback.
        if ((resumeCallback is not null || failureCallback is not null)
            && !AsyncResponsePayloadReflection.OverridesOnRecovery(typeof(T)))
        {
            throw new InvalidOperationException(
                $"Payload type '{typeof(T)}' registers lost-subscriber recovery callbacks on the NATS channel " +
                $"but does not override {nameof(IAsyncResponsePayload)}.{nameof(IAsyncResponsePayload.OnRecovery)}(). " +
                "Override it to declare what each response does to the flow — RecoveryAction.Resume, " +
                "RecoveryAction.Fail, or RecoveryAction.KeepWaiting for non-terminal checkpoints; the durable " +
                "channel needs this to route a response that arrives after the waiter was lost.");
        }

        // default: first envelope completes the wait
        completionPredicate ??= _ => new ValueTask<bool>(true);

        // Default timeout aligned with the recovery-state expiry: an infinite wait is never
        // meaningful, because once the recovery state expires the correlation id has no recovery
        // anyway. Timing out routes the flow through its normal failure handling instead of
        // leaving it stuck forever.
        timeout ??= _options.DefaultTimeout ?? _options.RecoveryStateExpiry;
        // BEFORE any side effect: an unsupported resolved timeout (non-positive, or past the ~49.7-day
        // BCL timer ceiling) would otherwise surface only when the timer is armed, after the
        // subscription and the recovery state exist, and leak both. A zero would time out a fully
        // registered waiter at once.
        AsyncResponseChannelOptions.EnsureWaiterTimeoutSupported(timeout.Value);
        WarnIfWaitOutlivesRegistration(timeout.Value);

        var storedCorrelationId = correlationId;
        // Capture the subscribe-time ExecutionContext so app AsyncLocals (trace, principal, logging
        // scope) flow into the message handler, which runs on a background consume-loop thread.
        var capturedContext = ExecutionContext.Capture();
        var subject = _subjects.ResponseSubject(correlationId);

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.wait", correlationId: correlationId);
        activity?.SetTag("asyncresponse.channel", "nats");
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));
        activity?.SetTag("asyncresponse.timeout_seconds", timeout.Value.TotalSeconds);

        SafeLog.Try((_logger, correlationId, Timeout: timeout.Value), static s =>
        {
            if (s._logger.IsEnabled(LogLevel.Debug))
                s._logger.LogDebug("Waiting for response on correlationId {CorrelationId} with timeout {Timeout}.", s.correlationId, s.Timeout);
        });

        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var registrationId = Guid.NewGuid();

        // Single-use cancellation token implementing the timeout. Armed only after subscribe + recovery
        // save succeed, but its callback is registered first so a very fast terminal message cleans up safely.
        // Clock-injected (DbChannelShared parity): CancelAfter on a default CTS is bound to the
        // system clock, so a virtual clock could never fire a production-sized waiter timeout.
        var cancellationTokenSource = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _timeProvider);
        CancellationTokenRegistration timeoutRegistration = default;
        INatsChannelSubscription? subscription = null;

        // The subscription's lifetime, deliberately NOT the timeout source: NATS.Net ends a
        // subscription the moment its subscribe token is cancelled, so a subscription bound to the
        // timeout would lose its server-side interest at CancelAfter — before the drain below has
        // deleted the recovery registration. A publish landing in that window would see "no responders,
        // registration present" and run a recovery callback while the waiter reports a timeout.
        // Cancelled only as the teardown backstop.
        var subscriptionLifetime = new CancellationTokenSource();

        // -------------------------------------------------------------------------
        // Local: CleanupOnceAsync — ends the stream (which ends the consume loop), deletes
        // recovery state, and tears down the timeout, exactly once.
        int cleanupStarted = 0;
        int teardownBudgetSpent = 0;
        int registrationDeleted = 0;
        int deleteOwed = 0;
        int registrationStored = 0;
        Task? drainDelete = null;
        int recoveryKept = 0;
        int deleteUnawaited = 0;
        int overloaded = 0;
        var subscriptionTornDown = false;
        var cleanupGate = new object();
        Task? cleanupTask = null;
        var streamEndGate = new object();
        Task? streamEndTask = null;
        var consumeLoop = Task.CompletedTask;

        // The ONE place the server-side subscription is disposed: the drain and the latched cleanup
        // both need the stream ended (whichever runs first), and one teardown serves both. TASK-latched
        // and NEVER-faulting: its failure is logged here exactly once, no matter how many latched
        // callers observe the task — and a caller that abandoned its bounded wait still gets the late
        // outcome recorded instead of it dying as a TaskScheduler.UnobservedTaskException. Callers read
        // "completed with subscriptionTornDown false" as teardown failure and backstop-cancel (the
        // cleanup core's finally, safe only after the timeout registration is gone).
        Task EndStreamOnce()
        {
            lock (streamEndGate)
            {
                return streamEndTask ??= EndStreamCoreAsync();
            }
        }

        async Task EndStreamCoreAsync()
        {
            if (subscription is null)
                return;

            try
            {
                // Handed over, the wait goes on elsewhere. A response that the server had sent here before it read the
                // UNSUB counts as delivered with its publisher, so it is still waited for.
                if (Volatile.Read(ref recoveryKept) != 0)
                    await subscription.DrainAsync(_options.DisposalDrainTimeout / 2 < LongestDrain ? _options.DisposalDrainTimeout / 2 : LongestDrain).ConfigureAwait(false);
                else
                    await subscription.DisposeAsync().ConfigureAwait(false);
                subscriptionTornDown = true;
                SafeLog.Try((_logger, subject), static state => state._logger.LogDebug("Unsubscribed from subject {Subject}.", state.subject));
            }
            catch (Exception teardownEx)
            {
                SafeLog.Try(() => _logger.LogError(teardownEx, "Error during cleanup for subject {Subject}.", subject));
            }
        }

        // Task-latched so EVERY caller completes only when the one real cleanup has finished: a
        // fire-once int latch would let a second caller (a disposing waiter racing the timeout) return
        // before the task is settled. The core itself never waits on the consume loop: draining happens
        // BEFORE the latch (DrainThenCleanupAsync), because the loop's own finally also enters this
        // latch — a join inside the core would make the loop await a core that is joining the loop.
        // answered: a delivery ended the wait, so its registration goes even where the wait was being
        // given up with recovery kept.
        ValueTask CleanupOnceAsync(bool answered = false)
        {
            Task task;
            lock (cleanupGate)
            {
                task = cleanupTask ??= CleanupCoreAsync(answered);
            }

            return task.IsCompletedSuccessfully ? ValueTask.CompletedTask : new ValueTask(task);
        }

        // Dispose-path cleanup: DRAINS the in-flight delivery before settling. The consume loop may be
        // mid Until-predicate holding a terminal message it has acknowledged; ending the stream and
        // joining the loop guarantees that by the time the latched core cancels, the task is either
        // settled by that delivery or genuinely undelivered. Never called from the loop itself —
        // loop-invoked cleanup uses CleanupOnceAsync directly, its task already settled by the terminal
        // dispatch.
        //
        // One DisposalDrainTimeout budget covers BOTH steps — a wedged client library can hang the
        // subscription dispose just as a wedged Until predicate can hang the loop join. The core's
        // cancel is only truthful once the JOIN below has proven the loop ended; any drain outcome
        // short of that — budget lapse, anything unforeseen — leaves a delivery possibly mid-predicate
        // holding a message already consumed from the stream, and "canceled" would tell a re-attaching
        // caller nothing was delivered. Those paths fault the task with the explicit indeterminate
        // contract instead (routing durable flows to a fresh idempotent restart) and cancel the
        // subscription token so the loop still ends once the predicate returns. (A teardown FAILURE
        // does not throw: the latched teardown logs it and leaves subscriptionTornDown false, so the
        // drain backstop-cancels and still proves settlement through the join.)
        //
        // waiterHandedOut is false only on the two registration-failure paths: no waiter was ever
        // returned, so nothing observes the task. There a lapse must not fault it indeterminate —
        // the fault would surface only as an UnobservedTaskException, and its Warning and span
        // status would report a delivery question about a wait that never started — and the
        // cleanup core settles it Canceled instead.
        async ValueTask DrainThenCleanupAsync(Exception? terminalIfUndelivered = null, bool waiterHandedOut = true, Action? onTerminalSettled = null)
        {
            if (Volatile.Read(ref cleanupStarted) == 0)
            {
                var drainTimeout = _options.DisposalDrainTimeout;
                var streamEndStarted = false;
                try
                {
                    using var budget = new CancellationTokenSource(drainTimeout);

                    // Delete the recovery registration FIRST, while the subscription is still live —
                    // the same "delete before unsubscribe" order the cleanup core keeps, for the same
                    // reason. This drain ends the stream before the core runs, so a delete left to the
                    // core would come after the UNSUB: a publish landing in between would see "no
                    // responders, registration present" and run a recovery callback while this waiter
                    // reports a timeout (or is cancelled). In this order the response reaches the live
                    // subscription instead.
                    //
                    // Inside the drain budget: during an outage the KV delete waits for the connection
                    // to come back, and awaited unbounded it would hold a timed-out waiter's
                    // ResponseTask pending for the whole outage. On a lapse registrationDeleted stays
                    // unset, and the cleanup core waits a bounded while more on THIS attempt — never a
                    // second delete beside it — after the waiter is settled, before the stream ends
                    // (the attempt never faults: it logs its own failure). A second drain — a dispose
                    // arriving while the timeout's drain still waits here, with cleanup not yet started
                    // — joins the same attempt too (see DeleteRegistrationOnceAsync).
                    //
                    // Not deleted at all when recovery is kept: a publish landing after the UNSUB is
                    // meant to find it. Nor here when nobody is to wait for it: the cleanup core issues
                    // it then.
                    if (Volatile.Read(ref recoveryKept) == 0 && Volatile.Read(ref deleteUnawaited) == 0)
                    {
                        var deleteAttempt = DeleteRegistrationOnceAsync();
                        await deleteAttempt.WaitAsync(budget.Token).ConfigureAwait(false);
                    }

                    // ONE budget for the whole disposal: the latched cleanup below skips its own
                    // teardown wait when a drain already spent this budget on the same latched teardown
                    // task — a second full wait there would make disposal take double the configured
                    // DisposalDrainTimeout.
                    Volatile.Write(ref teardownBudgetSpent, 1);
                    streamEndStarted = true;
                    await EndStreamOnce().WaitAsync(budget.Token).ConfigureAwait(false);

                    // A failed teardown surfaces as "completed, subscriptionTornDown false" (the
                    // latched core logged it): backstop-cancel so the loop still ends, then FALL
                    // THROUGH to the join. A failed teardown proves nothing about a delivery
                    // mid-predicate, and without the join the cleanup could cancel a response the
                    // stream has already handed over.
                    if (!subscriptionTornDown && subscription is not null)
                        await DisarmThenCancelSubscriptionTokenAsync().ConfigureAwait(false);

                    // Settlement is PROVEN only by the loop having ended within the remaining
                    // budget — either it settled the task with the in-flight delivery, or it
                    // ended with nothing in flight and the cleanup's cancel below is truthful.
                    await consumeLoop.WaitAsync(budget.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!streamEndStarted && consumeLoop.IsCompleted)
                {
                    // The delete lapsed with nothing that could be in flight — no subscription
                    // (an abandoned registration) or a loop that already ended — so there is no
                    // settlement to prove. The cleanup core waits on the delete a while longer.
                    SafeLog.Try(() => _logger.LogDebug(
                        "Deleting the recovery registration for correlationId {CorrelationId} did not complete within {DrainTimeout}; the cleanup waits on it a while longer.",
                        correlationId, drainTimeout));
                }
                catch (Exception drainEx)
                {
                    if (waiterHandedOut)
                    {
                        // A TrySetResult from the late-finishing delivery loses against this and
                        // is dropped; the loop's own cleanup call is a no-op behind the latch. The
                        // non-cancellation exception case is unforeseen infrastructure failure —
                        // settlement is equally unproven there, so it must not fall back to cancel.
                        // Reported only when the fault wins (Redis parity): a delivery that landed
                        // its result first makes this a no-op, and a Warning/error span would lie.
                        if (tcs.TrySetException(new AsyncResponseIndeterminateDeliveryException(correlationId, drainTimeout)))
                        {
                            AsyncResponseDiagnostics.SetError(activity, "indeterminate_delivery", "Disposal drain did not prove settlement.");
                            SafeLog.Try(() => _logger.LogWarning(
                                "Disposal drain for correlationId {CorrelationId} did not prove settlement within {DrainTimeout}; faulting the waiter as indeterminate.",
                                correlationId, drainTimeout));
                        }
                    }
                    else
                    {
                        SafeLog.Try(() => _logger.LogDebug(
                            "Cleanup of the failed registration for correlationId {CorrelationId} did not finish within {DrainTimeout}; no waiter was handed out, so it ends canceled.",
                            correlationId, drainTimeout));
                    }

                    if (drainEx is not OperationCanceledException)
                        SafeLog.Try(() => _logger.LogDebug(drainEx, "Disposal drain failed for subject {Subject}.", subject));

                    // A lapse inside the delete leaves the registration in place: cancelling the
                    // subscription now would unsubscribe before it is gone — the window the delete
                    // runs first to close. The cleanup core waits on that delete (bounded), then
                    // ends the stream; only the timeout registration is disarmed here.
                    if (streamEndStarted)
                        await DisarmThenCancelSubscriptionTokenAsync().ConfigureAwait(false);
                    else
                        await timeoutRegistration.DisposeAsync().ConfigureAwait(false);
                }
            }

            // Settle AFTER the drain, never before it. The consume loop may already hold a message the
            // subscription received — the publisher was told "delivered", so it exists nowhere else.
            // Faulted first, a timeout could beat that in-flight delivery and report a consumed
            // response as a timeout; here TrySet loses if the delivery won. (A lapsed drain budget has
            // already faulted the task as indeterminate above, and TrySet is a no-op behind it.)
            if (terminalIfUndelivered is not null && tcs.TrySetException(terminalIfUndelivered))
                onTerminalSettled?.Invoke();

            await CleanupOnceAsync().ConfigureAwait(false);
        }

        // IRecoveryRetainingWaiter: a dispose that leaves the registration for a response still to
        // come. The mark is never taken back, so neither a timeout firing during this drain nor a
        // later dispose deletes what was kept; only a delivery that still ends the wait does.
        ValueTask DrainThenCleanupKeepingRecoveryAsync()
        {
            Volatile.Write(ref recoveryKept, 1);
            return DrainThenCleanupAsync();
        }

        async Task CleanupAbandonedRegistrationAsync()
        {
            try
            {
                await DrainThenCleanupAsync(waiterHandedOut: false).ConfigureAwait(false);
            }
            catch (Exception cleanupEx)
            {
                // Fire-and-forget: nothing awaits this task, so an escaped fault would vanish.
                SafeLog.Try(() => _logger.LogError(cleanupEx, "Cleanup of the abandoned registration for correlationId {CorrelationId} failed.", correlationId));
            }
        }

        async ValueTask DisarmThenCancelSubscriptionTokenAsync()
        {
            // Disarm the waiter-timeout registration BEFORE the backstop cancel: this runs on
            // disposal paths, and a timeout firing behind it would stamp a spurious
            // TimeoutException plus a waiter-timeout metric onto a disposal that is not a timeout.
            // Idempotent with the cleanup core's own registration disposal.
            await timeoutRegistration.DisposeAsync().ConfigureAwait(false);
            try
            {
                subscriptionLifetime.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Cleanup already ran and disposed the source; the loop is ending regardless.
            }
        }

        // Never fails: a transient store failure must not skip the subscription teardown that
        // follows, and a delete that failed is repeated in the background. Marked once it succeeded
        // so the cleanup core does not repeat a delete the drain already made.
        async Task TryDeleteRegistrationAsync()
        {
            try
            {
                await DeleteRegistrationAsync(correlationId, registrationId, CancellationToken.None).ConfigureAwait(false);
                Volatile.Write(ref registrationDeleted, 1);
            }
            catch (Exception ex)
            {
                OweDelete(ex);
            }
        }

        void OweDelete(Exception failure)
        {
            if (Interlocked.Exchange(ref deleteOwed, 1) == 0)
                RepeatDeleteLater(correlationId, registrationId, failure, mayNotExist: Volatile.Read(ref registrationStored) == 0);
        }

        // At most ONE registration delete in flight, whichever path asks — the timeout's drain, a
        // dispose's drain that overlaps it (the drain is not latched: cleanupStarted stays 0 for as
        // long as the first one waits on its delete), and the cleanup core all join the attempt already
        // running. A second KV delete beside the first would park one more round trip on the connection
        // per disposal during an outage. An attempt that completed without deleting may be retried by
        // the next caller; a delete that succeeded is never repeated.
        Task DeleteRegistrationOnceAsync()
        {
            while (true)
            {
                if (Volatile.Read(ref registrationDeleted) == 1)
                    return Task.CompletedTask;

                var current = Volatile.Read(ref drainDelete);
                if (current is { IsCompleted: false })
                    return current;

                var attempt = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (Interlocked.CompareExchange(ref drainDelete, attempt.Task, current) != current)
                    continue;

                _ = RunDeleteAttemptAsync(attempt);
                return attempt.Task;
            }
        }

        async Task RunDeleteAttemptAsync(TaskCompletionSource attempt)
        {
            try
            {
                await TryDeleteRegistrationAsync().ConfigureAwait(false);
            }
            finally
            {
                attempt.TrySetResult();
            }
        }

        async Task CleanupCoreAsync(bool answered)
        {
            Interlocked.Exchange(ref cleanupStarted, 1);

            // ONE DisposalDrainTimeout for this core — the delete below and the teardown after it
            // — so a disposal spends at most the drain's budget plus this one.
            using var coreBudget = new CancellationTokenSource(_options.DisposalDrainTimeout);
            try
            {
                // Delete the recovery state BEFORE disposing the subscription. In the reverse
                // order a publish landing in the window sees "no responders, state present" and
                // fires a spurious recovery callback for a wait that already reached a terminal
                // state. In this order the window shows a subscriber that drops the message — a
                // late or duplicate terminal message is droppable; a resurrected recovery callback
                // is not. (A drain that preceded this core already deleted it, the same way.)
                //
                // Bounded: during a NATS outage the KV delete waits for the connection to come back,
                // and awaited unbounded here it would hold every disposing waiter — a flow step holding
                // its delivery and lease among them — for the whole outage. A drain whose delete is
                // still in flight is waited on, never duplicated; past the bound the teardown goes
                // ahead (the ordering is moot while disconnected: the server has already dropped this
                // client's interest), and the abandoned attempt logs its own outcome and is repeated
                // if it fails.
                if (Volatile.Read(ref registrationDeleted) == 0 && (answered || Volatile.Read(ref recoveryKept) == 0))
                {
                    var deletion = DeleteRegistrationOnceAsync();
                    try
                    {
                        // Unawaited, it goes on by itself like an attempt whose wait lapsed below.
                        if (Volatile.Read(ref deleteUnawaited) == 0)
                            await deletion.WaitAsync(coreBudget.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (coreBudget.IsCancellationRequested)
                    {
                        SafeLog.Try(() => _logger.LogDebug(
                            "Deleting the recovery registration for correlationId {CorrelationId} did not complete within {DrainTimeout}; tearing the subscription down regardless. The delete goes on.",
                            correlationId, _options.DisposalDrainTimeout));
                    }
                }

                // End the stream if the drain has not already — dispatch-triggered cleanup (a terminal
                // delivery, a loop fault) reaches here without a drain. The task-latch keeps the
                // teardown single no matter which path got here first.
                //
                // Bounded like the drain: this latched core is what a disposing waiter awaits when
                // terminal delivery started cleanup first (the drain skips itself on cleanupStarted),
                // so without a budget a wedged client library would hold DisposeAsync hostage past
                // DisposalDrainTimeout. On the bound lapsing, the catch below logs and the finally's
                // backstop cancel still ends the consume loop; the abandoned teardown task never faults
                // (it logs its own late outcome). A DRAIN that preceded this core has already spent
                // that budget on this same latched task: a second wait would double the configured
                // bound, so it is skipped (the teardown is running and self-logging regardless).
                if (Volatile.Read(ref teardownBudgetSpent) == 0)
                {
                    var teardown = EndStreamOnce();

                    // The delete above can spend the whole budget (an outage): the teardown is started
                    // all the same and logs its own outcome, and the finally's backstop cancel ends the
                    // consume loop. A wait on the spent budget would throw at once and log every waiter
                    // disposed during the outage as a cleanup Error.
                    if (!coreBudget.IsCancellationRequested)
                        await teardown.WaitAsync(coreBudget.Token).ConfigureAwait(false);
                }

                if (subscription is null)
                    subscriptionTornDown = true;
            }
            catch (Exception ex)
            {
                SafeLog.Try(() => _logger.LogError(ex, "Error during cleanup for subject {Subject}.", subject));
            }
            finally
            {
                await timeoutRegistration.DisposeAsync().ConfigureAwait(false);
                if (!subscriptionTornDown)
                {
                    // DisposeAsync did not complete, so the server-side subscription may still be
                    // pumping messages. Its lifetime is bound to this token (SubscribeAsync received
                    // it), and disposing a CTS never cancels — an explicit cancel is the backstop
                    // that ends the consume loop.
                    subscriptionLifetime.Cancel();
                }

                // A waiter disposed before any terminal signal must not leave ResponseTask pending
                // forever for callers that hold it directly — the timeout died above, so nothing
                // else could ever complete the task. A no-op after a normal completion, timeout,
                // fault, or a delivery drained by DrainThenCleanupAsync.
                tcs.TrySetCanceled();

                cancellationTokenSource.Dispose();
                subscriptionLifetime.Dispose();
                AsyncResponseDiagnostics.StopActivity(activity);
            }
        }

        // -------------------------------------------------------------------------
        // Local: ProcessResponseAsync — deserializes and handles a single envelope, completes the TCS when terminal.
        async Task ProcessResponseAsync(string? payload, Exception? undecodable)
        {
            bool finished = false;
            try
            {
                // Fails the wait like an envelope that does not parse: its publisher was told that it
                // arrived, and nothing else is coming.
                if (undecodable is not null)
                    throw undecodable;

                if (string.IsNullOrEmpty(payload))
                {
                    // A non-probe message with no body cannot be a response; ignore it rather than fault.
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state => state.Logger.LogWarning(
                        "Received empty response message for correlationId {CorrelationId}; ignoring.", state.CorrelationId));
                    return;
                }

                // JsonSafety, not the raw reader: a parse failure is logged below and handed to the
                // waiter, and the reader's own message quotes inbound property names and dictionary
                // keys (docs/security.md, "never logs a message body"). Size and position only.
                var envelope = JsonSafety.SafeDeserialize(payload, AsyncResponseEnvelopeJson.TypeInfo<T>());

                if (envelope == null)
                {
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state => state.Logger.LogError(
                        "Failed to deserialize envelope for correlationId {CorrelationId}.", state.CorrelationId));
                    finished = true;
                    var deserializationError = new JsonException($"Failed to deserialize envelope for correlationId {correlationId}.");
                    AsyncResponseDiagnostics.SetError(activity, "deserialize_failure", deserializationError.Message);
                    if (!tcs.TrySetException(deserializationError))
                        SafeLog.Try(() => _logger.LogWarning(deserializationError, "TaskCompletionSource already completed for correlationId {CorrelationId}.", correlationId));
                }
                else if (!AsyncResponseEnvelopeSchema.IsReadable(envelope.SchemaVersion))
                {
                    finished = true;
                    var schemaError = new InvalidOperationException(
                        $"Response envelope for correlationId {correlationId} has schema version {envelope.SchemaVersion}, " +
                        $"which this build does not support (current: {AsyncResponseEnvelopeSchema.Current}).");
                    AsyncResponseDiagnostics.SetError(activity, "schema_mismatch", schemaError.Message);
                    if (!tcs.TrySetException(schemaError))
                        SafeLog.Try(() => _logger.LogWarning(schemaError, "TaskCompletionSource already completed for correlationId {CorrelationId}.", correlationId));
                }
                else if (!envelope.Success)
                {
                    finished = true;
                    var remoteFailure = OversizedResponse.ReadFailure(envelope);
                    if (!string.IsNullOrEmpty(envelope.ExceptionStackTrace))
                        // Cap on receive too: the publish-side cap only bounds traces we emit, not what
                        // a remote we do not control can push at us.
                        remoteFailure.Data["RemoteStackTrace"] = RemoteStackTrace.Cap(envelope.ExceptionStackTrace, _options.MaxRemoteStackTraceLength);

                    // The remote's message is NOT logged (DB-channel parity) and reaches the span
                    // status only as a capped, escaped excerpt: like the stack trace above, it is
                    // text a remote we do not control chose — up to the whole inbound budget, with
                    // line breaks that forge log entries. The waiter's exception still carries it.
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state => state.Logger.LogWarning(
                        "Received error response for correlationId {CorrelationId}.", state.CorrelationId));
                    AsyncResponseDiagnostics.SetError(activity, "remote_failure", DiagnosticText.EscapedExcerpt(remoteFailure.Message, MaxRemoteFailureStatusLength));
                    // Nor is it attached here: a duplicate or late error envelope would put the same
                    // remote-chosen text into the log after all (Redis parity).
                    if (!tcs.TrySetException(remoteFailure))
                        SafeLog.Try(() => _logger.LogWarning("TaskCompletionSource already completed for correlationId {CorrelationId}; the error response was dropped.", correlationId));
                }
                else
                {
                    SafeLog.Try((Logger: _logger, CorrelationId: correlationId), static state =>
                    {
                        if (state.Logger.IsEnabled(LogLevel.Debug))
                            state.Logger.LogDebug("Received response for correlationId {CorrelationId}.", state.CorrelationId);
                    });
                    finished = await completionPredicate(envelope.Payload!).ConfigureAwait(false);
                    if (finished && !tcs.TrySetResult(envelope.Payload!))
                        SafeLog.Try(() => _logger.LogWarning("TaskCompletionSource already completed for correlationId {CorrelationId}.", correlationId));
                }
            }
            catch (Exception ex)
            {
                SafeLog.Try(() => _logger.LogError(ex, "Error processing message on subject {Subject} for correlationId {CorrelationId}.", subject, correlationId));
                finished = true;
                AsyncResponseDiagnostics.SetError(activity, ex);
                if (!tcs.TrySetException(ex))
                    SafeLog.Try(() => _logger.LogWarning(ex, "TaskCompletionSource already completed for correlationId {CorrelationId}.", correlationId));
            }
            finally
            {
                if (finished)
                    await CleanupOnceAsync(answered: true).ConfigureAwait(false);
            }
        }

        // -------------------------------------------------------------------------
        // Local: ProcessUnderCapturedContextAsync — restores the waiter's subscribe-time
        // ExecutionContext (app AsyncLocals) plus the correlation id before processing, since the
        // consume loop runs on a background thread that never had them.
        Task ProcessUnderCapturedContextAsync(string? payload, Exception? undecodable)
        {
            async Task Process()
            {
                using var correlationScope = AsyncResponseContext.PushCorrelationId(storedCorrelationId);
                await ProcessResponseAsync(payload, undecodable).ConfigureAwait(false);
            }

            if (capturedContext is null)
                return Process();

            Task? task = null;
            ExecutionContext.Run(capturedContext, _ => task = Process(), null);
            return task!;
        }

        // -------------------------------------------------------------------------
        // Local: ConsumeLoopAsync — reads messages serially from the subscription until it is disposed.
        async Task ConsumeLoopAsync(INatsChannelSubscription sub)
        {
            try
            {
                await foreach (var message in sub.ReadAsync(CancellationToken.None).ConfigureAwait(false))
                {
                    // Ack first so the publisher's request resolves quickly (delivery/liveness
                    // confirmed) even if processing the payload is slow — but never WAIT on it: the
                    // reply is a publish, and while the connection is reconnecting it waits for the
                    // reconnect. Awaited here, a response already received would sit behind the outage
                    // until the waiter times out (indeterminate), and would then be processed into an
                    // already-settled wait and dropped. A failed ack must not abort the wait.
                    AcknowledgeWithoutWaiting(message);

                    // Past an overload fault the wait is settled as indeterminate: what is still
                    // buffered is skipped rather than run through the predicate on an outcome that
                    // cannot change.
                    if (message.IsProbe || Volatile.Read(ref overloaded) != 0)
                        continue;

                    await ProcessUnderCapturedContextAsync(message.Payload, message.Error).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                // Every log line on this path goes through SafeLog: a throwing logging provider here
                // would end the loop before it fails the waiter, and a dead subscription would surface
                // only at the timeout, as indeterminate.
                SafeLog.Try(() => _logger.LogError(ex, "Response subscription loop failed for subject {Subject}.", subject));
                AsyncResponseDiagnostics.SetError(activity, ex);
                // The settlement itself carries its source: a loop death is a TRANSPORT failure, not a
                // delivered response, and the registration path must tell the two kinds of faulted task
                // apart ATOMICALLY. A side-band flag would race the settlement in both directions: set
                // before a settlement that then loses, it aborts a registration whose response has been
                // delivered; set after one that wins, it leaves a window that returns a dead waiter.
                // Only a loop fault that actually WINS the settlement marks the task; a fault that
                // loses to a terminal payload changes nothing. The wrapper never escapes: the public
                // ResponseTask unwraps it back to the original exception.
                if (!tcs.TrySetException(new NatsConsumeLoopException(ex)))
                    SafeLog.Try(() => _logger.LogWarning(ex, "TaskCompletionSource already completed for correlationId {CorrelationId}.", correlationId));
                await CleanupOnceAsync().ConfigureAwait(false);
            }
        }

        void AcknowledgeWithoutWaiting(NatsInboundResponse message)
        {
            ValueTask reply;
            try
            {
                reply = message.ReplyAsync();
            }
            catch (Exception replyEx)
            {
                reply = ValueTask.FromException(replyEx);
            }

            if (reply.IsCompletedSuccessfully)
                reply.GetAwaiter().GetResult();
            else
                _ = ObserveReplyAsync(reply, subject);
        }

        // NATS.Net dropped an inbound message for this wait: its bounded subscription buffer was
        // full behind the serial consume loop (a slow Until predicate under a flood of responses).
        // The dropped message may have been the terminal one and the publisher was never told
        // otherwise, so nothing may be discarded silently: fault the wait with the overload form of
        // the indeterminate contract (Redis parity) and end it; durable flows restart the step.
        void OnMessagesDropped(int buffered)
        {
            if (Interlocked.Exchange(ref overloaded, 1) != 0)
                return;

            if (!tcs.TrySetException(new AsyncResponseIndeterminateDeliveryException(correlationId, buffered)))
                return; // settled already: the wait is over, and the dropped message changes nothing

            AsyncResponseDiagnostics.SetError(activity, "overloaded", "The wait's bounded response buffer overflowed.");
            AsyncResponseDiagnostics.RecordWaiterOverload("nats");
            // Off the client's event loop: cleanup waits on KV and teardown round trips.
            _ = Task.Run(async () => await CleanupOnceAsync().ConfigureAwait(false));
            SafeLog.Try(() => _logger.LogWarning(
                "Wait for correlationId {CorrelationId} is overloaded: {Buffered} responses were queued behind its serial processing and the NATS client dropped the next one. Faulting it as indeterminate and unsubscribing; the queued responses are discarded with it.",
                correlationId, buffered));
        }

        timeoutRegistration = cancellationTokenSource.Token.Register(() =>
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    // Reported only once the timeout actually wins the settle (Redis parity): a
                    // delivery mid-predicate can still win inside the drain. Guarded: a throwing
                    // logging provider would skip the cleanup that follows the settle.
                    await DrainThenCleanupAsync(
                        new TimeoutException($"Timed out waiting for response for correlationId {correlationId}."),
                        onTerminalSettled: () =>
                        {
                            SafeLog.Try(() => _logger.LogWarning("Timed out waiting for response for correlationId {CorrelationId}.", correlationId));
                            SafeLog.Try(() => AsyncResponseDiagnostics.SetError(activity, "timeout", $"Timed out waiting for response for correlationId {correlationId}."));
                            SafeLog.Try(() => AsyncResponseDiagnostics.RecordWaiterTimeout("nats"));
                        })
                        .ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // Fire-and-forget: nothing awaits this task, so an escaped fault would vanish.
                    SafeLog.Try(() => _logger.LogError(ex, "Error handling waiter timeout for correlationId {CorrelationId}.", correlationId));
                }
            });
        });

        // A delivery on the consume loop settled the wait: a response (result or error envelope).
        // Neither a loop death (a TRANSPORT failure, marked by NatsConsumeLoopException) nor an
        // indeterminate fault (the drain's own lapse, or an overload) is a delivered response.
        bool SettledByDelivery()
            => tcs.Task.IsCompletedSuccessfully
               || (tcs.Task.IsFaulted && tcs.Task.Exception!.InnerException is not (NatsConsumeLoopException or AsyncResponseIndeterminateDeliveryException));

        NatsConsumeLoopException? LoopFault()
            => tcs.Task.IsFaulted ? tcs.Task.Exception!.InnerException as NatsConsumeLoopException : null;

        void LogSettledRegistrationFailure(Exception ex)
            => SafeLog.Try(() => _logger.LogWarning(ex,
                "Registration step failed after a delivery settled correlationId {CorrelationId}; returning the completed waiter.",
                correlationId));

        // While the NATS connection is reconnecting, subscribe, flush and the KV save all wait for it to
        // reopen (NATS.Net retries the reconnect forever), and the waiter timeout is only armed AFTER
        // registration, so the three have a budget of their own. Long enough to ride out the restart of a
        // server, like a publish. The waiter's timeout would be far too long: by default it is days, and the
        // caller cannot cancel. A web request would hang for all of the outage, and send its request when it
        // is over, for a client that has long gone.
        //
        // The subscribe is NOT handed this token: NATS.Net binds a subscribe token to the subscription's
        // lifetime, so a registration token there would end the live subscription the moment the budget
        // lapsed. It is bounded from outside instead.
        var lifetimeToken = subscriptionLifetime.Token;
        var registrationLimit = timeout.Value < LongestRegistration ? timeout.Value : LongestRegistration;
        using var registrationBudget = new CancellationTokenSource(registrationLimit, _timeProvider);
        using var registrationCancellation = CancellationTokenSource.CreateLinkedTokenSource(lifetimeToken, registrationBudget.Token);
        Task<INatsChannelSubscription>? pendingSubscribe = null;
        var saveIssued = false;

        try
        {
            pendingSubscribe = _client.SubscribeAsync(subject, OnMessagesDropped, lifetimeToken);
            subscription = await pendingSubscribe.WaitAsync(registrationBudget.Token).ConfigureAwait(false);
            consumeLoop = Task.Run(() => ConsumeLoopAsync(subscription));

            // Round-trip to the server so the subscription is guaranteed registered BEFORE the recovery
            // state is saved (and before the caller's trigger publishes the remote request — closing
            // the subscribe/trigger race). The order is the DB channels' invariant: "recovery state
            // visible ⇒ subscription visible". In the reverse order a publish could find the
            // registration, probe the not-yet-visible subscription, and consume a live waiter's
            // recovery arm: the recovery callback would resume the flow while the waiter runs to its
            // timeout. Skipped once cleanup started: the wait already settled terminally, so there is
            // no trigger race left to close — and cleanup may already have torn the subscription down
            // (or backstop-cancelled the lifetime this flush is linked to), so attempting it would be
            // for nothing.
            if (Volatile.Read(ref cleanupStarted) == 0)
                await _client.FlushAsync(registrationCancellation.Token).ConfigureAwait(false);

            var recoveryState = new RecoveryState
            {
                RegistrationId = registrationId,
                ResumeCallback = resumeCallback,
                FailureCallback = failureCallback,
                CorrelationId = correlationId,
                PayloadTypeFullName = typeof(T).FullName,
                // The engine's clock, not the ambient one. The watchdog judges staleness as
                // "utcNow - RegisteredAtUtc" from whichever host scans, so a skewed host's
                // registrations either never age (skew ahead: a genuinely stuck flow stays invisible
                // and the health check stays green) or age instantly (skew behind: healthy waits page
                // the operator every scan). The DB channels stamp the SERVER clock for exactly this
                // reason; this at least puts the stamp and the watchdog's "now" on one substitutable
                // clock, and matches the ExpiresAtUtc the recovery store writes for the same
                // registration.
                RegisteredAtUtc = _timeProvider.GetUtcNow().UtcDateTime,
                Context = _propagation.Capture()
            };
            // A wait a delivery already settled and cleaned up needs no registration.
            if (Volatile.Read(ref cleanupStarted) == 0)
            {
                saveIssued = true;
                await _recoveryStateStore.SaveAsync(correlationId, recoveryState, _options.RecoveryStateExpiry, registrationCancellation.Token).ConfigureAwait(false);
                Volatile.Write(ref registrationStored, 1);
            }

            // Compensate only where a save was actually issued: a skipped save wrote nothing.
            if (saveIssued && Volatile.Read(ref cleanupStarted) != 0)
            {
                // A terminal delivery on the already-running consume loop started cleanup while
                // this registration was still being written: cleanup's delete ran before the save
                // committed, so the save just orphaned a callback-armed registration that would
                // resurrect recovery for a wait that already reached a terminal state. Compensate
                // with a second delete (mirrors the in-memory channel's post-save check).
                // One that fails is repeated in the background.
                try
                {
                    await DeleteRegistrationAsync(correlationId, registrationId, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    OweDelete(ex);
                }
            }

            // Last, and before the caller can trigger anything: a refusal comes as an event, some time after the
            // PONG of the flush. Later on it ends only a wait whose response nobody else could take.
            subscription.ConfirmRegistered(
                resumeCallback is null && failureCallback is null ? null : refusal => ReportEndedSubscription(correlationId, refusal));

            SafeLog.Try(() => _logger.LogDebug("Subscribed to subject {Subject} for correlationId {CorrelationId}.", subject, correlationId));
        }
        catch (Exception ex) when (SettledByDelivery())
        {
            // The wait already settled: a delivery on the consume loop completed the waiter while
            // this registration step was still in flight (cleanup marks cleanupStarted just after
            // setting the task, so the task is the race-free signal), and the step then failed
            // against the torn-down registration state (a failed save, a flush aborted by the
            // disposed lifetime source). The response in hand outranks the builder's
            // "throw so the trigger never fires" contract — rethrowing would discard a delivered
            // response, the exact loss this library exists to prevent, and the success path for
            // this same interleaving already returns the completed waiter. Cleanup runs on the
            // delivery path, so nothing is leaked; a save that still committed is compensated
            // above or expires via TTL, with the recovery watchdog behind it. The filter demands
            // an actual settlement (result or fault): a canceled task means NO response was
            // delivered — e.g. a future channel-wide teardown canceling in-flight registrations —
            // and takes the rethrow path below. Logged guarded: a throwing logging provider must
            // not turn the delivered response into a create failure after all.
            LogSettledRegistrationFailure(ex);
        }
        catch (Exception ex) when (registrationBudget.IsCancellationRequested && ex is OperationCanceledException)
        {
            // Clean up first, report second: a throwing logging provider (MEL rethrows provider
            // failures) would skip the lifetime cancel below, and the abandoned subscribe would install
            // orphan interest after the reconnect — the leak this catch exists to prevent.
            AsyncResponseDiagnostics.SetError(activity, "subscribe_failure", "Registration did not complete in time.");

            if (subscription is null)
            {
                // The abandoned subscribe is still waiting for the connection. Cancel the lifetime
                // token it was handed so it fails instead of installing server-side interest after
                // the reconnect — orphan interest nobody reads, which later publishes would read
                // as "a subscriber received it" and drop. Cleanup only DISPOSES the lifetime source
                // when there is no subscription, and disposing never cancels.
                await DisarmThenCancelSubscriptionTokenAsync().ConfigureAwait(false);
                _ = DisposeLateSubscriptionAsync(pendingSubscribe, subject);
            }

            // Before the save there is nothing to delete, and each delete would wait for the reconnect.
            if (!saveIssued)
                Volatile.Write(ref registrationDeleted, 1);

            // Cleanup in the background: its recovery-state delete rides the same connection that
            // just failed to answer, so awaiting it here would hold the caller for the outage
            // after all.
            _ = CleanupAbandonedRegistrationAsync();

            // Throw so the builder never fires the trigger for a waiter that is not registered. Marked, so
            // that a flow whose step cannot wait now does not count it as a failure of the step.
            var failure = new TimeoutException(
                $"Registering the NATS response waiter for correlationId {correlationId} did not complete within {registrationLimit}; " +
                "the NATS connection may be unavailable. No remote operation was triggered.",
                ex);
            ChannelOutage.Mark(failure);
            var level = ChannelOutage.LevelOfFailedWait(failure, _failedWaits);
            SafeLog.Try(() => _logger.Log(level, ex, "Registering the response waiter on subject {Subject} for correlationId {CorrelationId} did not complete within {Timeout}. An outage is reported as an error once a minute, for all waits.", subject, correlationId, registrationLimit));
            throw failure;
        }
        catch (Exception ex)
        {
            // Clean up first, report second: a throwing logging provider (MEL rethrows provider
            // failures) would otherwise leave the subscription and registration behind with no timer
            // armed — read as a live waiter by the probe, silently consuming the next response for the
            // id.
            SafeLog.Try(() => AsyncResponseDiagnostics.SetError(activity, "subscribe_failure", ex.Message));

            // The caller does not wait for the registration's delete: when the connection is what
            // failed this step, the delete waits for the reconnect. A failed save may have committed,
            // so its delete is still issued; before the save there is nothing to delete.
            //
            // Ending the subscription is local and stays in the foreground: afterwards no response can
            // reach a wait that nobody holds, and one already being processed still wins below. It
            // ends before the delete here, unlike elsewhere: a response in between is recovered from
            // the registration, where this wait would have swallowed it.
            if (saveIssued)
                Volatile.Write(ref deleteUnawaited, 1);
            else
                Volatile.Write(ref registrationDeleted, 1);
            await DrainThenCleanupAsync(waiterHandedOut: false).ConfigureAwait(false);

            // The drain JOINS the consume loop, so a delivery that was still inside the Until predicate
            // when this step failed (the filter above ran before it could settle) can settle the wait
            // during it. That response outranks the failure, exactly as in the catch above — a rethrow
            // here would discard a response the publisher was told was delivered, with nothing left to
            // recover it.
            if (SettledByDelivery())
            {
                LogSettledRegistrationFailure(ex);
            }
            else if (LoopFault() is null)
            {
                if (IsOutage(ex))
                    ChannelOutage.Mark(ex);
                var level = ChannelOutage.LevelOfFailedWait(ex, _failedWaits);
                SafeLog.Try(() => _logger.Log(level, ex, "Failed to subscribe to subject {Subject} for correlationId {CorrelationId}. An outage is reported as an error once a minute, for all waits.", subject, correlationId));

                // Rethrow instead of returning a pre-faulted waiter: the builder's contract is
                // that the trigger runs only once the subscription AND recovery state exist. A
                // returned waiter would still let the trigger fire the remote operation with no
                // registration left to receive (or recover) its response. Cleanup leaves nothing
                // behind and — no waiter having been handed out — settles the response task
                // Canceled, never faulted, so no unobserved fault lingers.
                throw;
            }
        }

        if (LoopFault() is { } loopFault)
        {
            // The consume loop died AND won the settlement while this registration was in
            // flight: the fault is a TRANSPORT error, not a delivered response; no subscription
            // is live; and the loop's cleanup already ran (deleting any saved recovery state,
            // backed by the post-save compensation). Returning the waiter would let the builder
            // fire the trigger with nothing registered to receive — or recover — its response,
            // so the builder contract applies: throw, and the remote operation never starts. A
            // loop fault that LOST the settlement leaves no mark, so a wait a terminal payload
            // already settled is returned normally.
            throw new InvalidOperationException(
                $"The NATS response subscription for correlationId {correlationId} failed before registration completed.",
                loopFault.InnerException);
        }

        try
        {
            if (Volatile.Read(ref cleanupStarted) == 0)
                cancellationTokenSource.CancelAfter(timeout.Value);
        }
        catch (ObjectDisposedException)
        {
            // A response completed and cleaned up between the check and CancelAfter.
        }

        return new NatsAsyncResponseWaiter<T>(UnwrapConsumeLoopFaults(tcs.Task), () => DrainThenCleanupAsync(), DrainThenCleanupKeepingRecoveryAsync);
    }

    private readonly Throttle _failedWaits = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// The longest time in which a wait has to be registered. The connection's reconnect is waited for in it, as a
    /// publish does (<see cref="NatsRawRequester.PublishConnectionWait"/>).
    /// </summary>
    internal static readonly TimeSpan LongestRegistration = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Whether a registration failed because NATS is away at the moment: what the client throws, except where time mends
    /// nothing. That is a connection the client has given up for good, and what the server refuses.
    /// </summary>
    private static bool IsOutage(Exception exception)
        => exception is TimeoutException
            || (exception is NatsException
                && exception is not (NatsConnectionFailedException or NatsSubscriptionForbiddenException or NatsSubscriptionLimitException or NatsPublishForbiddenException or NatsPayloadTooLargeException)
                && exception is not NatsJSApiException { Error.Code: < 500 });

    /// <summary>
    /// Observes an acknowledgement the consume loop did not wait for, so its failure is logged
    /// instead of surfacing as an unobserved task exception.
    /// </summary>
    private async Task ObserveReplyAsync(ValueTask reply, string subject)
    {
        try
        {
            await reply.ConfigureAwait(false);
        }
        catch (Exception replyEx)
        {
            SafeLog.Try(() => _logger.LogDebug(replyEx, "Failed to acknowledge response on subject {Subject}.", subject));
        }
    }

    /// <summary>
    /// Settles the subscribe a lapsed registration budget abandoned. Its lifetime token is already
    /// cancelled, so it normally fails once the connection answers; one that completed anyway is
    /// disposed so its server-side interest ends. Observed either way, so the fault never surfaces
    /// as an unobserved task exception.
    /// </summary>
    private async Task DisposeLateSubscriptionAsync(Task<INatsChannelSubscription>? pending, string subject)
    {
        if (pending is null)
            return;

        try
        {
            var late = await pending.ConfigureAwait(false);
            await late.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Guarded: this task is fire-and-forget, so a throwing logger would fault it unobserved.
            SafeLog.Try(() => _logger.LogDebug(ex, "Abandoned subscribe for subject {Subject} ended.", subject));
        }
    }

    // ---------------------------------------------------------------------------------------
    // IAsyncResponsePublisher

    /// <inheritdoc/>
    public Task SetResponse<T>(T response, string correlationId, CancellationToken cancellationToken = default) where T : IAsyncResponsePayload
        => SetResponseCore(response, correlationId, cancellationToken);

    Task IRawAsyncResponsePublisher.SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken)
        => SetRawResponseJsonCore(responseJson, correlationId, cancellationToken);

    private async Task SetResponseCore<T>(T response, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "nats");
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the response"))
            return;

        var subject = _subjects.ResponseSubject(correlationId);
        try
        {
            var envelope = new AsyncResponseEnvelope<T> { Success = true, Payload = response };
            var json = AsyncResponseEnvelopeJson.Serialize(envelope);
            var outcome = await PublishAsync(activity, subject, json, correlationId, cancellationToken).ConfigureAwait(false);

            if (outcome == NatsDeliveryOutcome.NoResponders)
            {
                // Nobody was listening (the waiter died, e.g. with a redeploy): hand the response over
                // to the lost-subscriber dispatcher, which asks the payload whether to resume or fail.
                var liveness = new LivenessRecheck(this, correlationId, LongestDoubt, cancellationToken);
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostResponses(
                        _recoveryStateStore,
                        correlationId,
                        response,
                        subject,
                        cancellationToken,
                        hasLiveSubscriber: liveness.HasLiveSubscriberAsync)
                    .ConfigureAwait(false);
                if (dispatchResult.RetryLive)
                {
                    // A waiter subscribed between the request and the recovery-state read —
                    // re-attempt the live publish instead of consuming its registration; only a
                    // second no-responders consumes it.
                    outcome = await PublishAsync(activity, subject, json, correlationId, cancellationToken).ConfigureAwait(false);
                    if (outcome != NatsDeliveryOutcome.NoResponders)
                        return;

                    dispatchResult = await _lostSubscriberDispatcher
                        .DispatchLostResponses(
                            _recoveryStateStore,
                            correlationId,
                            response,
                            subject,
                            cancellationToken,
                            hasLiveSubscriber: liveness.HasLiveSubscriberAsync)
                        .ConfigureAwait(false);
                    if (dispatchResult.RetryLive)
                    {
                        // Second contradiction: delivery keeps reporting no responders while the
                        // probe keeps getting an answer from a live subscriber (its interest not
                        // yet visible on the route the delivery took, e.g. still propagating
                        // across a cluster). Consuming registrations on this evidence would strip a
                        // live waiter of its recovery arm — leave all state intact and surface the
                        // non-delivery to the caller, whose retry/redelivery machinery re-attempts
                        // once the subscription is visible (or, once the waiter is gone, the probe
                        // answers no responders too and normal recovery takes over).
                        // Returning here instead would silently drop the payload: the caller
                        // reports success, the broker message is acked, and the response then
                        // exists nowhere.
                        SafeLog.Try(() => _logger.LogWarning(
                            "Delivery for correlationId {CorrelationId} found no subscribers twice while the liveness probe kept reporting one; recovery registrations are left intact.",
                            correlationId));
                        activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                            $"NATS delivery for correlationId '{correlationId}' found no responders twice while the liveness probe kept " +
                            "reporting a live subscriber; the payload was not delivered and recovery registrations were left intact. Retry " +
                            "the publish once the waiter's subscription is visible to the publishing endpoint."));
                    }
                }

                AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, dispatchResult.Action, dispatchResult.RouteMixed);
                AsyncResponseDiagnostics.RecordLostSubscriber("response", dispatchResult.Action, dispatchResult.CallbackInvoked, dispatchResult.RouteMixed);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
            }
            else
            {
                // Best-effort: a throwing logging provider must not fail a publish that already delivered.
                SafeLog.Try((_logger, correlationId, subject, PayloadType: typeof(T), outcome), static s =>
                {
                    if (s._logger.IsEnabled(LogLevel.Debug))
                        s._logger.LogDebug("Published response for correlationId {CorrelationId} on subject {Subject}. PayloadType: {PayloadType}. Outcome: {Outcome}.", s.correlationId, s.subject, s.PayloadType, s.outcome);
                });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired mid-publish.
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try((_logger, ex: JsonSafety.ForLog(ex), correlationId, subject), static s => s._logger.LogError(s.ex, "Failed to publish response for correlationId {CorrelationId} on subject {Subject}.", s.correlationId, s.subject));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    private async Task SetRawResponseJsonCore(string responseJson, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.ingress.raw_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "nats");

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the raw response", dropContractViolations: true))
            return;

        var subject = _subjects.ResponseSubject(correlationId);
        try
        {
            var json = AsyncResponseEnvelopeJson.SerializeRawSuccess(responseJson);
            var outcome = await PublishAsync(activity, subject, json, correlationId, cancellationToken).ConfigureAwait(false);

            if (outcome == NatsDeliveryOutcome.NoResponders)
            {
                var response = new RawJsonResponse(responseJson).DeserializeUntyped();

                var liveness = new LivenessRecheck(this, correlationId, LongestDoubtPerIngressTry, cancellationToken);
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostResponses(
                        _recoveryStateStore,
                        correlationId,
                        response,
                        subject,
                        cancellationToken,
                        hasLiveSubscriber: liveness.HasLiveSubscriberAsync)
                    .ConfigureAwait(false);
                if (dispatchResult.RetryLive)
                {
                    // A waiter subscribed between the request and the recovery-state read —
                    // re-attempt the live publish instead of consuming its registration; only a
                    // second no-responders consumes it.
                    outcome = await PublishAsync(activity, subject, json, correlationId, cancellationToken).ConfigureAwait(false);
                    if (outcome != NatsDeliveryOutcome.NoResponders)
                        return;

                    dispatchResult = await _lostSubscriberDispatcher
                        .DispatchLostResponses(
                            _recoveryStateStore,
                            correlationId,
                            response,
                            subject,
                            cancellationToken,
                            hasLiveSubscriber: liveness.HasLiveSubscriberAsync)
                        .ConfigureAwait(false);
                    if (dispatchResult.RetryLive)
                    {
                        // Second contradiction: delivery keeps reporting no responders while the
                        // probe keeps getting an answer from a live subscriber (its interest not
                        // yet visible on the route the delivery took, e.g. still propagating
                        // across a cluster). Consuming registrations on this evidence would strip a
                        // live waiter of its recovery arm — leave all state intact and surface the
                        // non-delivery to the caller, whose retry/redelivery machinery re-attempts
                        // once the subscription is visible (or, once the waiter is gone, the probe
                        // answers no responders too and normal recovery takes over).
                        // Returning here instead would silently drop the payload: the caller
                        // reports success, the broker message is acked, and the response then
                        // exists nowhere.
                        SafeLog.Try(() => _logger.LogWarning(
                            "Delivery for correlationId {CorrelationId} found no subscribers twice while the liveness probe kept reporting one; recovery registrations are left intact.",
                            correlationId));
                        activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                            $"NATS delivery for correlationId '{correlationId}' found no responders twice while the liveness probe kept " +
                            "reporting a live subscriber; the payload was not delivered and recovery registrations were left intact. Retry " +
                            "the publish once the waiter's subscription is visible to the publishing endpoint."));
                    }
                }

                AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, dispatchResult.Action, dispatchResult.RouteMixed);
                AsyncResponseDiagnostics.RecordLostSubscriber("response", dispatchResult.Action, dispatchResult.CallbackInvoked, dispatchResult.RouteMixed);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
            }
            else
            {
                SafeLog.Try((_logger, correlationId, subject, outcome), static s =>
                {
                    if (s._logger.IsEnabled(LogLevel.Debug))
                        s._logger.LogDebug("Published raw response for correlationId {CorrelationId} on subject {Subject}. Outcome: {Outcome}.", s.correlationId, s.subject, s.outcome);
                });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired mid-publish.
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try((_logger, ex, correlationId, subject), static s => s._logger.LogError(s.ex, "Failed to publish raw response for correlationId {CorrelationId} on subject {Subject}.", s.correlationId, s.subject));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <inheritdoc/>
    public async Task SetException(Exception exception, string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exception);

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_exception", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "nats");
        activity?.SetTag("asyncresponse.exception_type", exception.GetType().FullName ?? exception.GetType().Name);

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the exception", exception))
            return;

        UndeliveredResponse.ThrowIfReported(exception, correlationId, activity);

        var subject = _subjects.ResponseSubject(correlationId);
        try
        {
            var envelope = new AsyncResponseEnvelope<object>
            {
                Success = false,
                // A throwing or null getter must not keep the failure from the waiter.
                ExceptionMessage = AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name),
                ExceptionStackTrace = RemoteStackTrace.ForWire(AsyncResponseDiagnostics.SafeStackTrace(exception), _options.IncludeRemoteStackTrace, _options.MaxRemoteStackTraceLength),
                Payload = null,
                IsOversized = OversizedResponse.IsMarked(exception)
            };
            var json = AsyncResponseEnvelopeJson.Serialize(envelope);
            var outcome = await PublishAsync(activity, subject, json, correlationId, cancellationToken).ConfigureAwait(false);

            if (outcome == NatsDeliveryOutcome.NoResponders)
            {
                // Nobody was listening: exception envelopes always go to the failure callback.
                var liveness = new LivenessRecheck(this, correlationId, LongestDoubt, cancellationToken);
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostExceptions(
                        _recoveryStateStore,
                        correlationId,
                        exception,
                        subject,
                        cancellationToken,
                        hasLiveSubscriber: liveness.HasLiveSubscriberAsync)
                    .ConfigureAwait(false);
                if (dispatchResult.RetryLive)
                {
                    // A waiter subscribed between the request and the recovery-state read —
                    // re-attempt the live publish instead of consuming its registration; only a
                    // second no-responders consumes it.
                    outcome = await PublishAsync(activity, subject, json, correlationId, cancellationToken).ConfigureAwait(false);
                    if (outcome != NatsDeliveryOutcome.NoResponders)
                        return;

                    dispatchResult = await _lostSubscriberDispatcher
                        .DispatchLostExceptions(
                            _recoveryStateStore,
                            correlationId,
                            exception,
                            subject,
                            cancellationToken,
                            hasLiveSubscriber: liveness.HasLiveSubscriberAsync)
                        .ConfigureAwait(false);
                    if (dispatchResult.RetryLive)
                    {
                        // Second contradiction: delivery keeps reporting no responders while the
                        // probe keeps getting an answer from a live subscriber (its interest not
                        // yet visible on the route the delivery took, e.g. still propagating
                        // across a cluster). Consuming registrations on this evidence would strip a
                        // live waiter of its recovery arm — leave all state intact and surface the
                        // non-delivery to the caller, whose retry/redelivery machinery re-attempts
                        // once the subscription is visible (or, once the waiter is gone, the probe
                        // answers no responders too and normal recovery takes over).
                        // Returning here instead would silently drop the payload: the caller
                        // reports success, the broker message is acked, and the response then
                        // exists nowhere.
                        SafeLog.Try(() => _logger.LogWarning(
                            "Delivery for correlationId {CorrelationId} found no subscribers twice while the liveness probe kept reporting one; recovery registrations are left intact.",
                            correlationId));
                        activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                            $"NATS delivery for correlationId '{correlationId}' found no responders twice while the liveness probe kept " +
                            "reporting a live subscriber; the payload was not delivered and recovery registrations were left intact. Retry " +
                            "the publish once the waiter's subscription is visible to the publishing endpoint."));
                    }
                }

                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
                AsyncResponseDiagnostics.RecordLostSubscriber("exception", action: RecoveryAction.Fail, dispatchResult.CallbackInvoked);
            }
            else
            {
                SafeLog.Try((_logger, correlationId, subject, outcome), static s =>
                {
                    if (s._logger.IsEnabled(LogLevel.Debug))
                        s._logger.LogDebug("Published exception response for correlationId {CorrelationId} on subject {Subject}. Outcome: {Outcome}.", s.correlationId, s.subject, s.outcome);
                });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired mid-publish.
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try((_logger, ex, correlationId, subject), static s => s._logger.LogError(s.ex, "Failed to publish exception response for correlationId {CorrelationId} on subject {Subject}.", s.correlationId, s.subject));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Publishes one envelope to the waiter's subject and reports how it was received. Throws when
    /// this process's own connection failed the publish: nothing says the server ever saw it, so
    /// returning would settle a response that may exist nowhere else. Throws as well when others
    /// answered in place of a waiter while a registration waits for the response. The ingress hands
    /// <see cref="RecoveryStateUnconfirmedException"/>, and whatever is marked as a
    /// <see cref="ChannelOutage"/>, back to the transport unchanged; any other exception it answers,
    /// once its retries are spent, by failing the waiter of a response the worker produced
    /// successfully. Publishing again can at worst deliver a duplicate, which at-least-once delivery
    /// allows anyway.
    /// </summary>
    private async Task<NatsDeliveryOutcome> PublishAsync(Activity? activity, string subject, string json, string correlationId, CancellationToken cancellationToken)
    {
        NatsDeliveryOutcome outcome;
        var again = false;
        try
        {
            outcome = await _client.RequestAsync(subject, json, probe: false, _options.DeliveryConfirmationTimeout, cancellationToken).ConfigureAwait(false);

            // A waiter is there and has not read the message. It may have subscribed only after that, so it
            // gets the message once more. Not a third time: it was there before the second copy was sent.
            again = outcome == NatsDeliveryOutcome.Present;
            if (again)
                outcome = await _client.RequestAsync(subject, json, probe: false, _options.DeliveryConfirmationTimeout, cancellationToken).ConfigureAwait(false);
        }
        // Whatever the client throws (no connection, a timeout of its own), the publish did not get
        // through. Marked, not wrapped: a direct caller catches the client's own exception. Only
        // InvalidDataException is a verdict on the message itself.
        catch (Exception ex) when (ex is not InvalidDataException && !cancellationToken.IsCancellationRequested && ChannelOutage.Mark(ex))
        {
            throw; // never reached: the filter marks and passes
        }

        // Nobody is there for the second copy, and no wait is registered any more: the one that said that it is there has
        // ended meanwhile, and nobody is left who could miss the response. The way of a lost response would call this one
        // lost, or fail while it is not known whether anybody listens.
        if (again
            && outcome == NatsDeliveryOutcome.NoResponders
            && (await _recoveryStateStore.GetAllAsync(correlationId, cancellationToken).ConfigureAwait(false)).Count == 0)
        {
            outcome = NatsDeliveryOutcome.Replied;
        }

        activity?.SetTag("asyncresponse.delivery", outcome.ToString());
        if (outcome == NatsDeliveryOutcome.NoReply)
            WarnNobodyAcknowledged(correlationId, subject);

        if (outcome == NatsDeliveryOutcome.AnsweredByOthers)
        {
            // The waiter is gone, or alive and busy: consuming its registration would be wrong in one
            // case, acknowledging the response in the other. Without a registration there is no wait
            // left that could miss the response, and a late duplicate must not come back for ever.
            Exception? lookupFailure = null;
            try
            {
                if ((await _recoveryStateStore.GetAllAsync(correlationId, cancellationToken).ConfigureAwait(false)).Count == 0)
                    return outcome;
            }
            catch (Exception ex) when (ChannelOutage.IsMarked(ex))
            {
                // A process without its inbox gets no answer from the bucket either.
                lookupFailure = ex;
            }

            throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                $"No waiter acknowledged the publish for correlationId '{correlationId}', and NATS cannot tell whether one is still there. Either something other than the channel's waiters listens on '{_options.SubjectPrefix}.response.>' " +
                "(a JetStream stream or a service, which the channel's log names, or a wildcard subscription such as nats sub \">\"), or this process's NATS user may not subscribe to its inbox " +
                $"('{_client.InboxPrefix ?? "_INBOX"}.>'), where the answers arrive. Nothing else may listen there, and the user needs its inbox.",
                lookupFailure));
        }

        if (outcome != NatsDeliveryOutcome.Unconfirmed)
            return outcome;

        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
            $"The NATS connection dropped or stopped answering while the publish for correlationId '{correlationId}' waited for its " +
            "acknowledgement, so the message may never have reached the server. Retry the publish."));
    }

    // ---------------------------------------------------------------------------------------
    // IActiveSubscriberProbe

    /// <summary>
    /// How long a no-responders answer stays unknown after this process's connection came back from a
    /// disconnection. (The answer itself gives the new connection away, ahead of the client's reconnect
    /// event, once anything was answered on the one before. A process that never got an answer on it
    /// depends on the event.) The outage that dropped this connection — a server restart, a network
    /// partition, a single-server deployment's upgrade — usually dropped the waiters' connections too,
    /// and NATS.Net re-subscribes only once its own reconnect lands (<c>ReconnectWaitMin</c> plus
    /// jitter per attempt, longer when the server comes back late). The process that reconnects first —
    /// this one — then requests into a subject nobody has re-subscribed yet and gets no responders.
    /// Read as conclusive, that would consume a live waiter's recovery registration: its recovery
    /// callback runs, and the waiter, back a moment later, times out as well — or, without callbacks,
    /// the response is dropped. The other clients' reconnects cannot be observed from here, so the
    /// window is the Redis channel's failover grace, 90 s; inside it a lost-subscriber publish asks again
    /// for a while (<see cref="LongestDoubt"/>), and then throws, and the response survives through
    /// redelivery. A reconnect elsewhere that this connection never saw (one server of a cluster
    /// restarted) is not covered: no client-side signal exists for it.
    /// </summary>
    internal static readonly TimeSpan ReconnectGrace = TimeSpan.FromSeconds(90);

    // Timestamp (injected clock) at which the last reconnect was noticed; NoReconnect until then.
    private long _reconnectedAt = NoReconnect;
    private const long NoReconnect = long.MinValue;

    private bool WithinReconnectGrace()
    {
        var reconnectedAt = Volatile.Read(ref _reconnectedAt);
        return reconnectedAt != NoReconnect && _timeProvider.GetElapsedTime(reconnectedAt) < ReconnectGrace;
    }

    /// <inheritdoc/>
    public async ValueTask<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken = default)
        => (await ProbeAsync(correlationId, cancellationToken).ConfigureAwait(false)).Subscribers;

    /// <summary>
    /// The number of subscribers as <see cref="IActiveSubscriberProbe"/> means it, and for an unknown one whether time
    /// settles it: nobody listens, but shortly after a reconnect (see <see cref="ReconnectGrace"/>).
    /// </summary>
    private async ValueTask<(long Subscribers, bool SettlesItself)> ProbeAsync(string correlationId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(correlationId))
            return (0L, false);

        var subject = _subjects.ResponseSubject(correlationId);
        try
        {
            // NATS Core does not expose exact subscriber counts to clients, so the probe reports
            // presence. Only NoResponders is a definitive zero — the server told us nothing is
            // subscribed. NoReply means the OPPOSITE: interest existed and the ping was delivered, it
            // just was not acked inside PresenceProbeTimeout. That is routine for a LIVE waiter,
            // because the consume loop acks a probe only when it reads it, serially, after the previous
            // message's user Until predicate returns. Read as zero, any predicate slower than the 2s
            // default would make a healthy waiter look dead: the watchdog would flag it stale, and
            // (worse) the lost-subscriber dispatcher would consume its recovery registration.
            var outcome = await _client.RequestAsync(subject, payload: null, probe: true, _options.PresenceProbeTimeout, cancellationToken).ConfigureAwait(false);
            return outcome switch
            {
                NatsDeliveryOutcome.Replied => (1L, false),
                // Definitive — unless this connection only just came back, when the waiter may not
                // have re-subscribed yet (see ReconnectGrace).
                NatsDeliveryOutcome.NoResponders when WithinReconnectGrace() => (LogReconnectGrace(subject), true),
                NatsDeliveryOutcome.NoResponders => (0L, false),
                _ => (-1L, false)
            };
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // Guarded: a throwing logging provider must not replace the -1 (unknown liveness).
            SafeLog.Try((_logger, ex, subject), static s => s._logger.LogDebug(s.ex, "Failed to probe active subscribers for subject {Subject}.", s.subject));
            // Negative = "could not be probed" (the watchdog's unknown-liveness contract): 0 would
            // assert there is definitively no live waiter and flag every over-threshold
            // registration stale during a transient probe outage.
            return (-1L, false);
        }
    }

    private long LogReconnectGrace(string subject)
    {
        SafeLog.Try((_logger, subject), static s =>
        {
            if (s._logger.IsEnabled(LogLevel.Debug))
                s._logger.LogDebug("NATS subscriber liveness probe for subject {Subject}: no responders, but the connection reconnected less than {Grace} ago and a waiter may still be re-subscribing, so the answer stays unknown.", s.subject, ReconnectGrace);
        });
        return -1L;
    }

    /// <summary>
    /// One lost-subscriber publish's second look at the waiter: the liveness answer the dispatcher asks for
    /// before it consumes a registration, by the same presence probe the watchdog uses.
    /// </summary>
    private sealed class LivenessRecheck(NatsAsyncResponseChannel _owner, string _correlationId, TimeSpan _longestDoubt, CancellationToken _cancellationToken)
    {
        // Since when this publish has been in doubt. The dispatcher may ask more than once.
        private long? _inDoubtSince;

        /// <summary>
        /// Whether a waiter is live. While only a reconnect keeps that in doubt (<see cref="ReconnectGrace"/>), it asks
        /// again (<see cref="LongestDoubt"/>): a waiter that comes back is served by the same publish, and a grace that
        /// ends lets the response be recovered.
        /// <para>
        /// An unprobeable result THROWS instead of reading as "no live waiter", so the failure propagates to
        /// the publisher's catch and the publish retries rather than consuming a live waiter's recovery
        /// registration (parity with the DB channels, whose re-check calls the store directly). It throws
        /// <see cref="RecoveryStateUnconfirmedException"/>, which the ingress never answers with a failure
        /// envelope: the waiter it is unsure about would receive that envelope in place of the response.
        /// </para>
        /// </summary>
        public async ValueTask<bool> HasLiveSubscriberAsync()
        {
            var place = new PlaceDuringDoubt();
            await using var placeBack = place.ConfigureAwait(false);
            while (true)
            {
                var (subscribers, settlesItself) = await _owner.ProbeAsync(_correlationId, _cancellationToken).ConfigureAwait(false);
                if (subscribers >= 0)
                {
                    // Nobody, but a waiter may come back while this delivery waits for its place.
                    if (subscribers == 0 && await place.TakeBackAsync().ConfigureAwait(false))
                        continue;

                    return subscribers > 0;
                }

                if (!settlesItself)
                {
                    throw new RecoveryStateUnconfirmedException(_correlationId, new InvalidOperationException(
                        $"NATS subscriber liveness for correlationId '{_correlationId}' could not be probed."));
                }

                var clock = _owner._timeProvider;
                _inDoubtSince ??= clock.GetTimestamp();
                var left = _longestDoubt - clock.GetElapsedTime(_inDoubtSince.Value);
                if (left <= TimeSpan.Zero || _owner._hostStopping.IsCancellationRequested)
                {
                    throw new RecoveryStateUnconfirmedException(_correlationId, new InvalidOperationException(
                        $"NATS subscriber liveness for correlationId '{_correlationId}' could not be probed: nobody listens, but this process's connection came back less than " +
                        $"{ReconnectGrace.TotalSeconds:0} seconds ago, and a waiter that was cut off as well may not have subscribed again yet. Its recovery callback was not run. Retry the publish."));
                }

                if (_owner._publishesInDoubt.TryPass())
                {
                    SafeLog.Try((Logger: _owner._logger, LongestDoubt: _longestDoubt, CorrelationId: _correlationId), static state => state.Logger.LogWarning(
                        "The NATS connection was away until moments ago, so live waiters may not have subscribed again yet. A response that finds no waiter waits for that, for up to {LongestDoubt}, before a recovery callback is run or the publish is refused. One such warning a minute; this one is for correlationId {CorrelationId}.",
                        state.LongestDoubt,
                        state.CorrelationId));
                }

                place.GiveAway();
                using var ended = CancellationTokenSource.CreateLinkedTokenSource(_cancellationToken, _owner._hostStopping);
                await Task.Delay(left < AskAgainAfter ? left : AskAgainAfter, clock, ended.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                _cancellationToken.ThrowIfCancellationRequested();
            }
        }
    }

    /// <summary>
    /// For how long one publish goes on asking whether a waiter is back. Refused at once, a job that publishes its own
    /// response would be run again, with all its side effects, and five runs five seconds apart are over long before the
    /// grace is. Five of this length outlast it, also where a broker delivers again without a pause. It is shorter than the
    /// 30 s after which Amazon SQS by default delivers a message again, although its handler still runs.
    /// </summary>
    internal static readonly TimeSpan LongestDoubt = TimeSpan.FromSeconds(20);

    /// <summary>
    /// The same for a response from the ingress, which publishes one delivery up to four times: together they take as long
    /// as one publish by a job.
    /// </summary>
    internal static readonly TimeSpan LongestDoubtPerIngressTry = LongestDoubt / 4;

    /// <summary>The pause between two questions: a waiter that is back is noticed within that time.</summary>
    private static readonly TimeSpan AskAgainAfter = TimeSpan.FromSeconds(1);

    // Many publishes can be in doubt at the same time.
    private readonly Throttle _publishesInDoubt = new(TimeSpan.FromMinutes(1));

    // ---------------------------------------------------------------------------------------
    // Registrations whose waits are over and whose delete has failed

    /// <summary>The longest time for one delete.</summary>
    private static readonly TimeSpan OwedDeleteLimit = NatsRecoveryStateStore.PublishPathLimit;

    /// <summary>How long the last try may take, for all of them together, when the channel is disposed: the process is about to end.</summary>
    private static readonly TimeSpan LastDeletesLimit = TimeSpan.FromSeconds(5);

    /// <summary>How many of them are deleted at once.</summary>
    private const int OwedDeletesAtOnce = 8;

    private readonly OwedDeletes _owedDeletes;
    private readonly CancellationTokenSource _disposing = new();
    private readonly object _repeatGate = new();
    private Task? _repeating;
    private bool _isDisposed;
    private TaskCompletionSource _connectionIsBack = NewSignal();

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly Throttle _failedDeletes = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// Deletes one registration. Fails after <see cref="OwedDeleteLimit"/> while NATS is away, because the client itself
    /// waits for it, and when every attempt loses to another writer of the key: the waits of a large fan-out end together.
    /// </summary>
    private Task DeleteRegistrationAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
        => BoundedCall.RunAsync(
            token => _recoveryStateStore is NatsRecoveryStateStore store
                ? store.DeleteAsync(correlationId, registrationId, token)
                : _recoveryStateStore.TryDeleteAsync(correlationId, registrationId, token),
            OwedDeleteLimit,
            "Deleting the recovery registration of a wait that is over",
            cancellationToken,
            _timeProvider);

    /// <summary>
    /// A wait is over, and its registration could not be deleted. Only this process knows that it is over: left behind, the
    /// registration would run the wait's callback for a late response, up to <see cref="AsyncResponseChannelOptions.RecoveryStateExpiry"/>
    /// later. So the delete is repeated until it gets through.
    /// </summary>
    private void RepeatDeleteLater(string correlationId, Guid registrationId, Exception failure, bool mayNotExist)
    {
        lock (_repeatGate)
        {
            if (!_isDisposed)
            {
                _owedDeletes.Add(correlationId, registrationId, _options.RecoveryStateExpiry, mayNotExist);
                _repeating ??= StartRepeating();
            }
        }

        SafeLog.Try((Logger: _logger, Level: _failedDeletes.TryPass() ? LogLevel.Error : LogLevel.Debug, Error: failure, CorrelationId: correlationId), static state => state.Logger.Log(
            state.Level,
            state.Error,
            "Failed to delete recovery state for correlationId {CorrelationId}, whose wait is over. The delete is repeated until it gets through, or the process ends; before that, a late response runs the wait's recovery callback. Reported as an error once a minute, for all waits.",
            state.CorrelationId));
    }

    /// <summary>
    /// Outside the context of the wait that happens to be the first: the loop serves all of them, and would keep that
    /// one's Activity and log scope for as long as it runs.
    /// </summary>
    private Task StartRepeating()
    {
        // SuppressFlow throws when flow is suppressed already, and then nothing goes along anyway.
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(RepeatDeletesAsync);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(RepeatDeletesAsync);
    }

    private async Task RepeatDeletesAsync()
    {
        while (true)
        {
            TimeSpan pause;
            Task connectionIsBack;
            lock (_repeatGate)
            {
                if (_isDisposed)
                    break;

                // Under the lock: whoever adds one after this starts the next loop.
                if (_owedDeletes.UntilDue is not { } left)
                {
                    _repeating = null;
                    return;
                }

                (pause, connectionIsBack) = (left, Volatile.Read(ref _connectionIsBack).Task);
            }

            using (var early = CancellationTokenSource.CreateLinkedTokenSource(_disposing.Token))
            {
                await Task.WhenAny(Task.Delay(pause, _timeProvider, early.Token), connectionIsBack).ConfigureAwait(false);
                await early.CancelAsync().ConfigureAwait(false);
            }

            if (!_disposing.IsCancellationRequested)
                await DeleteOwedAsync(connectionIsBack.IsCompleted ? _owedDeletes.TakeAll() : _owedDeletes.TakeDue(), _disposing.Token).ConfigureAwait(false);
        }

        // Once more: nobody can after this process.
        using (var last = new CancellationTokenSource(LastDeletesLimit, _timeProvider))
            await DeleteOwedAsync(_owedDeletes.TakeAll(), last.Token).ConfigureAwait(false);
        if (_owedDeletes.CountOfStored is > 0 and var undeleted)
        {
            SafeLog.Try((Logger: _logger, Count: undeleted), static state => state.Logger.LogWarning(
                "The NATS channel ends, and the recovery registrations of {Count} waits that are over could not be deleted. Until they expire, a late response can run their recovery callbacks, and the watchdog reports them as stuck.",
                state.Count));
        }
    }

    /// <summary>
    /// Deletes the registrations, and puts back what is left. The first failure ends the round: they fail because NATS is
    /// away, and there can be thousands. Those that were not tried go in front, so that one that always fails does not
    /// stand in the way of the others.
    /// </summary>
    private async Task DeleteOwedAsync(IReadOnlyList<OwedDelete> owed, CancellationToken cancellationToken)
    {
        if (owed.Count == 0)
            return;

        var untried = new ConcurrentQueue<OwedDelete>();
        var failed = new ConcurrentQueue<OwedDelete>();
        try
        {
            await Parallel.ForEachAsync(owed, new ParallelOptions { MaxDegreeOfParallelism = OwedDeletesAtOnce }, async (one, _) =>
            {
                if (!failed.IsEmpty)
                {
                    untried.Enqueue(one);
                    return;
                }

                try
                {
                    await DeleteRegistrationAsync(one.CorrelationId, one.RegistrationId, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    failed.Enqueue(one);
                    SafeLog.Try((Logger: _logger, Error: ex, one.CorrelationId), static state => state.Logger.LogDebug(
                        state.Error, "The recovery registration for correlationId {CorrelationId} could not be deleted yet.", state.CorrelationId));
                }
            }).ConfigureAwait(false);
        }
        finally
        {
            _owedDeletes.PutBack([.. untried, .. failed]);
        }
    }

    /// <summary>Ends the repeated deletes with a last try, and waits for that.</summary>
    public async ValueTask DisposeAsync()
    {
        Dispose();
        Task? repeating;
        lock (_repeatGate)
            repeating = _repeating;
        if (repeating is not null)
            await repeating.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>The same without waiting for it.</summary>
    public void Dispose()
    {
        lock (_repeatGate)
            _isDisposed = true;
        _disposing.Cancel();
    }
}

/// <summary>
/// Internal settlement marker: the consume loop faulted the wait (a transport failure — nothing
/// was delivered). Never escapes the channel: registration converts a marked settlement into a
/// thrown registration failure, and the public ResponseTask unwraps it to the original exception.
/// </summary>
internal sealed class NatsConsumeLoopException(Exception inner)
    : Exception("The NATS response subscription loop failed.", inner);
