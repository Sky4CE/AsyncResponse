using Microsoft.Extensions.Logging;
using System.Text.Json;
using System.Threading.Channels;

namespace AsyncResponse.Transports;

// Shared source for the database-backed worker transports (PostgreSQL, SQL Server, MongoDB),
// mirroring src/Channels/Shared/DbChannelShared.cs: each transport csproj pulls this file in via
// <Compile Include="..\Shared\DbTransportShared.cs" />, so the base class compiles INTO each
// provider assembly against that provider's concrete seam types. The seam is bound per project
// with global using aliases (declared at the top of the provider's MessageDispatcher file):
//
//   DbTransportOptions          -> the provider's transport options (e.g. PostgreSqlAsyncResponseTransportOptions)
//   DbSubscriberOptions         -> the provider's subscriber options (e.g. PostgreSqlSubscriberOptions)
//   DbTransportDelivery         -> the provider's claimed-delivery type (e.g. PostgreSqlTransportDelivery)
//   DbSubscriberRole            -> the provider's subscriber-role enum
//   DbAckMode                   -> the provider's ack-mode enum
//   DbTransportOptionsValidator -> the provider's static options validator
//   DbBackgroundFailureContext  -> the provider's OnBackgroundFailure context type
//
// Because the aliases resolve to concrete sealed types at compile time, delivery calls stay
// direct — no interface dispatch on the per-message path. The derived dispatcher supplies only what
// differs between providers: three display strings — the provider name rendered into log messages,
// the queue-item noun ("row"/"document"), and the lowercase telemetry tag — and the driver's
// transient-fault classifier, which decides whether a failed settlement is retried
// (IsTransientSettlementFault).

/// <summary>
/// Applies acknowledgement, redelivery, and dead-letter policy to database transport deliveries:
/// ack-after-handler with fenced lease renewal, opt-in early ACK behind a bounded in-process
/// queue with drain-on-dispose, attempt-capped dead-lettering, and the consumer receive span.
/// Derived dispatchers supply the provider display name, queue-item noun, telemetry tag, and the
/// driver's transient-fault classifier.
/// </summary>
internal abstract class DbMessageDispatcherBase : IAsyncDisposable
{
    private readonly Func<DbTransportDelivery, CancellationToken, Task> _handler;
    private readonly DbTransportOptions _options;
    private readonly DbSubscriberOptions _subscriberOptions;
    private readonly ILogger _logger;
    private readonly DbSubscriberRole _role;
    private readonly string _providerName;
    private readonly string _unitNoun;
    private readonly string _receiveActivityName;
    private readonly string _transportTag;
    private readonly string _roleTagName;
    private readonly string _ackModeTagName;
    private readonly TimeProvider _timeProvider;
    private readonly CancellationToken _hostStopping;

    private readonly Channel<DbTransportDelivery>? _backgroundQueue;
    private readonly Task[]? _backgroundWorkers;
    private readonly CancellationTokenSource? _backgroundCts;

    // The already-ACKed jobs that the background workers have taken from the queue and are not done with, and
    // those of them that would be lost with the process: the handler still runs, or its failure is not on
    // record yet. The rest are only being reported to OnBackgroundFailure.
    private int _inHand;
    private int _withoutRecord;

    protected DbMessageDispatcherBase(
        Func<DbTransportDelivery, CancellationToken, Task> handler,
        DbTransportOptions options,
        DbSubscriberOptions subscriberOptions,
        ILogger logger,
        DbSubscriberRole role,
        string providerName,
        string unitNoun,
        string telemetryName,
        TimeProvider? timeProvider = null,
        CancellationToken hostStopping = default)
    {
        DbTransportOptionsValidator.ValidateSubscriber(options, subscriberOptions, role.ToString());

        _handler = handler;
        _options = options;
        _subscriberOptions = subscriberOptions;
        _logger = logger;
        _role = role;
        _providerName = providerName;
        _unitNoun = unitNoun;
        _receiveActivityName = $"asyncresponse.{telemetryName}.receive";
        _transportTag = telemetryName;
        _roleTagName = $"asyncresponse.{telemetryName}.role";
        _ackModeTagName = $"asyncresponse.{telemetryName}.ack_mode";

        // Clocks the lease-renewal beat and the parked claim's lease age (a test seam; the system
        // clock when omitted).
        _timeProvider = timeProvider ?? TimeProvider.System;

        // A worker subscriber's WorkerIntakeGate.HostStopping: once it fires, a delivery is handed
        // back instead of started or early-ACKed. It never fires for a response subscriber (host
        // stop does not interrupt waiters) or without a registered host lifetime.
        _hostStopping = hostStopping;

        if (subscriberOptions.AckMode is DbAckMode.AckAfterEnqueue)
        {
            _backgroundQueue = Channel.CreateBounded<DbTransportDelivery>(new BoundedChannelOptions(subscriberOptions.BackgroundQueueCapacity)
            {
                SingleReader = false,
                SingleWriter = true,
                FullMode = BoundedChannelFullMode.Wait
            });
            _backgroundCts = new CancellationTokenSource();
            _backgroundWorkers = new Task[subscriberOptions.BackgroundWorkerCount];
            for (var i = 0; i < _backgroundWorkers.Length; i++)
                _backgroundWorkers[i] = Task.Run(() => BackgroundWorkerLoopAsync(_backgroundCts.Token));
        }
    }

    /// <summary>Handles one claimed queue item.</summary>
    public async Task HandleAsync(DbTransportDelivery delivery, CancellationToken cancellationToken)
    {
        // Worker intake stops at host stop (WorkerIntakeGate). The subscriber loop claims nothing
        // once ApplicationStopping has fired, but a claim already in flight at that moment still
        // lands here: hand it straight back — released for immediate redelivery, neither started
        // nor early-ACKed — so a live replica runs it, instead of this host running it up to its
        // first flow wait and handing it back there (a lock held until the lease lapses, or under
        // early ACK a wake-up already settled and turned into a dead-letter copy). The claim's
        // attempt is spent either way.
        if (_hostStopping.IsCancellationRequested)
        {
            await NakWhileStoppingAsync(delivery, TimeSpan.Zero).ConfigureAwait(false);
            return;
        }

        // Pre-execution cap, BEFORE either ack mode. HandleFailureAsync below is the only other
        // place the cap is consulted, and it runs only when the handler THREW — so a delivery that
        // ends any other way (the process dies mid-handler, the host is killed, the lease lapses
        // while the DB is unreachable at settlement) never reaches it. The claim already stamped
        // attempts+1, so the row comes back at attempts cap+1, cap+2, ... and would be executed
        // again every time: redelivered forever, killing each replica in turn, and never
        // dead-lettered — the opposite of what MaxDeliveryAttempts documents. Settlement uses
        // CancellationToken.None for the usual reason: burying a poison row must not be abandoned
        // half-done by a shutdown. Mirrors the Redis dispatcher's AlreadyExceededDeliveryAttempts.
        var cap = _subscriberOptions.MaxDeliveryAttempts;
        if (cap > 0 && delivery.Attempt > cap)
        {
            // Every log line on a settle path goes through SafeLog: a throwing logging provider
            // (Microsoft.Extensions.Logging rethrows a provider's failure) must not skip the
            // settlement after it and tear the subscriber down with the row still claimed. With
            // DeadLetterEnabled = false the store drops the row instead of burying it, and the line
            // says so rather than claim a copy.
            SafeLog.Try((Self: this, Delivery: delivery, Cap: cap), static s =>
            {
                if (s.Self._options.DeadLetterEnabled)
                {
                    s.Self._logger.LogError(
                        "{Provider} message on queue {Queue} ({Role}) arrived on attempt {Attempt} with a cap of {MaxDeliveryAttempts}; dead-lettering without executing it.",
                        s.Self._providerName,
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt,
                        s.Cap);
                }
                else
                {
                    s.Self._logger.LogError(
                        "{Provider} message on queue {Queue} ({Role}) arrived on attempt {Attempt} with a cap of {MaxDeliveryAttempts}; dropping it without executing it (DeadLetterEnabled is false, so no dead-letter copy is written).",
                        s.Self._providerName,
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt,
                        s.Cap);
                }
            });

            var buried = await DeadLetterSwallowingFailureAsync(
                    delivery,
                    new InvalidOperationException(
                        $"Message exceeded {cap} delivery attempts without settling (attempt {delivery.Attempt})."),
                    deleteOriginal: true)
                .ConfigureAwait(false);

            if (!buried)
            {
                SafeLog.Try((Self: this, Delivery: delivery), static s => s.Self._logger.LogWarning(
                    "{Provider} dead-letter publish failed for over-cap message on queue {Queue} ({Role}); releasing for retry.",
                    s.Self._providerName,
                    s.Delivery.Queue,
                    s.Self._role));
                await NakSwallowingFailureAsync(delivery, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        if (_subscriberOptions.AckMode is DbAckMode.AckAfterEnqueue)
        {
            await HandleEarlyAckAsync(delivery, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            // While the handler runs, a fenced heartbeat keeps extending the claim's lease at
            // LockTimeout/3 cadence so a slow handler does not let the lock lapse and a competing
            // subscriber re-claim (and duplicate-process) the queue item. The heartbeat MUST be
            // armed before any user code runs: a handler can burn its lease entirely
            // synchronously (CPU work or blocking I/O before its first await), and only an
            // already-armed beat — firing on a timer thread — renews under a blocked handler
            // thread. Teardown is exception-free (SuppressThrowing beat), so the always-armed
            // loop costs allocations per delivery, not a thrown TaskCanceledException.
            //
            // The source is NOT linked to the subscriber's stopping token (SQS/NATS parity): the
            // handler takes no token and keeps running through the host's stop budget — longer if
            // the operator raised HostOptions.ShutdownTimeout to let long jobs finish — so a beat
            // that stopped with the subscriber let locked_until pass under a live handler, a peer
            // (a new replica in a rolling deploy) claimed the row and ran it concurrently, and the
            // original's fenced ack silently no-opped. The beat ends only when the handler does.
            using var renewalCancellation = new CancellationTokenSource();
            var renewalTask = RenewLeaseLoopAsync(delivery, renewalCancellation.Token);
            try
            {
                await ExecuteHandlerAsync(delivery, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                renewalCancellation.Cancel();
                ObserveRenewal(renewalTask);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Host shutdown, not a handler failure: NAK would burn an attempt and dead-letter
            // would bury healthy work once the cap is reached. Leave the claim unsettled — the
            // lease lapses on its own and at-least-once redelivery applies after restart.
            throw;
        }
        catch (DurableFlowInterruptedException ex)
        {
            // The flow engine's "host is stopping, hand this delivery back" signal — the same
            // shutdown as above, but it arrives BEFORE this subscriber's own token is cancelled:
            // ApplicationStopping fires ahead of every hosted service's StopAsync, and the worker
            // subscriber, registered first, is stopped last. Treated as a handler failure it logged
            // "failed on attempt N", marked the receive span as an error, NAKed — and at the cap
            // buried the flow's wake-up with a "Host is stopping" reason. Leave the claim unsettled
            // exactly like the stop path (the heartbeat ends with the handler, so the lease lapses
            // and the row is redelivered after the restart), and RETURN rather than rethrow: with
            // a live token, a rethrow reads to the supervisor as a subscriber fault.
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogDebug(
                s.Error,
                "{Provider} message {MessageId} on queue {Queue} ({Role}) was handed back by a stopping host; leaving the claim unsettled for redelivery.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role));
            return;
        }
        catch (Exception ex)
        {
            await HandleFailureAsync(delivery, ex, cancellationToken).ConfigureAwait(false);
            return;
        }

        // The ack runs outside the handler's try/catch: a transient ack failure after a
        // successful handler must not be misread as a handler failure — NAK/dead-letter here
        // would redeliver (or bury) work whose side effects already completed. A transient fault
        // is retried (SettleAsync): the heartbeat has stopped, so a single lost ack used to let the
        // lease lapse and a peer run the completed job again. What still fails is swallowed and
        // logged; the claim's lease lapses on its own and at-least-once redelivery applies.
        try
        {
            await SettleAsync(delivery, nakDelay: null, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                s.Error,
                "Failed to ACK {Provider} message {MessageId} on queue {Queue} ({Role}) after a successful handler; the lease will lapse and the {Unit} may be redelivered.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Self._unitNoun));
        }
    }

    /// <param name="delivery">The claimed delivery whose lease is renewed.</param>
    /// <param name="cancellationToken">Ends the loop (the handler finished, or the park ended).</param>
    /// <param name="park">The early-ACK park's view of the lease, when the loop runs for a parked
    /// claim: dated by every renew that lands, and marked lost when a renew reports the
    /// <c>lock_id</c> fence gone — positive knowledge that a peer re-claimed (or finished) the row,
    /// since the renew is fenced on <c>lock_id</c> alone — or when renewals are still failing once
    /// <c>LockTimeout</c> has passed since the last one that landed.</param>
    private async Task RenewLeaseLoopAsync(DbTransportDelivery delivery, CancellationToken cancellationToken, ParkedLease? park = null)
    {
        // A third of the lease, and a FAILED beat retries on a short backoff instead of waiting out
        // another full beat. At LockTimeout/2 with the retry one more beat away, the retry landed
        // at claim + LockTimeout — after locked_until, every time: ONE transient renew failure (a
        // command timeout, a broken pooled connection, a SQL Server 1205 deadlock victim)
        // guaranteed the lease lapsed, a peer claimed the row within its EmptyPollDelay, and a
        // healthy long handler ran twice concurrently. Now a failed beat leaves two thirds of the
        // lease for retries that start a second (or LockTimeout/10) apart. Both waits are floored
        // at a millisecond: Task.Delay truncates to whole milliseconds, and a zero wait would spin.
        //
        // The retries back off from there (RenewRetryDelay): at a fixed second apart, a database
        // outage had every in-flight delivery renewing once a second for as long as it lasted —
        // past locked_until too — so the fleet's renewal load rose about twentyfold exactly while
        // the store was failing.
        var interval = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, _options.LockTimeout.Ticks / 3));
        var retryInterval = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, Math.Min(TimeSpan.TicksPerSecond, _options.LockTimeout.Ticks / 10)));
        var wait = interval;
        var failures = 0;

        // The local start of the last renew that landed: the database stamps locked_until = now +
        // LockTimeout only once the statement runs, so the lease lasts at least LockTimeout past it.
        // Until one lands, the loop's (or the park's) start stands in for the claim.
        var leaseStart = park?.LastRenewStart ?? _timeProvider.GetTimestamp();
        try
        {
            while (true)
            {
                // Exception-free beat: the loop is cancelled once per delivery when the handler
                // finishes, and a thrown-and-caught TaskCanceledException per message dominated
                // the dispatch cost. SuppressThrowing observes the cancelled delay without
                // throwing; cancellation still disarms the underlying timer immediately.
                await Task.Delay(wait, _timeProvider, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (cancellationToken.IsCancellationRequested)
                    return; // The handler finished or the subscriber is stopping.

                // Every attempt is BOUNDED by the beat interval (the stores honor the token: connect,
                // command, and SqlClient's CommandTimeout backstop). Unbounded, a renew hung on a
                // black-holed pooled connection, a failover, or a lock wait inherited the provider's
                // command timeout — 30 s on Npgsql/SqlClient, none on MongoDB — which outlasted the
                // two thirds of the lease left after the beat, so the lease lapsed before the
                // short-backoff retry below ever ran and a peer re-ran a healthy handler. A timed-out
                // attempt is a failed beat: retried, on a fresh connection, inside the lease.
                var attemptStart = _timeProvider.GetTimestamp();
                bool renewed;
                try
                {
                    using var attemptTimeout = new CancellationTokenSource(interval, _timeProvider);
                    using var attempt = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, attemptTimeout.Token);
                    renewed = await delivery.RenewAsync(attempt.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (cancellationToken.IsCancellationRequested)
                        return;

                    // A parked claim has no handler under it to protect, only a queue slot to wait
                    // for — and once LockTimeout has passed since the last renew that landed, a
                    // peer may already hold the row: a renew that keeps FAILING (this host cut off
                    // from the database while its peers are not) can never report the fence gone,
                    // so waiting for that answer enqueued a job a peer was already running. Lost:
                    // the park drops it, and the row itself stays claimable.
                    if (park is not null && _timeProvider.GetElapsedTime(leaseStart) >= _options.LockTimeout)
                    {
                        park.MarkLost();
                        SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                            s.Error,
                            "Lease of parked {Provider} message {MessageId} on queue {Queue} ({Role}) could not be renewed within LockTimeout; treating it as lost — another subscriber may process it (at-least-once preserved).",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Delivery.Queue,
                            s.Self._role));
                        return;
                    }

                    // Keep retrying past locked_until too: the renew is fenced on lock_id alone,
                    // so until a peer actually re-claims the row a late renew still re-establishes
                    // the lease. Only the first failure of a streak is a warning — a database
                    // outage would otherwise log one per retry per in-flight delivery.
                    failures++;
                    wait = RenewRetryDelay(failures, retryInterval, interval, leaseStart);
                    SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Level: failures == 1 ? LogLevel.Warning : LogLevel.Debug, Delay: wait), static s => s.Self._logger.Log(
                        s.Level,
                        s.Error,
                        "Failed to renew the lease of {Provider} message {MessageId} on queue {Queue} ({Role}); retrying in {RetryDelay}, backing off, until it succeeds or the lease is lost.",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delay));
                    continue;
                }

                // The beat is not joined before settlement (see ObserveRenewal), so a renew that
                // was in flight when the handler finished can land AFTER the fenced ack/NAK cleared
                // the row's lock_id. That "no match" is the settlement's own doing, not a lost lease.
                if (cancellationToken.IsCancellationRequested)
                    return;

                if (!renewed)
                {
                    // The lock_id fence no longer matches: the lease expired and another subscriber
                    // claimed the queue item. Stop renewing; the fenced ack/NAK will no-op for this
                    // claim. The park hears it before the log line runs.
                    park?.MarkLost();
                    SafeLog.Try((Self: this, Delivery: delivery), static s => s.Self._logger.LogWarning(
                        "Lease of {Provider} message {MessageId} on queue {Queue} ({Role}) was lost; another subscriber may process it (at-least-once preserved).",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Delivery.Queue,
                        s.Self._role));
                    return;
                }

                leaseStart = attemptStart;
                park?.Renewed(attemptStart);
                failures = 0;
                wait = interval;
            }
        }
        catch (OperationCanceledException)
        {
            // A cancellation surfacing through RenewAsync while the token fires; the beat wait
            // itself never throws.
        }
    }

    /// <summary>
    /// The wait before the next renew after <paramref name="failures"/> consecutive failed ones:
    /// exponential with half-jitter from <paramref name="retryInterval"/> up to the beat
    /// <paramref name="interval"/> (<see cref="AsyncResponseRetry.Backoff"/>), except that while the
    /// lease is still in hand the wait never reaches past its last <paramref name="retryInterval"/>:
    /// one attempt always lands just before the lease lapses, so a blip that clears anywhere inside
    /// the lease still renews it (the backoff alone could jump from inside the lease to past it).
    /// Past <c>locked_until</c> the plain backoff applies.
    /// </summary>
    private TimeSpan RenewRetryDelay(int failures, TimeSpan retryInterval, TimeSpan interval, long leaseStart)
    {
        var delay = AsyncResponseRetry.Backoff(failures, retryInterval, interval);
        var untilLastRetry = _options.LockTimeout - retryInterval - _timeProvider.GetElapsedTime(leaseStart);
        if (untilLastRetry > TimeSpan.Zero && delay > untilLastRetry)
            delay = untilLastRetry;

        return TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, delay.Ticks));
    }

    /// <summary>
    /// What a claim parked on the full early-ACK queue knows of its lease: <see cref="Lost"/> fires
    /// once the heartbeat has positive knowledge (the <c>lock_id</c> fence no longer matched, or
    /// renewals kept failing past <c>LockTimeout</c>), and <see cref="LastRenewStart"/> dates the
    /// lease — the local start of the last renew that landed, the park's own start before any — so
    /// the park can judge its age itself when a slot frees before the heartbeat has run again (a GC
    /// or VM pause resumes the in-memory write and the timer-driven beat in either order).
    /// </summary>
    private sealed class ParkedLease(long parkStart) : IDisposable
    {
        private long _lastRenewStart = parkStart;

        public CancellationTokenSource Lost { get; } = new();

        public long LastRenewStart => Volatile.Read(ref _lastRenewStart);

        public void Renewed(long attemptStart) => Volatile.Write(ref _lastRenewStart, attemptStart);

        /// <summary>True once <paramref name="lockTimeout"/> has passed since <see cref="LastRenewStart"/>.</summary>
        public bool IsLapsed(TimeProvider clock, TimeSpan lockTimeout) => clock.GetElapsedTime(LastRenewStart) >= lockTimeout;

        public void MarkLost()
        {
            try
            {
                Lost.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // The park already ended and disposed its source; nobody is listening.
            }
        }

        public void Dispose() => Lost.Dispose();
    }

    // Single choke point for handler execution so both ACK modes emit the consumer receive span.
    private async Task ExecuteHandlerAsync(DbTransportDelivery delivery, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            _receiveActivityName,
            System.Diagnostics.ActivityKind.Consumer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", _transportTag);
        activity?.SetTag(_roleTagName, _role.ToString());
        activity?.SetTag(_ackModeTagName, _subscriberOptions.AckMode.ToString());
        activity?.SetTag("messaging.system", _transportTag);
        activity?.SetTag("messaging.destination.name", delivery.Queue);
        activity?.SetTag("messaging.message.id", delivery.Id.ToString());
        activity?.SetTag("messaging.message.delivery_attempt", delivery.Attempt);

        if (delivery.Headers.TryGetValue(_options.CorrelationIdHeader, out var correlationId))
            AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        try
        {
            await _handler(delivery, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not DurableFlowInterruptedException)
        {
            // A stopping host's hand-back (DurableFlowInterruptedException) is not a handler error:
            // HandleAsync leaves the claim unsettled for redelivery, so an error-status span only
            // put a failure on every trace of a routine shutdown.
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// The cancelled lease-renewal heartbeat is NOT joined before settlement. Every settlement (ack,
    /// NAK, dead-letter) is fenced by <c>lock_id</c> in all three stores, so a beat still in flight
    /// is a no-op against it — and a join held the ack behind a slow renew (which then pinned
    /// <see cref="CancellationToken.None"/> for its connect and command; each attempt is now bounded
    /// by the beat interval): a handler that had already SUCCEEDED waited on a degraded database until the lease it was trying to extend had
    /// lapsed, and the row was claimed and run again before its ack went out. (While the subscriber
    /// is stopping the wait was also up to <c>LockTimeout</c> of the host's stop budget, a term no
    /// shutdown validator sums.) The loop swallows its own faults; observe defensively and let the
    /// beat finish on its own.
    /// </summary>
    private static void ObserveRenewal(Task renewalTask)
        => _ = renewalTask.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    private async Task HandleEarlyAckAsync(DbTransportDelivery delivery, CancellationToken cancellationToken)
    {
        if (!_backgroundQueue!.Writer.TryWrite(delivery))
        {
            // Saturated: wait for a worker to free a slot instead of NAKing. The subscriber loop
            // treats every claimed row as progress and re-claims immediately, so NAK-on-full spins
            // at full database rate — one claim plus one NAK round trip per queued row, each NAK
            // burning an attempt (and on PostgreSQL notifying the whole fleet to come do the same).
            // Parking here pauses the claim loop, which is the actual backpressure (mirrors the
            // RabbitMQ/Kafka/NATS pause); the queue is built with FullMode.Wait for exactly this.
            SafeLog.Try(this, static self => self._logger.LogDebug("Background queue full for {Provider} {Role}; pausing the claim loop until capacity frees.", self._providerName, self._role));

            // The park is unbounded by design, but the claim's lease is not — and in early-ACK
            // mode the inline path's heartbeat never runs, so nothing renews it. A park longer
            // than LockTimeout would let the lock lapse, a competing subscriber re-claim and run
            // the row, and this subscriber enqueue its own copy once the park completes: one job,
            // two concurrent executions, with the second ack's lock_id fence failing silently.
            // Arm the same fenced heartbeat as the inline path for exactly the park's duration.
            //
            // The park also listens for the heartbeat's "lease lost": a renew that no longer matches
            // the lock_id fence means a peer re-claimed the row (the database was unreachable from
            // here for most of a LockTimeout, a long GC or VM pause). Enqueueing it anyway once
            // capacity freed ran a job a peer already owned — or had finished — a second time,
            // with this ack's fence then failing silently. Drop it instead: not ours any more. A
            // renew that keeps THROWING never answers "fence gone", so the lease's age counts too:
            // once LockTimeout has passed since the last renew that landed, a peer may hold the
            // row, and the park drops it the same way (the heartbeat signals it; the park judges
            // the age itself when a slot frees before the heartbeat has run again).
            //
            // Host stop ends the park too (WorkerIntakeGate): a delivery never enqueued is released
            // for a live replica at once, rather than enqueued, early-ACKed and run up to its first
            // flow wait on a host that is stopping.
            using var lease = new ParkedLease(_timeProvider.GetTimestamp());
            using var renewalCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            using var parkCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lease.Lost.Token, _hostStopping);
            var renewalTask = RenewLeaseLoopAsync(delivery, renewalCancellation.Token, lease);
            try
            {
                // WaitToWriteAsync + TryWrite rather than WriteAsync, so the lease is judged again
                // between the slot freeing and the write. The subscriber loop is the queue's only
                // writer, so the slot this wait saw free is still free for the TryWrite; a TryWrite
                // that fails anyway means the dispatcher completed the queue in between.
                while (true)
                {
                    if (!await _backgroundQueue.Writer.WaitToWriteAsync(parkCancellation.Token).ConfigureAwait(false))
                        throw new ChannelClosedException();

                    if (lease.Lost.IsCancellationRequested || lease.IsLapsed(_timeProvider, _options.LockTimeout))
                    {
                        DropLostLease(delivery);
                        return;
                    }

                    // A slot can free in the same instant ApplicationStopping fires, and the wait
                    // then completes true rather than cancelled: judge host stop again before the
                    // write, or the delivery is enqueued and early-ACKed on a stopping host.
                    if (_hostStopping.IsCancellationRequested)
                    {
                        await NakWhileStoppingAsync(delivery, TimeSpan.Zero).ConfigureAwait(false);
                        return;
                    }

                    if (_backgroundQueue.Writer.TryWrite(delivery))
                        break;
                }
            }
            catch (OperationCanceledException) when (lease.Lost.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                DropLostLease(delivery);
                return;
            }
            catch (Exception ex) when (ex is OperationCanceledException or ChannelClosedException)
            {
                // Subscriber stopping, host stopping or dispatcher draining while parked: the
                // delivery was never enqueued, so release it promptly — at host stop with no delay,
                // for a live replica to take at once; if the NAK itself fails the lease lapses to
                // the same effect.
                await NakWhileStoppingAsync(
                        delivery,
                        _hostStopping.IsCancellationRequested ? TimeSpan.Zero : _subscriberOptions.RedeliveryDelay)
                    .ConfigureAwait(false);
                return;
            }
            finally
            {
                renewalCancellation.Cancel();
                ObserveRenewal(renewalTask);
            }
        }

        // Same rule as the post-handler ACK above: the delivery is already owned by a background
        // worker, so an ACK failure must not escape and tear down the subscriber — that would
        // drain the workers (running the handler) while the un-ACKed row is re-claimed and run
        // again. A transient fault is retried first (SettleAsync) — the job is already running on
        // a background worker and nothing renews this claim any more, so a lost ack let a peer run
        // the same job CONCURRENTLY once the lease lapsed. Swallow and log what still fails; the
        // lease lapses and at-least-once redelivery applies.
        try
        {
            await SettleAsync(delivery, nakDelay: null, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                s.Error,
                "Failed to ACK {Provider} message {MessageId} on queue {Queue} ({Role}) after enqueueing it for background execution; the lease will lapse and the {Unit} may be redelivered.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Self._unitNoun));
        }
    }

    // No NAK for a parked claim whose lease is lost: the fence is gone (or may be), so it would
    // no-op against the new owner's claim — and the row stays claimable either way.
    private void DropLostLease(DbTransportDelivery delivery)
        => SafeLog.Try((Self: this, Delivery: delivery), static s => s.Self._logger.LogDebug(
            "{Provider} message {MessageId} on queue {Queue} ({Role}) lost its lease while parked on a full background queue; dropped without enqueueing it.",
            s.Self._providerName,
            s.Delivery.Id,
            s.Delivery.Queue,
            s.Self._role));

    /// <summary>
    /// Whether a settlement (ACK/NAK) fault is worth another attempt: the provider's transient-fault
    /// classifier. The base accepts only a client-side <see cref="TimeoutException"/>, which every
    /// provider raises for a lost round trip.
    /// </summary>
    protected virtual bool IsTransientSettlementFault(Exception exception) => exception is TimeoutException;

    private static readonly TimeSpan SettlementRetryBaseDelay = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan SettlementRetryMaxDelay = TimeSpan.FromSeconds(1);

    // How long a settlement may fail before a Warning says so. A blip is over by then.
    private static readonly TimeSpan SettlementQuietTime = TimeSpan.FromSeconds(5);

    /// <summary>
    /// ACKs (<paramref name="nakDelay"/> null) or NAKs the claim, retrying a transient fault.
    /// <para>
    /// The settlement was the one database write on the success path with no retry: the heartbeat
    /// stops when the handler does, so ONE transient fault on the fenced <c>DELETE</c> — a deadlock
    /// victim, a command timeout, the first command on a pooled connection a failover broke — left
    /// a completed job's row leased until <c>locked_until</c>, and then a subscriber (this one or a
    /// peer) claimed and ran it again. Retrying is safe because both statements are fenced on
    /// <c>lock_id</c> and idempotent: a retry after a commit whose reply was lost, or after a peer
    /// re-claimed the row, matches nothing. Each attempt opens a fresh connection (the stores rent
    /// one per statement).
    /// </para>
    /// <para>
    /// It goes on for one <c>LockTimeout</c>. The lease ends that long after its last renewal, which was
    /// before the handler ended, so it is over by then. Given up earlier, over a failover of some seconds,
    /// a finished job runs again, and after an early ACK beside itself. Trying on past the end of the lease
    /// does no harm: the row keeps this claim's <c>lock_id</c> until somebody else takes it. Nothing is
    /// claimed meanwhile, but a database that cannot be reached has nothing to give either. Once the
    /// subscriber or the host is stopping it is a third of that, since the services that stop after this
    /// one need the rest of the host's stop budget; a try that gets no answer is not waited for any longer
    /// either (see <see cref="WaitForSettlementAsync"/>).
    /// </para>
    /// <para>
    /// Not used for <see cref="NakWhileStoppingAsync"/>: a release that fails while stopping only
    /// delays redelivery by the rest of the lease (the job was never started), and retrying it
    /// would spend the host's stop budget on that.
    /// </para>
    /// </summary>
    private async Task SettleAsync(DbTransportDelivery delivery, TimeSpan? nakDelay, CancellationToken stopping)
    {
        var started = _timeProvider.GetTimestamp();
        var said = false;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await WaitForSettlementAsync(
                    nakDelay is { } delay ? delivery.NakAsync(delay) : delivery.AckAsync(), started, stopping).ConfigureAwait(false);
                return;
            }
            catch (Exception ex)
            {
                // Classified in the body, not the filter (AsyncResponseRetry's rule): a fault
                // inside an exception filter is swallowed and reads as "not transient".
                if (!IsTransientSettlementFault(ex))
                    throw;

                var budget = stopping.IsCancellationRequested || _hostStopping.IsCancellationRequested
                    ? SettlementStopBudget
                    : _options.LockTimeout;
                var wait = AsyncResponseRetry.Backoff(attempt, SettlementRetryBaseDelay, SettlementRetryMaxDelay);
                var failing = _timeProvider.GetElapsedTime(started);
                if (failing + wait >= budget)
                    throw;

                if (!said && failing >= SettlementQuietTime)
                {
                    said = true;
                    SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Failing: failing, Budget: budget, Nak: nakDelay is not null), static s => s.Self._logger.LogWarning(
                        s.Error,
                        "{Settlement} of {Provider} message {MessageId} on queue {Queue} ({Role}) has been failing for {Elapsed}. It is repeated for up to {Budget} in all, and this subscriber claims nothing meanwhile.",
                        s.Nak ? "The release" : "The ACK",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Failing,
                        s.Budget));
                }

                SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Attempt: attempt, Nak: nakDelay is not null), static s => s.Self._logger.LogDebug(
                    s.Error,
                    "{Settlement} of {Provider} message {MessageId} on queue {Queue} ({Role}) failed transiently on attempt {Attempt}; retrying.",
                    s.Nak ? "NAK" : "ACK",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Attempt));
                await Task.Delay(wait, _timeProvider).ConfigureAwait(false);
            }
        }
    }

    /// <summary>What a settlement gets in all, counted from its first try, once the subscriber or the host is stopping.</summary>
    private TimeSpan SettlementStopBudget => TimeSpan.FromTicks(_options.LockTimeout.Ticks / 3);

    /// <summary>
    /// Waits for one try of a settlement. The store ends it at a limit of its own, which knows nothing of a
    /// stop. So from the moment the subscriber or the host is stopping, which may be in the middle of the
    /// try, it is waited for only until <see cref="SettlementStopBudget"/> is used up. It is left running
    /// then, and may still get through while the rest of the host stops.
    /// </summary>
    private async Task WaitForSettlementAsync(ValueTask settlement, long started, CancellationToken stopping)
    {
        if (settlement.IsCompleted)
        {
            await settlement.ConfigureAwait(false);
            return;
        }

        var pending = settlement.AsTask();
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(stopping, _hostStopping))
            await pending.WaitAsync(stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (pending.IsCompleted)
        {
            await pending.ConfigureAwait(false);
            return;
        }

        var left = SettlementStopBudget - _timeProvider.GetElapsedTime(started);
        await BoundedCall.RunAsync(
            _ => pending,
            left > TimeSpan.Zero ? left : TimeSpan.Zero,
            "The settlement by a stopping subscriber",
            CancellationToken.None,
            _timeProvider).ConfigureAwait(false);
    }

    // Releases a delivery this subscriber will not start because it is stopping (its own stop, the
    // dispatcher draining, or host stop at the worker intake gate). A NAK that fails is logged and
    // swallowed: the lease lapses to the same effect (and is not retried — see SettleAsync).
    private async Task NakWhileStoppingAsync(DbTransportDelivery delivery, TimeSpan delay)
    {
        try
        {
            await delivery.NakAsync(delay).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                s.Error,
                "Failed to NAK {Provider} message {MessageId} on queue {Queue} ({Role}) while stopping; the lease will lapse and the {Unit} will be redelivered.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Self._unitNoun));
        }
    }

    private async Task BackgroundWorkerLoopAsync(CancellationToken cancellationToken)
    {
        // Token-less ReadAllAsync: on shutdown the queue is completed and fully drained, so every
        // already-ACKed queue item is accounted for instead of being silently dropped; each
        // failure is dead-lettered and surfaced below.
        await foreach (var delivery in _backgroundQueue!.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            // Both are counted down on every path below: each arm contains its own failures.
            Interlocked.Increment(ref _inHand);
            Interlocked.Increment(ref _withoutRecord);

            // Once the drain budget has lapsed, STOP executing (Redis/Pub-Sub parity). The token
            // below cannot stop the real handler — it is `_ingress.HandleWorkerMessageAsync(payload)`,
            // whose target takes no CancellationToken — so past the budget the loop kept starting
            // fresh work beyond the HostShutdownTimeout the options size, and every entry still
            // queued at process exit vanished with no record (its queue row was deleted by the
            // early ACK, so nothing redelivers it). Route the rest through the same
            // dead-letter/OnBackgroundFailure path instead of losing them silently. DisposeAsync
            // routes too, for when no worker comes free in time; each entry is read exactly once.
            if (cancellationToken.IsCancellationRequested)
            {
                await RouteUnstartedAsync(delivery, DrainLapsed(), DrainLapsedReason).ConfigureAwait(false);
                Interlocked.Decrement(ref _inHand);
                continue;
            }

            // Every arm below settles FIRST — the dead-letter copy, then the OnBackgroundFailure
            // report — and logs through SafeLog: Microsoft.Extensions.Logging rethrows a provider's
            // failure, and a log line thrown ahead of the burial cost the already-ACKed job both
            // its dead-letter copy and its report, and ended this worker (the queue then filled
            // with ACKed rows no worker would ever run).
            try
            {
                await ExecuteHandlerAsync(delivery, cancellationToken).ConfigureAwait(false);
                Interlocked.Decrement(ref _withoutRecord);
            }
            catch (DurableFlowInterruptedException ex)
            {
                // The flow engine handed the job back because the host is stopping — not a handler
                // failure — but the early ACK already deleted its queue row and nothing redelivers
                // it. Dead-letter a copy under its own reason so the wake-up keeps a record
                // (replaying it is safe: the run resumes from its last checkpoint) and surface it
                // (Kafka/RabbitMQ/Redis/NATS parity). A Warning when the copy was written; an Error
                // when it was not — dead-lettering disabled (the store then reports success without
                // writing anything, so the flag decides) or the burial failed — since the wake-up
                // is then lost unless OnBackgroundFailure records it.
                var handedBack = new DurableFlowInterruptedException($"{HandedBackAfterCommitReason}: {ex.Message}", ex);
                var buried = await DeadLetterSwallowingFailureAsync(delivery, handedBack, deleteOriginal: false).ConfigureAwait(false);
                SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Buried: buried), static s =>
                {
                    if (s.Buried && s.Self._options.DeadLetterEnabled)
                    {
                        s.Self._logger.LogWarning(
                            s.Error,
                            "{Provider} background handler for already-ACKed message {MessageId} on queue {Queue} ({Role}) was handed back by the flow engine because the host is stopping; the early ACK already removed its row. Dead-lettered a copy ({Reason}) and surfacing via OnBackgroundFailure.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Delivery.Queue,
                            s.Self._role,
                            HandedBackAfterCommitReason);
                    }
                    else
                    {
                        s.Self._logger.LogError(
                            s.Error,
                            "{Provider} background handler for already-ACKed message {MessageId} on queue {Queue} ({Role}) was handed back by the flow engine because the host is stopping, and no dead-letter copy was written ({Cause}): the wake-up is lost unless OnBackgroundFailure records it — resume the flow explicitly.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Delivery.Queue,
                            s.Self._role,
                            s.Self._options.DeadLetterEnabled ? "the burial failed" : "DeadLetterEnabled is false");
                    }
                });

                Interlocked.Decrement(ref _withoutRecord);
                await InvokeBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                var buried = await DeadLetterSwallowingFailureAsync(delivery, ex, deleteOriginal: false).ConfigureAwait(false);
                SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Buried: buried), static s =>
                {
                    s.Self._logger.LogError(s.Error, "{Provider} background handler failed for {Role} on queue {Queue} after early ACK.", s.Self._providerName, s.Self._role, s.Delivery.Queue);
                    if (!s.Self._options.DeadLetterEnabled)
                    {
                        s.Self._logger.LogError(
                            "No dead-letter copy of already-ACKed {Provider} message {MessageId} on queue {Queue} ({Role}) is written (DeadLetterEnabled is false); the failure is only observable via logs and OnBackgroundFailure.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Delivery.Queue,
                            s.Self._role);
                    }
                    else if (!s.Buried)
                    {
                        s.Self._logger.LogError(
                            "Failed to dead-letter already-ACKed {Provider} message {MessageId} on queue {Queue} ({Role}); the failure is only observable via logs and OnBackgroundFailure.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Delivery.Queue,
                            s.Self._role);
                    }
                });

                Interlocked.Decrement(ref _withoutRecord);
                await InvokeBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }

            Interlocked.Decrement(ref _inHand);
        }
    }

    /// <summary>
    /// Accounts for an already-ACKed entry that will never be started — the drain budget lapsed, or
    /// no background worker is left to start it. Its row is gone (the early ACK deleted it), so the
    /// dead-letter copy is written FIRST, then the outcome logged (through SafeLog), then the entry
    /// surfaced through OnBackgroundFailure: a throwing logging provider must not cost the record.
    /// </summary>
    private async Task RouteUnstartedAsync(DbTransportDelivery delivery, OperationCanceledException notStarted, string why)
    {
        await BuryUnstartedAsync(delivery, notStarted, why, CancellationToken.None).ConfigureAwait(false);
        Interlocked.Decrement(ref _withoutRecord);
        await InvokeBackgroundFailureAsync(delivery, notStarted).ConfigureAwait(false);
    }

    /// <summary>The failure an entry the drain budget left unstarted is dead-lettered and reported with.</summary>
    private static OperationCanceledException DrainLapsed()
        => new("The ACK-after-enqueue drain budget lapsed before this already-ACKed message was handled.");

    private const string DrainLapsedReason = "the drain budget had lapsed";

    /// <summary>The failure an entry the faulted workers left queued is dead-lettered and reported with.</summary>
    private static OperationCanceledException NoWorkerLeft()
        => new("No background worker was left to handle this already-ACKed message before the dispatcher stopped.");

    private const string NoWorkerLeftReason = "no background worker was left to start it";

    /// <summary>
    /// The burial half of <see cref="RouteUnstartedAsync"/>: writes the dead-letter copy, bounded by
    /// <paramref name="cancellationToken"/>, and logs which record exists. Returns whether a copy was
    /// written — <c>false</c> with <c>DeadLetterEnabled = false</c>, where the store reports success
    /// without writing one. Never throws.
    /// </summary>
    private async Task<bool> BuryUnstartedAsync(DbTransportDelivery delivery, OperationCanceledException notStarted, string why, CancellationToken cancellationToken)
    {
        var buried = await DeadLetterSwallowingFailureAsync(delivery, notStarted, deleteOriginal: false, cancellationToken).ConfigureAwait(false);
        SafeLog.Try((Self: this, Delivery: delivery, Buried: buried, Why: why), static s =>
        {
            if (!s.Self._options.DeadLetterEnabled)
            {
                s.Self._logger.LogError(
                    "{Provider} background handler for already-ACKed message {MessageId} on queue {Queue} ({Role}) was not started: {Why}, and no dead-letter copy is written (DeadLetterEnabled is false). The job is lost unless OnBackgroundFailure records it.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Why);
            }
            else if (s.Buried)
            {
                s.Self._logger.LogWarning(
                    "{Provider} background handler for already-ACKed message {MessageId} on queue {Queue} ({Role}) was not started: {Why}. Dead-lettered a copy and surfacing via OnBackgroundFailure.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Why);
            }
            else
            {
                s.Self._logger.LogError(
                    "Failed to dead-letter undrained {Provider} message {MessageId} on queue {Queue} ({Role}), which was not started: {Why}; the loss is only observable via logs and OnBackgroundFailure.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Why);
            }
        });

        return buried && _options.DeadLetterEnabled;
    }

    private async Task HandleFailureAsync(DbTransportDelivery delivery, Exception exception, CancellationToken stopping)
    {
        var maxAttempts = _subscriberOptions.MaxDeliveryAttempts;
        if (maxAttempts > 0 && delivery.Attempt >= maxAttempts)
        {
            // With DeadLetterEnabled = false the store drops the row instead of burying it; the
            // line says so rather than claim a copy. Logged through SafeLog, like every line on a
            // settle path: a throwing provider must not skip the settlement that follows.
            SafeLog.Try((Self: this, Delivery: delivery, Error: exception), static s =>
            {
                if (s.Self._options.DeadLetterEnabled)
                {
                    s.Self._logger.LogError(
                        s.Error,
                        "{Provider} message on queue {Queue} ({Role}) failed after {Attempts} attempts; dead-lettering.",
                        s.Self._providerName,
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt);
                }
                else
                {
                    s.Self._logger.LogError(
                        s.Error,
                        "{Provider} message on queue {Queue} ({Role}) failed after {Attempts} attempts; dropping it (DeadLetterEnabled is false, so no dead-letter copy is written).",
                        s.Self._providerName,
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt);
                }
            });

            // CancellationToken.None like every other settlement in this file: burying a poison
            // row must not be abandoned half-done by a shutdown — with the stopping token, a
            // handler failing on its LAST attempt during a stop had the burial aborted (the
            // store's connection/transaction calls throw on the cancelled token) and the row was
            // NAKed back instead of dead-lettered.
            var deadLettered = await DeadLetterSwallowingFailureAsync(delivery, exception, deleteOriginal: true).ConfigureAwait(false);
            if (!deadLettered)
            {
                SafeLog.Try((Self: this, Delivery: delivery, Error: exception), static s => s.Self._logger.LogWarning(
                    s.Error,
                    "{Provider} dead-letter publish failed for queue {Queue} ({Role}); releasing for retry.",
                    s.Self._providerName,
                    s.Delivery.Queue,
                    s.Self._role));
                await NakSwallowingFailureAsync(delivery, stopping).ConfigureAwait(false);
            }
        }
        else
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: exception), static s => s.Self._logger.LogWarning(
                s.Error,
                "{Provider} message on queue {Queue} ({Role}) failed on attempt {Attempt}; releasing for redelivery.",
                s.Self._providerName,
                s.Delivery.Queue,
                s.Self._role,
                s.Delivery.Attempt));
            await NakSwallowingFailureAsync(delivery, stopping).ConfigureAwait(false);
        }
    }

    /// <summary>The dead-letter reason prefix of an early-ACK job the flow engine handed back at host stop.</summary>
    internal const string HandedBackAfterCommitReason = "handed_back_after_commit";

    // Burial with the same containment rule as NakSwallowingFailureAsync below: the delivery
    // contract says DeadLetterAsync returns false rather than throwing, but the stores'
    // DeadLetterEnabled = false branch runs its ack OUTSIDE their guarded region, so a transient
    // DB failure there escaped as a throw — out of HandleAsync, tearing the subscriber down (and,
    // from the drain loop, killing the background worker). A burial that throws is a burial that
    // failed: report false and let the caller's NAK / lease-lapse path apply. Only the stop-time
    // reserve passes a token (see DisposeAsync); every other burial runs to its end.
    private async Task<bool> DeadLetterSwallowingFailureAsync(
        DbTransportDelivery delivery,
        Exception exception,
        bool deleteOriginal,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await delivery.DeadLetterAsync(exception, deleteOriginal, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                s.Error,
                "Failed to dead-letter {Provider} message {MessageId} on queue {Queue} ({Role}); treating the burial as failed.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role));
            return false;
        }
    }

    // Same rule as the post-handler ACK above: the handler's outcome is already decided, so a
    // transient NAK failure must not escape HandleAsync and tear down the subscriber — that would
    // dispose the dispatcher mid-flight and dead-letter unrelated already-ACKed background work on
    // the way down. Swallow and log; the claim's lease lapses on its own and at-least-once
    // redelivery applies either way.
    private async Task NakSwallowingFailureAsync(DbTransportDelivery delivery, CancellationToken stopping)
    {
        try
        {
            await SettleAsync(delivery, _subscriberOptions.RedeliveryDelay, stopping).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                s.Error,
                "Failed to NAK {Provider} message {MessageId} on queue {Queue} ({Role}) after a failed handler; the lease will lapse and the {Unit} will be redelivered.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Self._unitNoun));
        }
    }

    /// <summary>
    /// Reports an already-ACKed job to <c>OnBackgroundFailure</c>. <c>true</c> when the callback ran
    /// to its end; <c>false</c> when none is configured or it threw (logged). Never throws.
    /// </summary>
    private async Task<bool> InvokeBackgroundFailureAsync(DbTransportDelivery delivery, Exception exception)
    {
        if (_subscriberOptions.OnBackgroundFailure is null)
            return false;

        try
        {
            delivery.Headers.TryGetValue(_options.CorrelationIdHeader, out var correlationId);
            var context = new DbBackgroundFailureContext(delivery.Queue, _role.ToString(), delivery.Attempt, correlationId, exception);
            await _subscriberOptions.OnBackgroundFailure(context).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Error: ex), static s => s.Self._logger.LogError(s.Error, "{Provider} OnBackgroundFailure callback threw for {Role}.", s.Self._providerName, s.Self._role));
            return false;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_backgroundQueue is null)
            return;

        _backgroundQueue.Writer.TryComplete();

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded: most of it lets queued and running
        // handlers finish, and the rest is RESERVED for routing (dead-letter + OnBackgroundFailure)
        // whatever is still queued once it lapses.
        var routingReserve = TimeSpan.FromTicks(_subscriberOptions.BackgroundDrainTimeout.Ticks / 4);
        var drainBudget = _subscriberOptions.BackgroundDrainTimeout - routingReserve;
        var workers = Task.WhenAll(_backgroundWorkers!);
        try
        {
            await workers.WaitAsync(drainBudget).ConfigureAwait(false);
            _backgroundCts!.Dispose();
            return;
        }
        catch (TimeoutException)
        {
            // Cancel FIRST, then log (through SafeLog, like every line in this drain): a throwing
            // logging provider must not keep the workers from switching to post-lapse routing, nor
            // throw out of the dispose.
            await _backgroundCts!.CancelAsync().ConfigureAwait(false);
            // Each line of this drain claims a dead-letter copy only when one is written: with
            // DeadLetterEnabled = false the entries are only reported (RouteUnstartedAsync parity).
            SafeLog.Try((Self: this, Budget: drainBudget, Pending: _backgroundQueue.Reader.Count, Running: Volatile.Read(ref _inHand)), static s =>
            {
                if (s.Self._options.DeadLetterEnabled)
                {
                    s.Self._logger.LogWarning(
                        "{Provider} background handlers for {Role} did not drain within {Timeout}. Pending={PendingCount}, Running={RunningCount}. Dead-lettering the entries still queued; already-ACKed work that is still running may be interrupted by host shutdown.",
                        s.Self._providerName,
                        s.Self._role,
                        s.Budget,
                        s.Pending,
                        s.Running);
                }
                else
                {
                    s.Self._logger.LogWarning(
                        "{Provider} background handlers for {Role} did not drain within {Timeout}. Pending={PendingCount}, Running={RunningCount}. Reporting the entries still queued to OnBackgroundFailure without a dead-letter copy (DeadLetterEnabled is false); already-ACKed work that is still running may be interrupted by host shutdown.",
                        s.Self._providerName,
                        s.Self._role,
                        s.Budget,
                        s.Pending,
                        s.Running);
                }
            });
        }
        catch (Exception ex)
        {
            // WhenAll only completes once every worker has finished, so the source is safe to dispose
            // here — but at least one of them FAULTED, and a worker that ended early left whatever was
            // still queued with no reader: already-ACKed jobs whose rows the early ACK deleted. Route
            // them here, inside the reserve, instead of losing them without a record.
            SafeLog.Try((Self: this, Error: ex), static s => s.Self._logger.LogDebug(s.Error, "{Provider} background worker drain for {Role} ended with an error.", s.Self._providerName, s.Self._role));
            _backgroundCts!.Dispose();
            await RouteStrandedAsync(routingReserve).ConfigureAwait(false);
            return;
        }

        // What is still queued is routed HERE, not left to the worker loop. An entry still queued
        // when the drain lapses means every worker is inside a handler (an idle one would have taken
        // it), and the handler takes no token: the loop's own routing runs only once some handler
        // happens to return, by then usually after this method has returned and the process is gone.
        // The early ACK deleted those rows, so nothing redelivers them. A worker that does come free
        // routes entries too; each one is read exactly once.
        //
        // EVERY copy is written before ANY report is made: the report awaits the user's
        // OnBackgroundFailure, and between two burials one slow callback (an alert stuck on HTTP)
        // would spend the reserve the remaining copies need.
        using var reserve = new CancellationTokenSource(routingReserve);
        var unrecorded = await RouteQueuedAsync(reserve.Token).ConfigureAwait(false);
        try
        {
            // What remains of the reserve lets a handler that honors the cancellation account for its
            // own job, and a freed worker for the entry it took.
            await workers.WaitAsync(reserve.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (reserve.IsCancellationRequested)
        {
            // Some worker is still inside its handler.
        }
        catch (Exception ex)
        {
            SafeLog.Try((Self: this, Error: ex), static s => s.Self._logger.LogDebug(s.Error, "{Provider} background worker drain for {Role} ended with an error.", s.Self._providerName, s.Self._role));
        }

        LogUnrecorded(unrecorded + _backgroundQueue.Reader.Count, routingReserve);
        LogStillRunning(Volatile.Read(ref _withoutRecord));

        // Workers still running hold the source's token, so it is disposed only once they have all
        // finished: at once when they have, otherwise off the shutdown path.
        _ = workers.ContinueWith(
            _ => _backgroundCts.Dispose(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Routes the entries still queued once the drain budget has lapsed, within
    /// <paramref name="reserve"/>: every dead-letter copy first, then every OnBackgroundFailure
    /// report. Returns how many of them end with no record at all — no copy, and no report that
    /// completed. An entry the reserve left unread stays queued, for a worker that still comes free.
    /// </summary>
    private async Task<int> RouteQueuedAsync(CancellationToken reserve)
    {
        // With every worker finished by now (one of them by faulting, or the queue would be empty)
        // the entries were stranded rather than outrun by the budget, and their record says so.
        var (notStarted, why) = Array.TrueForAll(_backgroundWorkers!, static worker => worker.IsCompleted)
            ? (NoWorkerLeft(), NoWorkerLeftReason)
            : (DrainLapsed(), DrainLapsedReason);

        var routed = new List<(DbTransportDelivery Delivery, bool HasCopy)>();
        while (!reserve.IsCancellationRequested && _backgroundQueue!.Reader.TryRead(out var delivery))
        {
            var hasCopy = await WithinReserveAsync(BuryUnstartedAsync(delivery, notStarted, why, reserve), reserve).ConfigureAwait(false);
            routed.Add((delivery, hasCopy));
        }

        return await ReportInTurnAsync(routed, notStarted, reserve).ConfigureAwait(false);
    }

    /// <summary>
    /// Reports <paramref name="entries"/> to OnBackgroundFailure, in order, and off the stop path (see
    /// <see cref="StopTimeReports"/>): the callback is user code, and one that holds its thread would
    /// hold the stop with it. Each report is awaited before the next one is made for as long as
    /// <paramref name="reserve"/> lasts; the rest are still made in turn after that, only no longer
    /// awaited, since a report may be a job's only record. Returns how many entries have no record when
    /// the stop goes on: no dead-letter copy, and no report that completed.
    /// </summary>
    private async Task<int> ReportInTurnAsync(
        List<(DbTransportDelivery Delivery, bool HasCopy)> entries,
        OperationCanceledException notStarted,
        CancellationToken reserve)
    {
        var unrecorded = entries.Count(static entry => !entry.HasCopy);
        if (entries.Count == 0 || _subscriberOptions.OnBackgroundFailure is null)
            return unrecorded;

        await StopTimeReports.RunAsync(
            async () =>
            {
                foreach (var (delivery, hasCopy) in entries)
                {
                    var reported = await WithinReserveAsync(InvokeBackgroundFailureAsync(delivery, notStarted), reserve).ConfigureAwait(false);
                    if (reported && !hasCopy)
                        Interlocked.Decrement(ref unrecorded);
                }
            },
            reserve).ConfigureAwait(false);

        // A callback that still holds the loop's thread leaves it running.
        return Volatile.Read(ref unrecorded);
    }

    /// <summary>
    /// Waits for <paramref name="work"/> — a burial or a report, neither of which ever faults — only
    /// until <paramref name="reserve"/> runs out, then answers <c>false</c> and lets it run on. The
    /// token alone is not a bound: a callback takes none, and a driver may hold a cancelled command
    /// until the server answers the cancel. It bounds the task only, not what runs before there is
    /// one: user code that may block belongs in <see cref="ReportInTurnAsync"/>.
    /// </summary>
    private static async Task<bool> WithinReserveAsync(Task<bool> work, CancellationToken reserve)
    {
        try
        {
            return await work.WaitAsync(reserve).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (reserve.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>
    /// The one Error for the already-ACKed entries a stop leaves with no record: still queued when
    /// the reserve ran out, or read with neither a dead-letter copy nor a completed report.
    /// </summary>
    private void LogUnrecorded(int count, TimeSpan routingReserve)
    {
        if (count == 0)
            return;

        SafeLog.Try((Self: this, Count: count, Reserve: routingReserve), static s =>
        {
            if (s.Self._options.DeadLetterEnabled)
            {
                s.Self._logger.LogError(
                    "{Provider} dispatcher for {Role} did not finish dead-lettering the undrained entries within the reserved {Reserve}: {Count} already-ACKed message(s) have neither a dead-letter copy nor a completed OnBackgroundFailure report and are lost at process exit (their rows were deleted by the early ACK).",
                    s.Self._providerName,
                    s.Self._role,
                    s.Reserve,
                    s.Count);
            }
            else
            {
                s.Self._logger.LogError(
                    "{Provider} dispatcher for {Role} did not finish reporting the undrained entries within the reserved {Reserve}: {Count} already-ACKed message(s) have no completed OnBackgroundFailure report and are lost at process exit (their rows were deleted by the early ACK, and DeadLetterEnabled is false).",
                    s.Self._providerName,
                    s.Self._role,
                    s.Reserve,
                    s.Count);
            }
        });
    }

    /// <summary>
    /// The one Error for the already-ACKed jobs that outlive the stop. They run on for as long as the
    /// process does, and what has not finished by then is gone: the row was deleted at enqueue, and no copy
    /// is written beside a handler that may yet succeed. A job whose handler has failed is not among them:
    /// its copy exists, or a line of its own says that there is none.
    /// </summary>
    private void LogStillRunning(int count)
    {
        if (count == 0)
            return;

        SafeLog.Try((Self: this, Count: count), static s => s.Self._logger.LogError(
            "{Provider} dispatcher for {Role} stops with {Count} already-ACKed message(s) still being handled. Each is lost if the process exits before it is done: the early ACK deleted its {Unit}, and no dead-letter copy is written while the handler runs.",
            s.Self._providerName,
            s.Self._role,
            s.Count,
            s.Self._unitNoun));
    }

    /// <summary>
    /// Routes (dead-letter, then OnBackgroundFailure) every entry still queued when all background
    /// workers had finished before the drain budget lapsed, at least one of them by faulting;
    /// bounded by <paramref name="budget"/> like the rest of the drain. What the budget does not cover
    /// runs on while the host goes on stopping.
    /// </summary>
    private async Task RouteStrandedAsync(TimeSpan budget)
    {
        var notStarted = NoWorkerLeft();
        using var reserve = new CancellationTokenSource(budget);
        var burials = BuryStrandedAsync(notStarted);
        var reports = ReportStrandedAsync(burials, notStarted, reserve.Token);
        try
        {
            await burials.WaitAsync(budget).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Its own timer may not have fired yet, and nobody waits for the reports made from here on.
            await reserve.CancelAsync().ConfigureAwait(false);
            SafeLog.Try((Self: this, Error: ex, Budget: budget), static s =>
            {
                if (s.Self._options.DeadLetterEnabled)
                {
                    s.Self._logger.LogError(
                        s.Error,
                        "{Provider} background workers for {Role} faulted, and the entries they left queued were not all dead-lettered within {Reserve}; entries still queued at process exit are lost (their rows were deleted by the early ACK).",
                        s.Self._providerName,
                        s.Self._role,
                        s.Budget);
                }
                else
                {
                    s.Self._logger.LogError(
                        s.Error,
                        "{Provider} background workers for {Role} faulted, and the entries they left queued were not all reported within {Reserve}; entries still queued at process exit are lost (their rows were deleted by the early ACK, and DeadLetterEnabled is false).",
                        s.Self._providerName,
                        s.Self._role,
                        s.Budget);
                }
            });
            return;
        }

        LogUnrecorded(await reports.ConfigureAwait(false), budget);
    }

    private async Task<List<(DbTransportDelivery Delivery, bool HasCopy)>> BuryStrandedAsync(OperationCanceledException notStarted)
    {
        var stranded = new List<(DbTransportDelivery Delivery, bool HasCopy)>();
        while (_backgroundQueue!.Reader.TryRead(out var delivery))
        {
            var hasCopy = await BuryUnstartedAsync(delivery, notStarted, NoWorkerLeftReason, CancellationToken.None).ConfigureAwait(false);
            stranded.Add((delivery, hasCopy));
        }

        return stranded;
    }

    // Every copy before any report, for the same reason as in DisposeAsync.
    private async Task<int> ReportStrandedAsync(
        Task<List<(DbTransportDelivery Delivery, bool HasCopy)>> burials,
        OperationCanceledException notStarted,
        CancellationToken reserve)
        => await ReportInTurnAsync(await burials.ConfigureAwait(false), notStarted, reserve).ConfigureAwait(false);
}

/// <summary>
/// Extracts the AsyncResponse correlation id from the queue item's metadata first, then from the
/// JSON response body via configured paths (walked by the shared <see cref="CorrelationIdJsonPaths"/>,
/// same as the broker transports). Shared verbatim by the three database transports — the header
/// name and JSON paths both come from the aliased options type.
/// </summary>
internal static class DbCorrelationIdExtractor
{
    public static string? Extract(
        IReadOnlyDictionary<string, string>? headers,
        string messageJson,
        DbTransportOptions options)
    {
        var headerName = DbTransportOptionsValidator.Required(options.CorrelationIdHeader, nameof(options.CorrelationIdHeader));
        if (headers is not null && headers.TryGetValue(headerName, out var headerValue) && !string.IsNullOrWhiteSpace(headerValue))
            return headerValue;

        return CorrelationIdJsonPaths.Extract(messageJson, options.CorrelationIdJsonPaths);
    }
}

/// <summary>
/// The time limits of the calls that settle one claim: its ACK, its release. The first gets a quarter of
/// the lease, so that a connection which has died without a word costs only a part of it; those after it
/// half, for a server that answers, but slowly. At least 5 s, since a short lease says nothing about how
/// long a busy server needs, and at most the 30 s of the SQL drivers' command timeout. The dispatcher
/// repeats a call that is given up (see <c>DbMessageDispatcherBase.SettleAsync</c>), and <c>lock_id</c>
/// makes the repetition harmless.
/// </summary>
internal sealed class DbSettlementLimits(TimeSpan lockTimeout)
{
    private int _calls;

    /// <summary>The limit of the next call.</summary>
    public TimeSpan Next()
        => TimeSpan.FromTicks(Math.Clamp(
            lockTimeout.Ticks / (Interlocked.Increment(ref _calls) == 1 ? 4 : 2),
            5 * TimeSpan.TicksPerSecond,
            30 * TimeSpan.TicksPerSecond));
}

/// <summary>
/// The dead-letter retention prune every database transport runs after a publish: throttled to
/// once per <see cref="Throttle"/> per store on the monotonic clock, drained in bounded batches
/// under a budget, and guarded so it can never fail the publish it follows. The three stores had
/// each carried their own copy, and the copies drifted twice: only SQL Server was bounded (one
/// batch per window, a hard ceiling a poison storm outgrew), only PostgreSQL was guarded (the other
/// two reported a COMMITTED publish as failed when the prune threw, and the caller's retry ran the
/// job twice). Each store now supplies only its one-batch delete.
/// <para>
/// A publish inside the caller's transaction neither runs the prune nor waits for it: the prune starts
/// once that transaction has ended. As a part of the transaction, a failed delete would do harm that
/// swallowing it does not undo (see <see cref="DbAmbientTransaction"/>). And on a session of its own
/// it could wait for the locks the transaction holds until the caller ends it, while the caller waits
/// for the publish: a dead letter the caller has touched, or on SQL Server an index key that its
/// SERIALIZABLE reads have locked.
/// </para>
/// </summary>
internal static class DbDeadLetterPrune
{
    /// <summary>Minimum spacing between two prunes of one store, whatever the publish rate.</summary>
    public static readonly TimeSpan Throttle = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Runs the prune when <paramref name="retention"/> is set and the throttle window has elapsed, or
    /// leaves it to the end of <paramref name="ambient"/> and returns at once; never throws (see
    /// <see cref="AsyncResponse.Internal.OpportunisticPrune.DrainQuietlyAsync"/>).
    /// </summary>
    /// <param name="lastStamp">The store's throttle stamp (monotonic; 0 = never pruned).</param>
    /// <param name="retention">The configured <c>DeadLetterRetention</c>; <c>null</c> keeps dead letters forever.</param>
    /// <param name="pruneBatch">Deletes one bounded batch of over-retention dead letters and returns the count.</param>
    /// <param name="logger">The store's logger, when DI supplied one.</param>
    /// <param name="providerName">Provider display name for the log subject.</param>
    /// <param name="ambient">The publisher's transaction, read before the publish's first <c>await</c>.</param>
    /// <param name="storeLifetime">The store's token, for a prune that outlives the publish.</param>
    /// <param name="cancellationToken">The publisher's token, for a prune the publish waits for.</param>
    public static Task RunIfDueAsync(
        ref long lastStamp,
        TimeSpan? retention,
        Func<TimeSpan, CancellationToken, Task<int>> pruneBatch,
        ILogger? logger,
        string providerName,
        DbAmbientTransaction ambient,
        CancellationToken storeLifetime,
        CancellationToken cancellationToken)
    {
        if (retention is not { } keep || !AsyncResponse.Internal.OpportunisticPrune.ShouldRun(ref lastStamp, Throttle))
            return Task.CompletedTask;

        return RunAsync(keep, pruneBatch, logger, providerName, ambient, storeLifetime, cancellationToken);
    }

    // Apart from the throttle check above, so that a publish that does not prune allocates no closure.
    private static Task RunAsync(
        TimeSpan retention,
        Func<TimeSpan, CancellationToken, Task<int>> pruneBatch,
        ILogger? logger,
        string providerName,
        DbAmbientTransaction ambient,
        CancellationToken storeLifetime,
        CancellationToken cancellationToken)
    {
        if (!ambient.Exists)
            return DrainAsync(cancellationToken);

        ambient.RunOnceEnded(DrainAsync, storeLifetime);
        return Task.CompletedTask;

        Task DrainAsync(CancellationToken drainToken) => AsyncResponse.Internal.OpportunisticPrune.DrainQuietlyAsync(
            token => pruneBatch(retention, token),
            logger,
            $"{providerName} transport dead-letter prune",
            drainToken);
    }
}

/// <summary>
/// The caller's ambient <see cref="System.Transactions.Transaction"/>, and how store work stays out of
/// it.
/// <para>
/// Npgsql and SqlClient enlist a connection in the ambient transaction when it OPENS. A publish wants
/// exactly that — the job then commits with the caller's own writes (docs/postgresql.md,
/// docs/sqlserver.md) — but two pieces of work ride on a publish without being part of it. The
/// dead-letter prune swallows its failures, and inside the caller's transaction a swallowed failure
/// is not harmless: PostgreSQL has aborted the transaction by then, answers the later COMMIT with a
/// rollback, and Npgsql reports neither, so the job and the caller's writes vanish without an
/// exception. The startup DDL belongs to the store, not to whichever caller needed it first: rolled
/// back with that caller, it takes the table away from a store that already latched it as created
/// (and Npgsql refuses to begin the DDL's own transaction on an enlisted connection at all).
/// </para>
/// </summary>
internal readonly struct DbAmbientTransaction
{
    // Null with Exists set: there is one, but it cannot be reached (see Current).
    private readonly System.Transactions.Transaction? _transaction;

    private DbAmbientTransaction(bool exists, System.Transactions.Transaction? transaction)
    {
        Exists = exists;
        _transaction = transaction;
    }

    /// <summary>Whether the caller has one.</summary>
    public bool Exists { get; }

    /// <summary>
    /// The transaction ambient right now. Read it before the first <c>await</c>: a
    /// <see cref="System.Transactions.TransactionScope"/> without async flow is current on the thread
    /// that created it only, and a connection whose opening starts there does join it.
    /// </summary>
    public static DbAmbientTransaction Current
    {
        get
        {
            try
            {
                var transaction = System.Transactions.Transaction.Current;
                return new DbAmbientTransaction(transaction is not null, transaction);
            }
            catch (InvalidOperationException)
            {
                // The caller's scope is complete but not disposed yet, a state in which reading Current
                // throws. It is still the caller's scope.
                return new DbAmbientTransaction(exists: true, transaction: null);
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="open"/>, which opens a connection, so that the connection joins this
    /// transaction even when the code has left the caller's thread since; just runs it when there is none.
    /// <para>
    /// Both drivers enlist a connection in the transaction that is ambient when its open begins. In a
    /// scope without async flow that is the caller's only up to the first <c>await</c>: a publish that
    /// had to wait for the startup DDL goes on where nothing is ambient, and its row would be committed
    /// whatever becomes of the caller's transaction.
    /// </para>
    /// </summary>
    public Task<TConnection> OpenJoinedAsync<TSource, TConnection>(
        TSource source,
        Func<TSource, CancellationToken, Task<TConnection>> open,
        CancellationToken cancellationToken)
    {
        if (!Exists)
            return open(source, cancellationToken);

        // Still where the caller's scope is ambient. One that is complete already the driver refuses itself.
        var here = Current;
        if (here.Exists && (here._transaction is null || here._transaction.Equals(_transaction)))
            return open(source, cancellationToken);

        return _transaction is { } transaction
            ? OpenInScopeOfAsync(transaction, source, open, cancellationToken)
            : Task.FromException<TConnection>(new InvalidOperationException(
                "The caller's TransactionScope was complete before this publish began, so the publish can no longer be part of it."));
    }

    private static async Task<TConnection> OpenInScopeOfAsync<TSource, TConnection>(
        System.Transactions.Transaction transaction,
        TSource source,
        Func<TSource, CancellationToken, Task<TConnection>> open,
        CancellationToken cancellationToken)
    {
        using var scope = new System.Transactions.TransactionScope(
            transaction,
            System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
        try
        {
            return await open(source, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            // After a failed open too: a scope that is left incomplete rolls the whole transaction back,
            // and that is for the caller to decide.
            scope.Complete();
        }
    }

    /// <summary>
    /// Runs <paramref name="work"/> with no ambient transaction, for all of its asynchronous flow;
    /// calls it directly when there is none to hide.
    /// </summary>
    public static Task RunSuppressedAsync(Func<Task> work)
        => Current.Exists ? RunInSuppressedScopeAsync(work) : work();

    private static async Task RunInSuppressedScopeAsync(Func<Task> work)
    {
        using var scope = new System.Transactions.TransactionScope(
            System.Transactions.TransactionScopeOption.Suppress,
            System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
        await work().ConfigureAwait(false);
        scope.Complete();
    }

    /// <summary>
    /// Has <paramref name="work"/> start once this transaction has ended, whatever its outcome; at
    /// once when that has happened already, or when it cannot be told. Returns without waiting, and
    /// never throws.
    /// <para>
    /// The work runs on a pool thread, never on the one that ends the transaction: that one is still
    /// inside the caller's commit when the event is raised. It gets none of the caller's execution
    /// context either, and so no ambient transaction.
    /// </para>
    /// </summary>
    /// <param name="work">Must not throw, and its task must not fault: nobody awaits it.</param>
    /// <param name="lifetime">Handed to the work, which is not started any more once this has fired.</param>
    public void RunOnceEnded(Func<CancellationToken, Task> work, CancellationToken lifetime)
    {
        if (_transaction is { } transaction)
        {
            try
            {
                // For a transaction that has ended already, this calls the handler before it returns.
                transaction.TransactionCompleted += (_, _) => Start(work, lifetime);
                return;
            }
            catch (Exception)
            {
                // The caller has disposed it, or it is in no state to take a handler.
            }
        }

        Start(work, lifetime);

        static void Start(Func<CancellationToken, Task> work, CancellationToken lifetime)
        {
            if (!lifetime.IsCancellationRequested)
                ThreadPool.UnsafeQueueUserWorkItem(static start => _ = start.Work(start.Lifetime), (Work: work, Lifetime: lifetime), preferLocal: false);
        }
    }
}

/// <summary>
/// The failure text of a dead-letter copy (its <c>AR-DeadLetter-Reason</c> header and its reason
/// column), made safe to store whatever the handler threw. The copy can be the job's only record —
/// after an early ACK its row is already gone — and an exception's <c>Message</c> is user code and
/// user data. Taken as it is, an override that throws or answers <c>null</c>, half a surrogate pair
/// where a string was cut through an emoji (the PostgreSQL and MongoDB clients encode strictly and
/// refuse it), or a quoted payload that takes the copy past the server's document limit would each
/// make the burial fail.
/// </summary>
internal static class DbDeadLetterReason
{
    /// <summary>Longest reason kept, in UTF-16 code units (Kafka and Redis dispatcher parity).</summary>
    internal const int MaxLength = 4096;

    /// <summary>The text for <paramref name="exception"/>: its message, or its type name when that cannot be read.</summary>
    public static string For(Exception exception)
    {
        var text = PortableText.TruncateWellFormed(
            AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name),
            MaxLength);

        // The replacing encoder writes U+FFFD for each unpaired surrogate and keeps everything else.
        return PortableText.IndexOfIllFormedUtf16(text) < 0
            ? text
            : System.Text.Encoding.UTF8.GetString(System.Text.Encoding.UTF8.GetBytes(text));
    }
}

/// <summary>
/// Materializes a claimed queue item's <c>headers_json</c> without rejecting ANY content the
/// column can legally hold. This runs after the claim already committed <c>attempts+1</c>/<c>lock_id</c>
/// and before any delivery object exists, so a throw here (a wrong-typed value, a non-object root,
/// malformed text in an unchecked column) could never reach the failure handler or dead-letter:
/// an unkillable poison row that tears down the subscriber on every re-claim. Instead, string
/// values are taken as-is, scalars keep their raw JSON text (culture-free by construction),
/// object/array values keep their raw JSON so correlation extraction still sees a usable string,
/// nulls are skipped — as is a header whose name or string value cannot be transcoded (an escaped
/// lone surrogate) — and anything unusable degrades to no headers — a genuinely poison message
/// then fails in the handler and flows through the NORMAL dead-letter path. Keys differing only
/// in case (legal JSON from foreign producers) are last-wins, matching the ASB/SQS receive
/// adapters.
/// </summary>
internal static class DbTransportHeaders
{
    public static IReadOnlyDictionary<string, string> Materialize(string json)
    {
        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(json);
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException)
        {
            // ArgumentException: a RAW lone surrogate (legal in SQL Server's nvarchar(max), which
            // stores UTF-16 code units unvalidated) cannot even be transcoded to the UTF-8 that
            // Parse(string) reads, and that throws before any JSON is seen.
            return Empty;
        }

        using (document)
        {
            if (document.RootElement.ValueKind is not JsonValueKind.Object)
                return Empty;

            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var property in document.RootElement.EnumerateObject())
            {
                try
                {
                    var value = property.Value.ValueKind switch
                    {
                        JsonValueKind.String => property.Value.GetString(),
                        JsonValueKind.Null or JsonValueKind.Undefined => null,
                        _ => property.Value.GetRawText()
                    };
                    if (value is not null)
                        headers[property.Name] = value;
                }
                catch (InvalidOperationException)
                {
                    // An ESCAPED lone surrogate ("\ud800") parses — it is well-formed JSON — but has
                    // no UTF-16 string form, so GetString/Name throw InvalidOperationException, not
                    // the JsonException guarded above: the same after-the-claim, before-any-delivery
                    // throw this type exists to prevent. The header is unusable; skip it and keep
                    // the rest.
                }
            }

            return headers;
        }
    }

    private static readonly IReadOnlyDictionary<string, string> Empty =
        new Dictionary<string, string>(0, StringComparer.OrdinalIgnoreCase);
}
