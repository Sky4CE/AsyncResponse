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
// the queue-item noun ("row"/"document"), and the lowercase telemetry tag — how long the last
// settlement may take at a stop, and the driver's transient-fault classifier, which decides whether a
// failed settlement is retried (IsTransientSettlementFault).

/// <summary>
/// Applies acknowledgement, redelivery, and dead-letter policy to database transport deliveries:
/// ack-after-handler with fenced lease renewal and as many deliveries at once as the subscriber has
/// places, opt-in early ACK behind a bounded in-process queue with drain-on-dispose, attempt-capped
/// dead-lettering, and the consumer receive span. Derived dispatchers supply the provider display name,
/// queue-item noun, telemetry tag, the stop's limit for a settlement, and the driver's transient-fault
/// classifier.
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
    private readonly DeliverySlots _slots;

    /// <summary>
    /// Under early ACK, for the messages that are too large to be taken in. To refuse one takes as long as its waiter's
    /// callback, so there is one place more than background workers: the claim loop goes on beside the first ones.
    /// </summary>
    private readonly DeliverySlots? _refusals;

    // What a settlement gets in all, counted from its first try, once the subscriber or the host is stopping.
    private readonly TimeSpan _settlementStopBudget;

    // Each delivery in hand has a heartbeat of its own, and in an outage they all fail together.
    private readonly Throttle _renewalWarnings = new(TimeSpan.FromSeconds(10));
    private readonly RenewalTurns _renewalTurns;

    // What this subscriber has in hand, each from its claim to the end of its settlement. Also the lock of their
    // state, and of the two below.
    private readonly HashSet<Hold> _holds = [];

    // Those whose run has begun to wait and whose row does not say so yet.
    private readonly HashSet<Hold> _toTakeOut = [];

    // Whether the last claim had to leave rows out (see RowsInDoubt).
    private bool _someInDoubt;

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
        TimeSpan settlementStopTimeout,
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
        _settlementStopBudget = DbSettlementLimits.AtStop(options.LockTimeout, settlementStopTimeout);

        // Clocks the lease-renewal beat, the age of a waiting claim's lease and the settlements (a test
        // seam; the system clock when omitted).
        _timeProvider = timeProvider ?? TimeProvider.System;
        _renewalTurns = new RenewalTurns(options.LockTimeout, _timeProvider);

        // A worker subscriber's WorkerIntakeGate.HostStopping: once it fires, a delivery is handed
        // back instead of started or early-ACKed. It never fires for a response subscriber (host
        // stop does not interrupt waiters) or without a registered host lifetime.
        _hostStopping = hostStopping;

        // Under early ACK the background workers run the handlers, and the claim loop hands them one delivery at a
        // time. Nobody is told of a limit of zero, which would be reached with every wait.
        _slots = subscriberOptions.AckMode is DbAckMode.AckAfterEnqueue
            ? new DeliverySlots(places: 1, waitingLimit: 0)
            : new DeliverySlots(subscriberOptions.MaxConcurrency, subscriberOptions.MaxWaitingJobs, subscriberOptions.MaxWaitingJobs > 0 ? WarnThatManyWait : null);

        if (subscriberOptions.AckMode is DbAckMode.AckAfterEnqueue)
        {
            _refusals = new DeliverySlots(subscriberOptions.BackgroundWorkerCount + 1, waitingLimit: 0);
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

    /// <summary>
    /// Completes when the next queue item may be claimed, or when <paramref name="stopping"/> trips. Throws what a
    /// delivery that nobody waited for has ended with (see <see cref="DeliverySlots.WaitForRoomAsync"/>).
    /// </summary>
    public Task WaitForRoomAsync(CancellationToken stopping) => _slots.WaitForRoomAsync(stopping);

    /// <summary>
    /// Works on one claimed queue item, beside the others this subscriber has in hand, and completes when the next
    /// one may be claimed.
    /// </summary>
    /// <param name="delivery">The claimed queue item.</param>
    /// <param name="keyOf">
    /// Gives the correlation id of a response, and <c>null</c> for a job. Items with the same one are worked on in
    /// the order in which they were claimed.
    /// </param>
    /// <param name="stopping">The subscriber's stop.</param>
    public Task DispatchAsync(DbTransportDelivery delivery, Func<DbTransportDelivery, string?> keyOf, CancellationToken stopping)
    {
        DatabaseAnswers();
        var hold = Take(delivery);
        var slots = delivery.TooLarge is null ? _slots : _refusals ?? _slots;
        return slots.RunAsync(() => HandleAsync(hold, stopping), KeyOf(delivery, keyOf), stopping);
    }

    /// <summary>
    /// The rows in hand that the next claim has to leave alone, or <c>null</c>, as usual, for none. Their leases may be
    /// over, because no renewal has got through for half of one, as after an outage. They are still this subscriber's:
    /// their jobs run or wait here, or have ended and are about to be settled. A row whose renewal has found that a peer
    /// has had it in between is not among them. It may be claimed like any other.
    /// </summary>
    public IReadOnlyCollection<Guid>? RowsInDoubt()
    {
        var now = _timeProvider.GetTimestamp();
        List<Guid>? rows = null;
        lock (_holds)
        {
            foreach (var hold in _holds)
            {
                if (!hold.IsLost && _timeProvider.GetElapsedTime(hold.LeaseStart, now) >= _options.LockTimeout / 2)
                    (rows ??= []).Add(hold.Delivery.Id);
            }

            _someInDoubt = rows is not null;
        }

        return rows;
    }

    /// <summary>
    /// To be told when a claim has got through. After an outage it is often the first statement that does, while the
    /// renewals still wait out the pauses between their tries.
    /// </summary>
    public void DatabaseAnswers()
    {
        lock (_holds)
        {
            if (_someInDoubt)
                RenewWhatFails();
            _someInDoubt = false;
        }
    }

    /// <summary>
    /// Sends the renewals that wait for their next try, before a peer claims their rows. Once for each: one that fails
    /// again keeps to its pauses.
    /// </summary>
    private void RenewWhatFails()
    {
        foreach (var hold in _holds)
            hold.RenewIfFailing();
    }

    private string? KeyOf(DbTransportDelivery delivery, Func<DbTransportDelivery, string?> keyOf)
    {
        // Under early ACK the background workers run side by side anyway, and read the id when they need it.
        if (_backgroundQueue is not null)
            return null;

        try
        {
            return keyOf(delivery);
        }
        catch (Exception)
        {
            // The handler asks again, and the failure is this delivery's. Thrown here it would end the claim loop
            // and leave the item claimed.
            return null;
        }
    }

    /// <summary>How many deliveries only wait right now.</summary>
    public int Waiting => _slots.Waiting;

    private void WarnThatManyWait(int waiting)
        => DeliverySlots.WarnThatManyWait(
            _logger,
            $"the {_providerName} {(_role is DbSubscriberRole.Worker ? "worker" : "response")} queue",
            $"{(_role is DbSubscriberRole.Worker ? "WorkerSubscriber" : "ResponseSubscriber")}.{nameof(DbSubscriberOptions.MaxWaitingJobs)}",
            _subscriberOptions.MaxWaitingJobs,
            waiting);

    /// <summary>Handles one claimed queue item.</summary>
    public Task HandleAsync(DbTransportDelivery delivery, CancellationToken cancellationToken) => HandleAsync(Take(delivery), cancellationToken);

    /// <summary>
    /// The correlation id for a log line, or <c>null</c> without one. Anybody who may write to the queue can have
    /// chosen it, so it is cut and escaped: it can neither end the line nor flood the log.
    /// </summary>
    private string? CorrelationIdOf(DbTransportDelivery delivery)
    {
        var correlationId = delivery.CorrelationId?.Value;
        return correlationId is null && !delivery.Headers.TryGetValue(_options.CorrelationIdHeader, out correlationId)
            ? null
            : DiagnosticText.EscapedExcerpt(correlationId, AsyncResponseChannelOptions.MaxCorrelationIdLength);
    }

    private Hold Take(DbTransportDelivery delivery)
    {
        var hold = new Hold(this, delivery);
        lock (_holds)
            _holds.Add(hold);
        return hold;
    }

    private async Task HandleAsync(Hold hold, CancellationToken cancellationToken)
    {
        try
        {
            await HandleHeldAsync(hold, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lock (_holds)
                _holds.Remove(hold);
        }
    }

    private async Task HandleHeldAsync(Hold hold, CancellationToken cancellationToken)
    {
        var delivery = hold.Delivery;

        // Worker intake stops at host stop (WorkerIntakeGate). The subscriber loop claims nothing
        // once ApplicationStopping has fired, but a claim already in flight at that moment still
        // lands here: hand it straight back — released for immediate redelivery, neither started
        // nor early-ACKed — so a live replica runs it, instead of this host running it up to its
        // first flow wait and handing it back there (a lock held until the lease lapses, or under
        // early ACK a wake-up already settled and turned into a dead-letter copy).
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
        // dead-lettered — the opposite of what MaxDeliveryAttempts documents. Mirrors the Redis
        // dispatcher's AlreadyExceededDeliveryAttempts.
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
                        "{Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) arrived on attempt {Attempt} with a cap of {MaxDeliveryAttempts}; dead-lettering without executing it.",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Self.CorrelationIdOf(s.Delivery),
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt,
                        s.Cap);
                }
                else
                {
                    s.Self._logger.LogError(
                        "{Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) arrived on attempt {Attempt} with a cap of {MaxDeliveryAttempts}; dropping it without executing it (DeadLetterEnabled is false, so no dead-letter copy is written).",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Self.CorrelationIdOf(s.Delivery),
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt,
                        s.Cap);
                }
            });

            var buried = await BuryAsync(
                    delivery,
                    new InvalidOperationException(
                        $"Message exceeded {cap} delivery attempts without settling (attempt {delivery.Attempt})."),
                    cancellationToken)
                .ConfigureAwait(false);

            if (buried is false)
            {
                SafeLog.Try((Self: this, Delivery: delivery), static s => s.Self._logger.LogWarning(
                    "{Provider} dead-letter publish failed for over-cap message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}); releasing for retry.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Self.CorrelationIdOf(s.Delivery),
                    s.Delivery.Queue,
                    s.Self._role));
                await NakSwallowingFailureAsync(delivery, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        // A message that is too large to be fetched has nothing to run, and its row is all there is of it. So under
        // early ACK, too, its waiter is told first.
        if (_subscriberOptions.AckMode is DbAckMode.AckAfterEnqueue && delivery.TooLarge is null)
        {
            await HandleEarlyAckAsync(hold, cancellationToken).ConfigureAwait(false);
            return;
        }

        // From here on a fenced heartbeat extends the claim's lease every LockTimeout/3: while the delivery waits
        // for its turn, and while its handler runs. It is armed before any user code, because a handler can use up
        // the whole lease on this thread before its first await, and only a beat that is armed already, firing on
        // another thread, renews under it. And it does not end with the subscriber's stop: the handler takes no token
        // and goes on through the host's stop budget, and a lease that ended under it would give its job to a peer.
        var turn = DeliverySlot.TakeTurnAsync();
        if (_role is DbSubscriberRole.Worker && DeliverySlot.Current is { } slot)
        {
            slot.BeginsToWait = hold.BeginToWait;
            slot.BeforeGoingOn = hold.GoOnAsync;
        }

        var started = false;
        try
        {
            var renewalTask = RenewLeaseLoopAsync(hold);
            try
            {
                started = await MayStartAsync(turn, hold, cancellationToken).ConfigureAwait(false);
                if (started && _refusals is null)
                    await ExecuteHandlerAsync(delivery, cancellationToken).ConfigureAwait(false);
                else if (started)
                    started = await RefuseUnlessStoppedAsync(delivery, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                hold.End();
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
            // subscriber, registered first, is stopped last. It is not a handler failure: treated
            // as one it would be logged and traced as an error and NAKed, and at the cap the flow's
            // wake-up would be buried. Leave the claim unsettled exactly like the stop path (the
            // heartbeat ends with the handler, so the lease lapses and the row is redelivered after
            // the restart), and RETURN rather than rethrow: with a live token, a rethrow reads to
            // the supervisor as a subscriber fault.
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
            await HandleFailureAsync(hold, ex, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (!started)
        {
            if (hold.IsLost)
                DropLostLease(delivery);
            else
                await NakWhileStoppingAsync(delivery, TimeSpan.Zero).ConfigureAwait(false);
            return;
        }

        // The ack runs outside the handler's try/catch: a transient ack failure after a
        // successful handler must not be misread as a handler failure — NAK/dead-letter here
        // would redeliver (or bury) work whose side effects already completed. A transient fault
        // is retried (SettleAsync). What still fails is swallowed and logged; the claim's lease
        // lapses on its own and at-least-once redelivery applies.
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

    /// <summary>
    /// Waits for the turn of a delivery whose lease is being renewed. <c>false</c> when it must not start any more:
    /// the subscriber or the host is stopping, or the lease is lost and a peer may be running the job.
    /// </summary>
    private async ValueTask<bool> MayStartAsync(Task turn, Hold hold, CancellationToken stopping)
    {
        // The usual case: it has its place, and nobody has begun to wait just now.
        var rows = turn.IsCompleted ? RowsCatchUpAsync(goesOn: null) : null;
        if (rows is { IsCompleted: true })
            return hold.TryStart();

        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(stopping, _hostStopping, hold.Lost);
        await turn.WaitAsync(giveUp.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        rows ??= RowsCatchUpAsync(goesOn: null);
        await rows.WaitAsync(giveUp.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return !stopping.IsCancellationRequested && !_hostStopping.IsCancellationRequested && hold.TryStart();
    }

    /// <summary>
    /// Awaited before the code of a job or of a flow runs, which may end the process: by then the rows say which of the
    /// deliveries in hand are attempts. A run that has begun to wait is none, or a job that kills its process over and
    /// over would use up the attempts of all that wait beside it. One that goes on (<paramref name="goesOn"/>) is one
    /// again, or it could do so itself without end.
    /// <para>
    /// Most often there is nothing to write. Otherwise each row gets one try, and all of them a few seconds: the
    /// heartbeat repeats what has failed, and nobody waits for that.
    /// </para>
    /// </summary>
    private Task RowsCatchUpAsync(Hold? goesOn)
    {
        List<Task>? writes = null;
        lock (_holds)
        {
            if (goesOn?.CountAgain() is { } own)
                (writes ??= []).Add(own);
            foreach (var hold in _toTakeOut)
                (writes ??= []).Add(hold.RenewNow());
        }

        return writes is null ? Task.CompletedTask : WaitAWhileAsync(Task.WhenAll(writes));

        async Task WaitAWhileAsync(Task written)
            => await written.WaitAsync(CatchUpLimit, _timeProvider).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private static readonly TimeSpan CatchUpLimit = TimeSpan.FromSeconds(5);

    private bool RunsAnyCode()
    {
        foreach (var hold in _holds)
        {
            if (hold.RunsCode)
                return true;
        }

        return false;
    }

    /// <summary>When the lease of a delivery that was just handed out began, on this clock.</summary>
    private long LeaseStart(DbTransportDelivery delivery)
        => _timeProvider.GetTimestamp() - (long)(delivery.LeaseAge.TotalSeconds * _timeProvider.TimestampFrequency);

    /// <summary>
    /// The heartbeat of a hold: renews its lease, until the hold ends or the lease is lost. A renewal reports that
    /// when the <c>lock_id</c> fence is gone (a peer has re-claimed or finished the row). And a job that has not started
    /// loses its lease when renewals still fail once <c>LockTimeout</c> has passed since the last one that landed.
    /// </summary>
    private async Task RenewLeaseLoopAsync(Hold hold)
    {
        var delivery = hold.Delivery;

        // A third of the lease, and a FAILED beat retries on a short backoff instead of waiting out
        // another full beat: that leaves two thirds of the lease for retries that start a second (or
        // LockTimeout/10) apart.
        //
        // The retries back off from there (RenewRetryDelay): at a fixed second apart, a database
        // outage would have every delivery in hand renewing once a second for as long as it lasts, past
        // locked_until too.
        var interval = RenewalInterval(_options.LockTimeout);
        var retryInterval = RenewalRetryInterval(_options.LockTimeout);
        var failures = 0;
        hold.RenewIn(interval, from: hold.LeaseStart);
        try
        {
            while (true)
            {
                // Exception-free beat: the pause is cancelled once per delivery when the handler
                // finishes, and a thrown-and-caught TaskCanceledException per message would
                // dominate the dispatch cost. SuppressThrowing observes the cancelled delay without
                // throwing; cancellation still disarms the underlying timer immediately.
                if (hold.Pause(out var woken) is { } pause)
                {
                    await Task.Delay(pause, _timeProvider, woken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    continue;
                }

                using var place = await _renewalTurns.TakeAsync(hold.LeaseStart, atOnce: woken).ConfigureAwait(false);
                if (!hold.TryBeginRenewal(out var ended))
                    return; // The handler finished, or the wait before it.

                // Every attempt is BOUNDED by the beat interval, whatever the driver does with its token (see
                // BoundedCall). A renew hung on a black-holed pooled connection, a failover, or a lock wait would
                // otherwise outlast the two thirds of the lease left after the beat, and the retry below would come too
                // late. An attempt that is given up is a failed beat: retried, on another connection, inside the lease.
                //
                // The database stamps locked_until = now + LockTimeout only once the statement runs, so the lease lasts
                // at least LockTimeout from the moment in which the last one that stamped it was sent.
                var attemptStart = _timeProvider.GetTimestamp();
                bool renewed;
                try
                {
                    renewed = await BoundedCall.RunAsync(
                        token => delivery.RenewAsync(token).AsTask(),
                        interval,
                        "The renewal of a claim's lease",
                        ended,
                        _timeProvider).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (hold.HasEnded)
                        return;

                    // A delivery that has not started has no handler to protect. Once LockTimeout has passed since
                    // the last renew that landed, a peer may already hold the row, and a renew that keeps FAILING
                    // (this host cut off from the database while its peers are not) can never report the fence
                    // gone. Lost: the delivery is dropped, and the row itself stays claimable.
                    if (hold.IsLostUnlessStarted())
                    {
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
                    // the lease. Only the first failure of a streak is a warning, and of all the
                    // deliveries in hand only one every few seconds: a database outage is one event.
                    failures++;
                    var wait = RenewRetryDelay(failures, retryInterval, interval, hold.LeaseStart);
                    hold.EndRenewal(landed: null, wait);
                    SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Level: failures == 1 && _renewalWarnings.TryPass() ? LogLevel.Warning : LogLevel.Debug, Delay: wait), static s => s.Self._logger.Log(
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
                if (hold.HasEnded)
                    return;

                if (!renewed)
                {
                    // The lock_id fence no longer matches: the lease expired and another subscriber
                    // claimed the queue item. Stop renewing; the fenced ack/NAK will no-op for this
                    // claim. Whoever waits to start it hears of it before the log line runs.
                    hold.Lose();
                    SafeLog.Try((Self: this, Delivery: delivery), static s => s.Self._logger.LogWarning(
                        "Lease of {Provider} message {MessageId} on queue {Queue} ({Role}) was lost; another subscriber may process it (at-least-once preserved).",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Delivery.Queue,
                        s.Self._role));
                    return;
                }

                hold.EndRenewal(attemptStart, NextBeat(interval));
                failures = 0;
            }
        }
        finally
        {
            hold.End();
        }
    }

    private static TimeSpan RenewalInterval(TimeSpan lockTimeout) => TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, lockTimeout.Ticks / 3));

    private static TimeSpan RenewalRetryInterval(TimeSpan lockTimeout)
        => TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, Math.Min(TimeSpan.TicksPerSecond, lockTimeout.Ticks / 10)));

    /// <summary>
    /// From the last quarter of the interval. After an outage all renewals land at the same moment, and with a fixed pause
    /// they would go on together, each time with a connection for every one of them.
    /// </summary>
    private static TimeSpan NextBeat(TimeSpan interval) => interval * (0.75 + (Random.Shared.NextDouble() / 4));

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
    /// Lets the renewals of one subscriber go out a few at a time. After an outage all of them are due at once, and each
    /// takes a connection: the last of the pool, and of the server.
    /// <para>
    /// A place is held for a second at most. A renewal that takes longer is on a connection that has died without a word, or
    /// on a database that hardly answers, and does not hold up the others for that. So at least sixteen go out in each second.
    /// </para>
    /// <para>
    /// Two kinds go out without a place. One is a renewal that somebody waits for, a flow that goes on or a job that starts:
    /// there are no more of these than jobs that may run at once. The other has waited for as long as it can: should it meet
    /// such a connection, its lease still leaves time for one more try.
    /// </para>
    /// </summary>
    private sealed class RenewalTurns(TimeSpan lockTimeout, TimeProvider clock)
    {
        private const int Limit = 16;
        private readonly TimeSpan _longestHold = TimeSpan.FromTicks(Math.Min(TimeSpan.TicksPerSecond, lockTimeout.Ticks / 30));
        private readonly TimeSpan _latest = lockTimeout - RenewalInterval(lockTimeout) - (2 * RenewalRetryInterval(lockTimeout));

        // Also the lock of the count. Whoever has left without a place is still in it, completed.
        private readonly Queue<TaskCompletionSource> _waiting = new();
        private int _taken;

        /// <param name="leaseStart">When the lease that is to be renewed began.</param>
        /// <param name="atOnce">Trips when somebody waits for the renewal, and when it is not needed any more.</param>
        /// <returns>The place, to be given back once the renewal has ended. <c>null</c> for one that goes out without.</returns>
        public async ValueTask<Place?> TakeAsync(long leaseStart, CancellationToken atOnce)
        {
            if (atOnce.IsCancellationRequested)
                return null;

            TaskCompletionSource? turn = null;
            lock (_waiting)
            {
                if (_taken < Limit)
                    _taken++;
                else
                    _waiting.Enqueue(turn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            }

            if (turn is not null)
            {
                await turn.Task.WaitAsync(Patience(clock.GetElapsedTime(leaseStart)), clock, atOnce).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (turn.TrySetResult())
                    return null;
            }

            return new Place(this, clock, _longestHold);
        }

        /// <summary>How long a renewal waits for its place at most.</summary>
        private TimeSpan Patience(TimeSpan leaseAge)
        {
            // Its lease is over, and a second more or less makes no difference.
            if (leaseAge >= lockTimeout)
                return Timeout.InfiniteTimeSpan;

            // Often all of them have become late together, by an outage. So even now each waits for a moment.
            var moment = (lockTimeout - leaseAge) / 2;
            return leaseAge < _latest ? _latest - leaseAge : moment < _longestHold ? moment : _longestHold;
        }

        private void GiveBack()
        {
            lock (_waiting)
            {
                while (_waiting.TryDequeue(out var next))
                {
                    if (next.TrySetResult())
                        return;
                }

                _taken--;
            }
        }

        public sealed class Place : IDisposable
        {
            private readonly ITimer _end;
            private RenewalTurns? _turns;

            public Place(RenewalTurns turns, TimeProvider clock, TimeSpan longestHold)
            {
                _turns = turns;
                _end = clock.CreateTimer(static place => ((Place)place!).GiveBack(), this, longestHold, Timeout.InfiniteTimeSpan);
            }

            public void Dispose()
            {
                GiveBack();
                _end.Dispose();
            }

            private void GiveBack() => Interlocked.Exchange(ref _turns, null)?.GiveBack();
        }
    }

    /// <summary>
    /// A claimed row in this subscriber's hands: how old its lease is, whether it is lost, and what the row says of the
    /// delivery meanwhile.
    /// <para>
    /// While the run of a durable flow only waits, its delivery is no attempt (<see cref="RowsCatchUpAsync"/>), and its
    /// row moves to the end of its lease in the order of the claims. There it is out of their way, and it is where the
    /// row belongs if this process dies. The renewals say so, and only the heartbeat sends them, one after the other: one
    /// that is still on its way never overtakes a later one. Should one arrive after it was given up, the next beat puts
    /// it right.
    /// </para>
    /// <para>
    /// All of its state is behind the lock on <c>_holds</c>. <see cref="RunsCode"/>, <see cref="CountAgain"/>,
    /// <see cref="RenewNow"/> and <see cref="RenewIfFailing"/> are used under it.
    /// </para>
    /// </summary>
    private sealed class Hold(DbMessageDispatcherBase owner, DbTransportDelivery delivery)
    {
        /// <summary>
        /// How long a run waits before its row says so, as long as no other code runs beside it. A short wait costs no
        /// statement that way.
        /// </summary>
        private static readonly TimeSpan TakeOutAfter = TimeSpan.FromSeconds(1);

        private static readonly CancellationToken AtOnce = new(canceled: true);

        private (long From, TimeSpan Wait) _nextBeat;
        private (long From, TimeSpan Wait)? _takeOut;
        private CancellationTokenSource _pause = new();
        private CancellationTokenSource? _gone;
        private TaskCompletionSource? _underWay;
        private TaskCompletionSource? _next;
        private bool? _sending;
        private bool _asleep;
        private bool _inLine;
        private bool _isAwaited;
        private bool _onlyWaits;
        private bool _mayBeTakenOut;
        private bool _fails;
        private bool _hurried;
        private bool _started;
        private bool _ended;

        public DbTransportDelivery Delivery => delivery;

        /// <summary>When the last statement that has renewed the lease was sent, the claim included.</summary>
        public long LeaseStart { get; private set; } = owner.LeaseStart(delivery);

        /// <summary>
        /// The row is not this claim's any more: a peer has had it in between. Or, before the job has started, it may not be,
        /// because its lease has ended.
        /// </summary>
        public bool IsLost { get; private set; }

        /// <summary>The handler has finished, or the wait before it: nothing is renewed any more.</summary>
        public bool HasEnded
        {
            get
            {
                lock (owner._holds)
                    return _ended;
            }
        }

        /// <summary>Whether the run that this delivery executes was waiting when it ended.</summary>
        public bool OnlyWaited
        {
            get
            {
                lock (owner._holds)
                    return _onlyWaits;
            }
        }

        /// <summary>For whoever waits to start the job: trips when the lease is lost before that.</summary>
        public CancellationToken Lost
        {
            get
            {
                lock (owner._holds)
                {
                    _gone ??= new CancellationTokenSource();
                    if (IsLost)
                        _gone.Cancel(); // Nobody listens yet.
                    return _gone.Token;
                }
            }
        }

        /// <summary>
        /// Whether the lease is lost, or as old as <c>LockTimeout</c>: a wait can end before the heartbeat has run again (a
        /// GC or VM pause resumes both in either order).
        /// </summary>
        public bool HasLapsed
        {
            get
            {
                var now = owner._timeProvider.GetTimestamp();
                lock (owner._holds)
                    return HasLapsedBy(now);
            }
        }

        private bool HasLapsedBy(long now) => IsLost || owner._timeProvider.GetElapsedTime(LeaseStart, now) >= owner._options.LockTimeout;

        /// <summary>Lets the job start, unless the lease is lost. From here on the heartbeat protects a running handler.</summary>
        public bool TryStart()
        {
            var now = owner._timeProvider.GetTimestamp();
            lock (owner._holds)
            {
                IsLost = HasLapsedBy(now);
                return _started = !IsLost;
            }
        }

        /// <summary>Whether the code of the job or the flow runs right now.</summary>
        public bool RunsCode => _started && !_ended && !_onlyWaits;

        /// <summary>The run begins to wait (<see cref="DeliverySlot.BeginsToWait"/>).</summary>
        public void BeginToWait()
        {
            var now = owner._timeProvider.GetTimestamp();
            lock (owner._holds)
            {
                if (_ended)
                    return;
                _onlyWaits = true;
                _takeOut = (now, owner.RunsAnyCode() ? TimeSpan.Zero : TakeOutAfter);
                owner._toTakeOut.Add(this);
                Wake();
            }
        }

        /// <summary>The run goes on (<see cref="DeliverySlot.BeforeGoingOn"/>).</summary>
        public Task GoOnAsync() => owner.RowsCatchUpAsync(this);

        /// <summary>
        /// The delivery is an attempt again. The task is the renewal that says so, and <c>null</c> if the row never said
        /// otherwise.
        /// </summary>
        public Task? CountAgain()
        {
            _onlyWaits = false;
            _takeOut = null;
            owner._toTakeOut.Remove(this);
            return _mayBeTakenOut ? RenewNow() : null;
        }

        /// <summary>
        /// Has the heartbeat renew at once, for somebody who waits for that: the renewal does not wait for its turn either. The
        /// task completes when a renewal has ended, well or not, that says what is the case now.
        /// </summary>
        public Task RenewNow()
        {
            if (_ended)
                return Task.CompletedTask;
            if (_sending == _onlyWaits)
                return (_underWay ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            _isAwaited = true;
            return RenewOnceMore();
        }

        /// <summary>Not after the pause that follows a failure, but at once, or as soon as a try that is under way has ended.</summary>
        public void RenewIfFailing()
        {
            if (!_fails || _hurried || _ended)
                return;
            _hurried = true;
            _ = RenewOnceMore();
        }

        private Task RenewOnceMore()
        {
            _next ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Wake();
            return _next.Task;
        }

        // The callbacks of the pause, and with them the heartbeat, do not run on this thread.
        private void Wake()
        {
            if (!_asleep && !(_inLine && _isAwaited))
                return;
            (_asleep, _inLine) = (false, false);
            _ = _pause.CancelAsync();
            _pause = new CancellationTokenSource();
        }

        /// <summary>For the heartbeat: how long to wait. <c>null</c> when a renewal is due.</summary>
        /// <param name="woken">
        /// What ends that early. Without a pause, what ends the wait for the turn of the renewal: somebody waits for it, or the
        /// hold has ended.
        /// </param>
        public TimeSpan? Pause(out CancellationToken woken)
        {
            var now = owner._timeProvider.GetTimestamp();
            lock (owner._holds)
            {
                var left = Left(_nextBeat);
                if (_takeOut is { } takeOut && Left(takeOut) < left)
                    left = Left(takeOut);

                // Task.Delay cuts off what is less than a millisecond.
                _asleep = !_ended && _next is null && left >= TimeSpan.FromMilliseconds(1);
                _inLine = !_asleep && !_isAwaited;
                woken = _asleep || _inLine ? _pause.Token : AtOnce;
                return _asleep ? left : null;
            }

            TimeSpan Left((long From, TimeSpan Wait) due) => due.Wait - owner._timeProvider.GetElapsedTime(due.From, now);
        }

        /// <param name="ended">Trips when the hold ends.</param>
        public bool TryBeginRenewal(out CancellationToken ended)
        {
            lock (owner._holds)
            {
                ended = _pause.Token;
                if (_ended)
                    return false;

                (_underWay, _next, _takeOut) = (_next, null, null);
                (_inLine, _isAwaited) = (false, false);
                _sending = delivery.Count.OnlyWaits = _onlyWaits;
                _mayBeTakenOut |= _onlyWaits;
                return true;
            }
        }

        public void RenewIn(TimeSpan wait, long from)
        {
            lock (owner._holds)
                _nextBeat = (from, wait);
        }

        /// <param name="landed">When the renewal was sent, or <c>null</c> for one that has failed.</param>
        /// <param name="nextIn">The time from now to the next one.</param>
        public void EndRenewal(long? landed, TimeSpan nextIn)
        {
            var now = owner._timeProvider.GetTimestamp();
            TaskCompletionSource? waitedFor;
            lock (owner._holds)
            {
                if (_sending is true)
                    owner._toTakeOut.Remove(this);

                var hasFailedBefore = _fails;
                _fails = landed is null;
                if (landed is { } sent)
                {
                    LeaseStart = sent;
                    _hurried = false;
                    _mayBeTakenOut = _sending is true;
                    if (hasFailedBefore)
                        owner.RenewWhatFails();
                }

                _nextBeat = (now, nextIn);
                (waitedFor, _underWay, _sending) = (_underWay, null, null);
            }

            waitedFor?.TrySetResult();
        }

        /// <summary>
        /// Whether the lease is lost, now that renewals fail: once it is as old as <c>LockTimeout</c>, and only for a job
        /// that has not started.
        /// </summary>
        public bool IsLostUnlessStarted()
        {
            var now = owner._timeProvider.GetTimestamp();
            lock (owner._holds)
            {
                if (_started || !HasLapsedBy(now))
                    return false;
                IsLost = true;
            }

            Lose();
            return true;
        }

        public void Lose()
        {
            CancellationTokenSource? gone;
            lock (owner._holds)
            {
                IsLost = true;
                gone = _gone;
            }

            gone?.Cancel();
        }

        /// <summary>Ends the renewals. One that is under way is not waited for (see <see cref="ObserveRenewal"/>).</summary>
        public void End()
        {
            CancellationTokenSource pause;
            TaskCompletionSource? underWay, next;
            lock (owner._holds)
            {
                if (_ended)
                    return;
                _ended = true;
                owner._toTakeOut.Remove(this);
                (pause, underWay, next) = (_pause, _underWay, _next);
            }

            pause.Cancel();
            underWay?.TrySetResult();
            next?.TrySetResult();
        }
    }

    /// <summary>
    /// Has a message refused that is too large. A stop does not wait for that: validation has given the time of an early-ACK
    /// subscriber's stop to its drain. The row is still there, so another host refuses the message once more.
    /// </summary>
    /// <returns><c>false</c> when the stop came first.</returns>
    private async Task<bool> RefuseUnlessStoppedAsync(DbTransportDelivery delivery, CancellationToken stopping)
    {
        try
        {
            await BoundedCall.RunAsync(
                token => ExecuteHandlerAsync(delivery, token),
                Timeout.InfiniteTimeSpan,
                "The refusal of a message",
                stopping,
                _timeProvider).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            return false;
        }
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
            // HandleAsync leaves the claim unsettled for redelivery, and an error-status span would
            // only put a failure on every trace of a routine shutdown.
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// The cancelled lease-renewal heartbeat is NOT joined before settlement. Every settlement (ack,
    /// NAK, dead-letter) is fenced by <c>lock_id</c> in all three stores, so a beat still in flight
    /// is a no-op against it, while a join would hold the ack of a finished job behind a slow renew, on a
    /// degraded database until the lease has lapsed. The loop swallows its own faults; observe defensively
    /// and let the beat finish on its own.
    /// </summary>
    private static void ObserveRenewal(Task renewalTask)
        => _ = renewalTask.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    private async Task HandleEarlyAckAsync(Hold hold, CancellationToken cancellationToken)
    {
        var delivery = hold.Delivery;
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
            // here for most of a LockTimeout, a long GC or VM pause). The delivery is dropped then.
            // Enqueued anyway once capacity frees, a job the peer already owns, or has finished,
            // would run a second time, and this ack's fence would fail silently. A renew that keeps
            // THROWING never answers "fence gone", so the lease's age counts too: once LockTimeout
            // has passed since the last renew that landed, a peer may hold the row, and the park
            // drops it the same way (the heartbeat signals it; the park judges the age itself when a
            // slot frees before the heartbeat has run again).
            //
            // Host stop ends the park too (WorkerIntakeGate): a delivery never enqueued is released
            // for a live replica at once, rather than enqueued, early-ACKed and run up to its first
            // flow wait on a host that is stopping.
            using var parkCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, hold.Lost, _hostStopping);
            var renewalTask = RenewLeaseLoopAsync(hold);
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

                    if (hold.HasLapsed)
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
            catch (OperationCanceledException) when (hold.IsLost && !cancellationToken.IsCancellationRequested)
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
                hold.End();
                ObserveRenewal(renewalTask);
            }
        }

        // Same rule as the post-handler ACK above: the delivery is already owned by a background
        // worker, so an ACK failure must not escape. A transient fault is retried first
        // (SettleAsync): nothing renews this claim any more, and once its lease has lapsed a peer
        // runs the same job beside the background worker. Swallow and log what still fails; the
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

    // No NAK for a claim whose lease is lost: the fence is gone (or may be), so it would
    // no-op against the new owner's claim — and the row stays claimable either way.
    private void DropLostLease(DbTransportDelivery delivery)
        => SafeLog.Try((Self: this, Delivery: delivery), static s => s.Self._logger.LogDebug(
            "{Provider} message {MessageId} on queue {Queue} ({Role}) lost its lease while {Waiting}; dropped without {Starting} it.",
            s.Self._providerName,
            s.Delivery.Id,
            s.Delivery.Queue,
            s.Self._role,
            s.Self._backgroundQueue is null ? "it waited for its turn" : "parked on a full background queue",
            s.Self._backgroundQueue is null ? "starting" : "enqueueing"));

    /// <summary>
    /// Whether a settlement (ACK/NAK) fault is worth another attempt: the provider's transient-fault
    /// classifier. The base accepts only a client-side <see cref="TimeoutException"/>, which every
    /// provider raises for a lost round trip.
    /// </summary>
    protected virtual bool IsTransientSettlementFault(Exception exception) => exception is TimeoutException;

    /// <summary>
    /// ACKs (<paramref name="nakDelay"/> null) or NAKs the claim, repeating that over a transient fault.
    /// <para>
    /// Safe, because both statements are fenced on <c>lock_id</c> and idempotent: a repetition after a commit whose
    /// reply was lost, or after a peer re-claimed the row, matches nothing. Each try opens a connection of its own.
    /// </para>
    /// <para>
    /// It goes on for one <c>LockTimeout</c>. The lease ends that long after its last renewal, which was before the
    /// handler ended, so it is over by then. Given up earlier, over a failover of some seconds, a finished job runs
    /// again, and after an early ACK beside itself. Trying on past the end of the lease does no harm: the row keeps
    /// this claim's <c>lock_id</c> until somebody else takes it. Once the subscriber or the host is stopping there is
    /// less time (see <see cref="DbSettlementLimits.AtStop"/>), also for a try that gets no answer.
    /// </para>
    /// </summary>
    private async Task SettleAsync(DbTransportDelivery delivery, TimeSpan? nakDelay, CancellationToken stopping)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(stopping, _hostStopping);
        await SettlementRetry.RunAsync(
            () => (nakDelay is { } delay ? delivery.NakAsync(delay) : delivery.AckAsync()).AsTask(),
            IsTransientSettlementFault,
            _options.LockTimeout,
            _settlementStopBudget,
            "The settlement by a stopping subscriber",
            stop.Token,
            _timeProvider,
            (error, failing) => SafeLog.Try((Self: this, Delivery: delivery, Error: error, Failing: failing, Nak: nakDelay is not null), static s => s.Self._logger.LogWarning(
                s.Error,
                "{Settlement} of {Provider} message {MessageId} on queue {Queue} ({Role}) has been failing for {Elapsed}. It is repeated for up to {Budget} in all, and takes one of this subscriber's places meanwhile.",
                s.Nak ? "The release" : "The ACK",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Failing,
                s.Self._options.LockTimeout))).ConfigureAwait(false);
    }

    /// <summary>
    /// Releases a delivery this subscriber will not start because it is stopping (its own stop, the
    /// dispatcher draining, or host stop at the worker intake gate), and does not count the delivery as an
    /// attempt. One try: a release that fails only delays the job by the rest of the lease, and it was never started.
    /// </summary>
    private async Task NakWhileStoppingAsync(DbTransportDelivery delivery, TimeSpan delay)
    {
        delivery.Count.WasNoAttempt = true;
        try
        {
            await SettlementRetry.RunAsync(
                () => delivery.NakAsync(delay).AsTask(),
                static _ => false,
                TimeSpan.Zero,
                _settlementStopBudget,
                "The release by a stopping subscriber",
                StopHasBegun,
                _timeProvider).ConfigureAwait(false);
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

    /// <summary>For what is only done at a stop.</summary>
    private static readonly CancellationToken StopHasBegun = new(canceled: true);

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

            // Once the drain budget has lapsed, STOP executing. The token below cannot stop the real
            // handler: it is `_ingress.HandleWorkerMessageAsync(payload)`, whose target takes no
            // CancellationToken. Past the budget the loop would go on starting jobs that the end of
            // the process cuts off, and every entry still queued by then would vanish with no record
            // (its queue row was deleted by the early ACK, so nothing redelivers it). Route the rest
            // through the same dead-letter/OnBackgroundFailure path instead of losing them silently.
            // DisposeAsync routes too, for when no worker comes free in time; each entry is read
            // exactly once.
            if (cancellationToken.IsCancellationRequested)
            {
                await RouteUnstartedAsync(delivery, DrainLapsed(), DrainLapsedReason, cancellationToken).ConfigureAwait(false);
                Interlocked.Decrement(ref _inHand);
                continue;
            }

            // Every arm below settles FIRST — the dead-letter copy, then the OnBackgroundFailure
            // report — and logs through SafeLog: Microsoft.Extensions.Logging rethrows a provider's
            // failure, and a log line thrown ahead of the burial would cost the already-ACKed job
            // both, and end this worker. A copy that does not get through is repeated for as long as
            // a lease lasts, and holds this worker: what fails the job (the database it shares with the
            // queue) would fail the next one too. The token ends that once the drain has lapsed, in
            // time for the report.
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
                var buried = await DeadLetterSwallowingFailureAsync(delivery, handedBack, deleteOriginal: false, cancellationToken).ConfigureAwait(false);
                SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Buried: buried), static s =>
                {
                    if (s.Buried && s.Self._options.DeadLetterEnabled)
                    {
                        s.Self._logger.LogWarning(
                            s.Error,
                            "{Provider} background handler for already-ACKed message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) was handed back by the flow engine because the host is stopping; the early ACK already removed its row. Dead-lettered a copy ({Reason}) and surfacing via OnBackgroundFailure.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Self.CorrelationIdOf(s.Delivery),
                            s.Delivery.Queue,
                            s.Self._role,
                            HandedBackAfterCommitReason);
                    }
                    else
                    {
                        s.Self._logger.LogError(
                            s.Error,
                            "{Provider} background handler for already-ACKed message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) was handed back by the flow engine because the host is stopping, and no dead-letter copy was written ({Cause}): the wake-up is lost unless OnBackgroundFailure records it — resume the flow explicitly.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Self.CorrelationIdOf(s.Delivery),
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
                var buried = await DeadLetterSwallowingFailureAsync(delivery, ex, deleteOriginal: false, cancellationToken).ConfigureAwait(false);
                SafeLog.Try((Self: this, Delivery: delivery, Error: ex, Buried: buried), static s =>
                {
                    s.Self._logger.LogError(
                        s.Error,
                        "{Provider} background handler failed for {Role} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} after early ACK.",
                        s.Self._providerName,
                        s.Self._role,
                        s.Delivery.Id,
                        s.Self.CorrelationIdOf(s.Delivery),
                        s.Delivery.Queue);
                    if (!s.Self._options.DeadLetterEnabled)
                    {
                        s.Self._logger.LogError(
                            "No dead-letter copy of already-ACKed {Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) is written (DeadLetterEnabled is false); the failure is only observable via logs and OnBackgroundFailure.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Self.CorrelationIdOf(s.Delivery),
                            s.Delivery.Queue,
                            s.Self._role);
                    }
                    else if (!s.Buried)
                    {
                        s.Self._logger.LogError(
                            "Failed to dead-letter already-ACKed {Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}); the failure is only observable via logs and OnBackgroundFailure.",
                            s.Self._providerName,
                            s.Delivery.Id,
                            s.Self.CorrelationIdOf(s.Delivery),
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
    private async Task RouteUnstartedAsync(DbTransportDelivery delivery, OperationCanceledException notStarted, string why, CancellationToken stopping)
    {
        await BuryUnstartedAsync(delivery, notStarted, why, stopping).ConfigureAwait(false);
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
    /// The burial half of <see cref="RouteUnstartedAsync"/>: writes the dead-letter copy and logs which
    /// record exists. Returns whether a copy was written — <c>false</c> with <c>DeadLetterEnabled =
    /// false</c>, where the store reports success without writing one. Never throws.
    /// </summary>
    private async Task<bool> BuryUnstartedAsync(DbTransportDelivery delivery, OperationCanceledException notStarted, string why, CancellationToken stopping)
    {
        var buried = await DeadLetterSwallowingFailureAsync(delivery, notStarted, deleteOriginal: false, stopping).ConfigureAwait(false);
        SafeLog.Try((Self: this, Delivery: delivery, Buried: buried, Why: why), static s =>
        {
            if (!s.Self._options.DeadLetterEnabled)
            {
                s.Self._logger.LogError(
                    "{Provider} background handler for already-ACKed message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) was not started: {Why}, and no dead-letter copy is written (DeadLetterEnabled is false). The job is lost unless OnBackgroundFailure records it.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Self.CorrelationIdOf(s.Delivery),
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Why);
            }
            else if (s.Buried)
            {
                s.Self._logger.LogWarning(
                    "{Provider} background handler for already-ACKed message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) was not started: {Why}. Dead-lettered a copy and surfacing via OnBackgroundFailure.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Self.CorrelationIdOf(s.Delivery),
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Why);
            }
            else
            {
                s.Self._logger.LogError(
                    "Failed to dead-letter undrained {Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}), which was not started: {Why}; the loss is only observable via logs and OnBackgroundFailure.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Self.CorrelationIdOf(s.Delivery),
                    s.Delivery.Queue,
                    s.Self._role,
                    s.Why);
            }
        });

        return buried && _options.DeadLetterEnabled;
    }

    private async Task HandleFailureAsync(Hold hold, Exception exception, CancellationToken stopping)
    {
        var delivery = hold.Delivery;

        // What a run ends with while it waits counts like any other failure, but for two things that it can do nothing
        // about: its own lease was lost meanwhile, as in an outage of the flow store, and it is alive under this very
        // job, in another process or as an earlier delivery.
        if ((exception is DurableFlowLeaseLostException && hold.OnlyWaited) || exception is DurableFlowLeaseContendedException { IsHeldByOwnJob: true })
        {
            delivery.Count.WasNoAttempt = true;
            SafeLog.Try((Self: this, Delivery: delivery, Error: exception), static s => s.Self._logger.LogInformation(
                "{Provider} message {MessageId} on queue {Queue} ({Role}) is released for redelivery, and this delivery does not count as an attempt: {Reason}",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Error.Message));
            await NakSwallowingFailureAsync(delivery, stopping).ConfigureAwait(false);
            return;
        }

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
                        "{Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) failed after {Attempts} attempts; dead-lettering.",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Self.CorrelationIdOf(s.Delivery),
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt);
                }
                else
                {
                    s.Self._logger.LogError(
                        s.Error,
                        "{Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) failed after {Attempts} attempts; dropping it (DeadLetterEnabled is false, so no dead-letter copy is written).",
                        s.Self._providerName,
                        s.Delivery.Id,
                        s.Self.CorrelationIdOf(s.Delivery),
                        s.Delivery.Queue,
                        s.Self._role,
                        s.Delivery.Attempt);
                }
            });

            var deadLettered = await BuryAsync(delivery, exception, stopping).ConfigureAwait(false);
            if (deadLettered is false)
            {
                SafeLog.Try((Self: this, Delivery: delivery, Error: exception), static s => s.Self._logger.LogWarning(
                    s.Error,
                    "{Provider} dead-letter publish failed for message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}); releasing for retry.",
                    s.Self._providerName,
                    s.Delivery.Id,
                    s.Self.CorrelationIdOf(s.Delivery),
                    s.Delivery.Queue,
                    s.Self._role));
                await NakSwallowingFailureAsync(delivery, stopping).ConfigureAwait(false);
            }
        }
        else
        {
            // Alerts go by the level. Without a limit no attempt is the last one, so each is an Error.
            SafeLog.Try((Self: this, Delivery: delivery, Error: exception, Level: maxAttempts > 0 ? LogLevel.Warning : LogLevel.Error), static s => s.Self._logger.Log(
                s.Level,
                s.Error,
                "{Provider} message {MessageId} (correlationId: {CorrelationId}) on queue {Queue} ({Role}) failed on attempt {Attempt}; releasing for redelivery.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Self.CorrelationIdOf(s.Delivery),
                s.Delivery.Queue,
                s.Self._role,
                s.Delivery.Attempt));
            await NakSwallowingFailureAsync(delivery, stopping).ConfigureAwait(false);
        }
    }

    /// <summary>The dead-letter reason prefix of an early-ACK job the flow engine handed back at host stop.</summary>
    internal const string HandedBackAfterCommitReason = "handed_back_after_commit";

    /// <summary>
    /// Buries a claimed delivery: its row leaves the queue as its dead-letter copy is written. <c>false</c> when that
    /// failed and the claim is to be released.
    /// <para>
    /// A stop does not cancel it, which would leave the job to another attempt, but there is no more time for it than
    /// for any other settlement, and none for a second one. <c>null</c> says so: it is not known whether the burial
    /// took place, or it failed at the stop. The claim is left alone then. If its row is still there, it comes back
    /// when the lease ends.
    /// </para>
    /// </summary>
    private async Task<bool?> BuryAsync(DbTransportDelivery delivery, Exception exception, CancellationToken stopping)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(stopping, _hostStopping);
        var burial = DeadLetterSwallowingFailureAsync(delivery, exception, deleteOriginal: true);
        try
        {
            await SettlementRetry.RunAsync(
                () => burial,
                static _ => false,
                TimeSpan.Zero,
                _settlementStopBudget,
                "The dead-letter write by a stopping subscriber",
                stop.Token,
                _timeProvider).ConfigureAwait(false);
        }
        catch (TimeoutException ex)
        {
            SafeLog.Try((Self: this, Delivery: delivery, Error: ex), static s => s.Self._logger.LogWarning(
                s.Error,
                "The host is stopping and did not wait any longer for the dead-letter write of {Provider} message {MessageId} from queue {Queue} ({Role}). If it does not take effect, the {Unit} comes back when its lease ends.",
                s.Self._providerName,
                s.Delivery.Id,
                s.Delivery.Queue,
                s.Self._role,
                s.Self._unitNoun));
            return null;
        }

        if (await burial.ConfigureAwait(false))
            return true;

        return stop.IsCancellationRequested ? null : false;
    }

    // Burial with the same containment rule as NakSwallowingFailureAsync below: the delivery contract
    // says DeadLetterAsync returns false rather than throwing, but the stores' DeadLetterEnabled = false
    // branch runs its ack OUTSIDE their guarded region. A burial that throws is a burial that failed:
    // report false and let the caller's NAK / lease-lapse path apply. The token matters to the copy of an
    // already-ACKed job only (see DbDeadLetterCopy).
    private async Task<bool> DeadLetterSwallowingFailureAsync(
        DbTransportDelivery delivery,
        Exception exception,
        bool deleteOriginal,
        CancellationToken stopping = default)
    {
        try
        {
            var buried = await delivery.DeadLetterAsync(exception, deleteOriginal, stopping).ConfigureAwait(false);

            // A store that writes no dead letters reports success all the same.
            if (buried && _options.DeadLetterEnabled)
                AsyncResponseDiagnostics.RecordDeadLettered(_transportTag, _role is DbSubscriberRole.Worker ? "worker" : "response");
            return buried;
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
    // transient NAK failure must not escape HandleAsync. It would end the subscriber's claim loop,
    // which starts again only after a backoff, over a row that comes back by itself. Swallow and
    // log; the claim's lease lapses on its own and at-least-once redelivery applies either way.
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
            var context = new DbBackgroundFailureContext(delivery.Queue, _role.ToString(), delivery.Attempt, correlationId, delivery.Payload, delivery.Headers, exception);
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
        // First, so that a delivery parked on the full queue ends as well.
        _backgroundQueue?.Writer.TryComplete();

        // The claim loop has ended, but the deliveries it has handed over have not: a flow that waits hands its
        // wait over, a handler that runs is waited for, and the last ACK gets its time.
        await _slots.WhenAllEndedAsync().ConfigureAwait(false);
        if (_backgroundQueue is null)
            return;
        await _refusals!.WhenAllEndedAsync().ConfigureAwait(false);

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded: most of it lets queued and running
        // handlers finish, and the rest is RESERVED for routing (dead-letter + OnBackgroundFailure)
        // whatever is still queued once it lapses.
        var routingReserve = RoutingReserve(_subscriberOptions);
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

    /// <summary>The part of the drain budget that is kept for the records of the entries the handlers did not get to.</summary>
    private static TimeSpan RoutingReserve(DbSubscriberOptions subscriber) => subscriber.BackgroundDrainTimeout / 4;

    /// <summary>
    /// How much of that reserve may go by with copies that get nowhere: half of it, because a report to
    /// <c>OnBackgroundFailure</c> holds the job as well and needs its time, and all of it where nobody wants reports.
    /// </summary>
    internal static TimeSpan CopyReserve(DbSubscriberOptions subscriber)
        => subscriber.OnBackgroundFailure is null ? RoutingReserve(subscriber) : RoutingReserve(subscriber) / 2;

    /// <summary>
    /// Routes the entries still queued once the drain budget has lapsed, within
    /// <paramref name="reserve"/>: every dead-letter copy first, then every OnBackgroundFailure
    /// report. Returns how many of them end with no record at all — no copy, and no report that
    /// completed.
    /// <para>
    /// On a database that is away the copies get nowhere, and they may not use up all of the reserve with that (see
    /// <see cref="CopyReserve"/>): an entry with neither a copy nor a report is gone without a trace.
    /// </para>
    /// </summary>
    private async Task<int> RouteQueuedAsync(CancellationToken reserve)
    {
        // With every worker finished by now (one of them by faulting, or the queue would be empty)
        // the entries were stranded rather than outrun by the budget, and their record says so.
        var (notStarted, why) = Array.TrueForAll(_backgroundWorkers!, static worker => worker.IsCompleted)
            ? (NoWorkerLeft(), NoWorkerLeftReason)
            : (DrainLapsed(), DrainLapsedReason);

        var routed = new List<(DbTransportDelivery Delivery, bool HasCopy)>();
        var patience = CopyReserve(_subscriberOptions);
        var notTried = 0;
        while (_backgroundQueue!.Reader.TryRead(out var delivery))
        {
            var hasCopy = false;
            if (patience > TimeSpan.Zero && !reserve.IsCancellationRequested)
            {
                var began = System.Diagnostics.Stopwatch.GetTimestamp();
                hasCopy = await WithinReserveAsync(BuryUnstartedAsync(delivery, notStarted, why, StopHasBegun), reserve, patience).ConfigureAwait(false);
                if (!hasCopy)
                    patience -= System.Diagnostics.Stopwatch.GetElapsedTime(began);
            }
            else
            {
                notTried++;
            }

            routed.Add((delivery, hasCopy));
        }

        LogNotTried(notTried);
        return await ReportInTurnAsync(routed, notStarted, reserve).ConfigureAwait(false);
    }

    private void LogNotTried(int count)
    {
        if (count == 0)
            return;

        SafeLog.Try((Self: this, Count: count), static s => s.Self._logger.LogError(
            "{Provider} dispatcher for {Role} had no time left to dead-letter {Count} more undrained already-ACKed message(s), after others could not be written; each is only reported to OnBackgroundFailure.",
            s.Self._providerName,
            s.Self._role,
            s.Count));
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
    /// until <paramref name="reserve"/> runs out, or <paramref name="limit"/> if that is earlier, then
    /// answers <c>false</c> and lets it run on. It bounds the task only, not what runs before there is
    /// one: user code that may block belongs in <see cref="ReportInTurnAsync"/>.
    /// </summary>
    private static async Task<bool> WithinReserveAsync(Task<bool> work, CancellationToken reserve, TimeSpan? limit = null)
    {
        await ((Task)work).WaitAsync(limit ?? Timeout.InfiniteTimeSpan, reserve).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return work.IsCompletedSuccessfully && await work.ConfigureAwait(false);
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

    // Copies that get nowhere leave time for the reports, as in RouteQueuedAsync.
    private async Task<List<(DbTransportDelivery Delivery, bool HasCopy)>> BuryStrandedAsync(OperationCanceledException notStarted)
    {
        var stranded = new List<(DbTransportDelivery Delivery, bool HasCopy)>();
        var patience = CopyReserve(_subscriberOptions);
        var notTried = 0;
        while (_backgroundQueue!.Reader.TryRead(out var delivery))
        {
            var hasCopy = false;
            if (patience > TimeSpan.Zero)
            {
                var began = System.Diagnostics.Stopwatch.GetTimestamp();
                hasCopy = await BuryUnstartedAsync(delivery, notStarted, NoWorkerLeftReason, StopHasBegun).ConfigureAwait(false);
                if (!hasCopy)
                    patience -= System.Diagnostics.Stopwatch.GetElapsedTime(began);
            }
            else
            {
                notTried++;
            }

            stranded.Add((delivery, hasCopy));
        }

        LogNotTried(notTried);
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
/// The time limits of the calls that settle one claim: its ACK, its release, its burial. The first gets a quarter of
/// the lease, so that a connection which has died without a word costs only a part of it; those after it
/// half, for a server that answers, but slowly. At least 5 s, since a short lease says nothing about how
/// long a busy server needs, and at most the 30 s of the SQL drivers' command timeout. The dispatcher
/// repeats a call that is given up (see <c>DbMessageDispatcherBase.SettleAsync</c>), and <c>lock_id</c>
/// makes the repetition harmless. At a stop it sets the end of all tries together (<see cref="AtStop"/>).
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

    /// <summary>
    /// The command timeout of a renewal, in the whole seconds a SQL driver counts in and never 0, which would mean
    /// none: a third of the lease, as long as the heartbeat waits for it. Then the statement ends as well and gives
    /// its connection back, whatever the connection string says. With many deliveries in hand, those that hang on dead
    /// connections would otherwise use up the pool.
    /// </summary>
    public static int RenewalSeconds(TimeSpan lockTimeout) => (int)Math.Clamp(Math.Ceiling(lockTimeout.TotalSeconds / 3), 1, int.MaxValue);

    /// <summary>
    /// What a settlement gets in all once its subscriber or host is stopping: a third of the lease, but no more
    /// than <paramref name="stopTimeout"/>, which startup validation counts. The lease may be long, and the services
    /// that stop after this one need the rest of the host's time.
    /// </summary>
    public static TimeSpan AtStop(TimeSpan lockTimeout, TimeSpan stopTimeout)
        => lockTimeout / 3 < stopTimeout ? lockTimeout / 3 : stopTimeout;
}

/// <summary>
/// A token for the database driver that follows the caller's, but is tripped on a pool thread.
/// <para>
/// A driver may work on a cancellation inside the callback, on the thread that trips the token: Npgsql opens a
/// second connection there and waits for it, for up to twice its connection timeout while the server is away. That
/// thread can be the one on which the host stops its services, or the one that is about to acknowledge a finished
/// job. Neither gets to run a driver's callback this way.
/// </para>
/// </summary>
internal sealed class DbDriverToken : IDisposable
{
    // Never disposed: a call that is left behind goes on using it, and without a timer or a wait handle there is
    // nothing in it to release.
    private readonly CancellationTokenSource _own = new();
    private readonly CancellationTokenRegistration _relay;

    /// <param name="followed">The caller's token.</param>
    public DbDriverToken(CancellationToken followed)
        => _relay = followed.UnsafeRegister(static source => _ = BoundedCall.TripAsync((CancellationTokenSource)source!), _own);

    public CancellationToken Token => _own.Token;

    /// <summary>Stops following. A token that has tripped by then stays tripped.</summary>
    public void Dispose() => _relay.Dispose();
}

/// <summary>
/// What a claimed row is to say of how often its job was attempted. The claim has counted the delivery already. But one
/// whose run only waits, or that was never started, is no attempt. Whoever claims the row next goes by that.
/// </summary>
/// <param name="claimed">The count of the claim, this delivery included.</param>
internal sealed class DbAttemptCount(int claimed)
{
    /// <summary>
    /// For the next renewal: the run only waits. Then the row also moves to the end of its lease in the order of the
    /// claims.
    /// </summary>
    public bool OnlyWaits { get; set; }

    /// <summary>For the release.</summary>
    public bool WasNoAttempt { get; set; }

    /// <summary>What a renewal writes.</summary>
    public int WhileHeld => OnlyWaits ? claimed - 1 : claimed;

    /// <summary>What the release writes.</summary>
    public int OnceReleased => WasNoAttempt ? claimed - 1 : claimed;
}

/// <summary>
/// What a claim loop asks of its claims. One per subscriber, since it remembers where the last claim has found its row.
/// </summary>
/// <param name="maxAttempts">
/// <c>MaxDeliveryAttempts</c>; 0 for no limit. The payload of a row that has been attempted more often stays in the database:
/// the row is buried, and may be the one that kills every process which reads it.
/// </param>
/// <param name="maxChars">
/// <c>MaxInboundMessageChars</c>; <c>null</c> for no limit. A document that has to be longer stays in the database (see
/// <see cref="DbOversizedMessage"/>).
/// </param>
/// <param name="exceptFor">
/// Names the rows to leave alone (see <see cref="DbMessageDispatcherBase.RowsInDoubt"/>). It is asked at the last
/// moment, once the claim has its connection: in an outage that can take so long that leases end meanwhile.
/// </param>
internal sealed class DbClaimTerms(int maxAttempts = 0, int? maxChars = null, Func<IReadOnlyCollection<Guid>?>? exceptFor = null)
{
    public int MaxAttempts => maxAttempts;

    /// <summary>Where the claims begin.</summary>
    public DbClaimPosition Position { get; } = new();

    public IReadOnlyCollection<Guid>? ExceptFor() => exceptFor?.Invoke();

    /// <summary>What a document may measure in the database to be fetched.</summary>
    /// <param name="bytesPerChar">The most that a character of an allowed message takes there.</param>
    public long MaxBytes(int bytesPerChar) => maxChars is { } chars ? (long)chars * bytesPerChar : long.MaxValue;
}

/// <summary>
/// The time limit of the claims, whatever the connection string says: as long as the lease they ask for, and between 5 and
/// 30 s. A claim on a connection that has died without a word would otherwise hold up its queue until the operating system
/// gives the connection up.
/// <para>
/// A claim can also need longer than that, without its index for instance, when it reads the whole table. The server ends it
/// at the limit then, and says so. The next one gets twice the time, or the queue would stand still.
/// </para>
/// </summary>
/// <param name="most">No limit gets longer than this in that way.</param>
internal sealed class DbClaimLimit(TimeSpan most)
{
    private int _cutShort;

    public int Seconds(TimeSpan lockTimeout) => Seconds(lockTimeout, _cutShort);

    /// <summary>That of the next claim, should the server have to end this one.</summary>
    public int NextSeconds(TimeSpan lockTimeout) => Seconds(lockTimeout, _cutShort + 1);

    public void WasTooShort() => _cutShort++;

    /// <param name="took">How long a claim took that has got through.</param>
    /// <param name="lockTimeout">The lease it has asked for.</param>
    public void WasEnough(TimeSpan took, TimeSpan lockTimeout)
    {
        if (took.TotalSeconds < Seconds(lockTimeout, cutShort: 0))
            _cutShort = 0;
    }

    private int Seconds(TimeSpan lockTimeout, int cutShort)
    {
        var usual = (int)Math.Clamp(Math.Ceiling(lockTimeout.TotalSeconds), 5, 30);
        return (int)Math.Min((long)usual << Math.Min(cutShort, 10), Math.Max(usual, (long)most.TotalSeconds));
    }
}

/// <summary>What one claim is to do.</summary>
/// <param name="reach">
/// How far back it looks for a row that is due, by the server's clock. <c>null</c> to begin at the front of the queue. To be asked at the
/// last moment, once the claim has its connection.
/// </param>
/// <param name="limitSeconds">Its command timeout.</param>
/// <param name="nextLimitSeconds">That of the next one, should the server have to end this one.</param>
internal sealed class DbClaimLook(Func<TimeSpan?> reach, int limitSeconds, int nextLimitSeconds)
{
    public TimeSpan? Reach() => reach();

    public int LimitSeconds => limitSeconds;

    /// <summary>
    /// The error of a claim that the server has ended at the limit. One without an answer is something else: its connection is
    /// dead, and the next claim needs no more time than usual.
    /// </summary>
    /// <param name="provider">The provider's name.</param>
    /// <param name="queue">The queue.</param>
    /// <param name="index">The index that serves the claims.</param>
    /// <param name="timeout">What the driver says.</param>
    public DbClaimCutShortException CutShort(string provider, string queue, string index, Exception timeout)
        => new(
            $"A claim on {provider} queue '{queue}' found no message within {limitSeconds} s, and the server has ended it. The next one gets {nextLimitSeconds} s. " +
            $"Usually the index {index} is missing, so that each claim reads the whole table. " +
            "It can also be a transaction that has been open for hours, or a lock on the table.",
            timeout);
}

/// <summary>The server has ended a claim at its time limit (see <see cref="DbClaimLook.CutShort"/>). Nothing was changed.</summary>
internal sealed class DbClaimCutShortException(string message, Exception inner) : TimeoutException(message, inner);

/// <summary>
/// Where in the order of the queue a claim begins to look. Not at the front: the entries of finished jobs stay in the index
/// for as long as any transaction is open that began before they went, a report or a dump for instance. They are the oldest
/// of the queue, and each claim that began there would read all of them, more with every job.
/// <para>
/// A claim begins at the place before which the last one has left nothing: that of the job it took, or, when it found none,
/// where it began itself, but no further back than a minute. And a second before that, for a publish that was still being
/// committed. So the messages of one publisher stay in their order.
/// </para>
/// <para>
/// A job can become due further back all the same: its transaction took longer to commit, or its host has died. It is found by
/// a look from the front. While jobs are coming in there is one a second, and while none are, every second claim is one.
/// Where such a look costs something, it takes a tenth of the time at most. And while no jobs come, it is made less and less
/// often: each pause is as long as it is since the last job, up to a thousand times what the look costs, but no more than a
/// minute because of that. An idle subscriber leaves the database in peace then.
/// </para>
/// </summary>
/// <remarks>
/// The place is an age and not a time, and the server counts it back from its own clock. So it holds on another server too, whose
/// clock may be behind, and whoever has found no job yet needs none to have a place.
/// </remarks>
internal sealed class DbClaimPosition
{
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Decade = TimeSpan.FromDays(3_650);

    // How old the place was when the look that has shown it began.
    private (long LookedAt, TimeSpan Age)? _place;
    private bool _foundNothing;
    private long _lastJobAt;

    private long _frontAt; // the end of the last look from the front
    private TimeSpan? _shortestSince; // of the looks from the place that came after it

    // What the looks from the front took longer than that. Uneven answers count as well, and make the pauses longer.
    private (TimeSpan OfTheLast, TimeSpan LesserOfTwo) _frontCosts;

    private readonly DbClaimLimit _limit = new(most: TimeSpan.FromHours(1));

    // From the front, while other claims find their jobs from the place on: those would wait for a longer one.
    private readonly DbClaimLimit _frontLimit = new(most: Minute);

    /// <param name="claim">
    /// Claims the first row that is due, and says how old it is: for how long it had been available by the server's clock. Zero
    /// without a row.
    /// </param>
    /// <param name="lockTimeout">The lease the claim asks for.</param>
    /// <param name="clock">The store's clock.</param>
    public async Task<DbTransportDelivery?> ClaimAsync(
        Func<DbClaimLook, Task<(DbTransportDelivery? Delivery, TimeSpan Age)>> claim,
        TimeSpan lockTimeout,
        TimeProvider clock)
    {
        if (_place is not null && !FrontIsDue())
        {
            var fromThePlace = await LookAsync(fromTheFront: false).ConfigureAwait(false);

            // The next claim can look from the front, unless the subscriber's pauses are longer than a second.
            if (fromThePlace is not null || !FrontIsDue() || clock.GetElapsedTime(_frontAt) < Second)
                return fromThePlace;
        }

        return await LookAsync(fromTheFront: true).ConfigureAwait(false);

        async Task<DbTransportDelivery?> LookAsync(bool fromTheFront)
        {
            var limit = fromTheFront && _place is not null ? _frontLimit : _limit;
            var look = new DbClaimLook(
                () => fromTheFront ? null : Reach(),
                Math.Max(limit.Seconds(lockTimeout), _limit.Seconds(lockTimeout)),
                Math.Max(limit.NextSeconds(lockTimeout), _limit.Seconds(lockTimeout)));
            var began = clock.GetTimestamp();
            try
            {
                var (delivery, age) = await claim(look).ConfigureAwait(false);
                var took = clock.GetElapsedTime(began);
                limit.WasEnough(took, lockTimeout);

                // Also when that is further back: behind a job that has come late there may be more of its kind.
                _foundNothing = delivery is null;
                if (delivery is not null || _place is null)
                    (_place, _lastJobAt) = ((began, age), began);
                else
                    _place = (began, Shorter(AgeOfThePlace(began), Minute));
                if (!fromTheFront)
                    _shortestSince = Shorter(_shortestSince ?? TimeSpan.MaxValue, took);
                return delivery;
            }
            catch (DbClaimCutShortException)
            {
                limit.WasTooShort();
                throw;
            }
            finally
            {
                // Also when it has failed. With enough finished jobs in front it takes longer than a claim may, and the
                // claims of the queue would do nothing else.
                if (fromTheFront)
                {
                    _frontAt = clock.GetTimestamp();
                    var cost = Longer(clock.GetElapsedTime(began, _frontAt) - (_shortestSince ?? TimeSpan.Zero), TimeSpan.Zero);
                    _frontCosts = (cost, Shorter(cost, _frontCosts.OfTheLast)); // one alone can be chance
                    _shortestSince = null;
                }
            }
        }

        // Nobody knows what a look from the front costs without one from the place to compare it with.
        bool FrontIsDue() => _shortestSince is not null && clock.GetElapsedTime(_frontAt) >= FrontPause();

        TimeSpan FrontPause()
        {
            var cost = _frontCosts.LesserOfTwo;
            var pause = !_foundNothing ? Second : Shorter(Shorter(clock.GetElapsedTime(_lastJobAt, _frontAt), Minute), 1_000 * cost);
            return Longer(pause, 10 * cost);
        }

        TimeSpan AgeOfThePlace(long now) => _place!.Value.Age + clock.GetElapsedTime(_place.Value.LookedAt, now);

        // Whoever writes a row chooses its time, and the servers cannot calculate with every one.
        TimeSpan? Reach() => AgeOfThePlace(clock.GetTimestamp()) + Second is var back && back < Decade ? back : null;
    }

    private static TimeSpan Shorter(TimeSpan one, TimeSpan other) => one < other ? one : other;

    private static TimeSpan Longer(TimeSpan one, TimeSpan other) => one > other ? one : other;
}

/// <summary>
/// A message that its claim has left in the database because it is over <c>MaxInboundMessageChars</c>, with what its
/// documents measure there. Its delivery has no payload, and headers only if those are within the limit.
/// </summary>
internal sealed record DbOversizedMessage(long HeaderBytes, long PayloadBytes)
{
    private long Size => Math.Max(HeaderBytes, PayloadBytes);

    /// <summary>
    /// Has the ingress refuse a response, and tell its waiter. The dispatcher acknowledges the message after that; if this
    /// throws, the waiter does not know yet.
    /// </summary>
    /// <param name="ingress">The subscriber's ingress.</param>
    /// <param name="correlationId">The id from the headers, if they have one.</param>
    /// <param name="logger">For an ingress of the application's own, which knows nothing of messages that were not fetched.</param>
    public Task RefuseResponseAsync(IAsyncResponseIngress ingress, string? correlationId, ILogger logger)
        => ingress is IOversizedMessageIngress informed
            ? informed.RefuseResponseAsync(Size, "bytes", correlationId)
            : DropAsync("response", logger);

    /// <summary>Has the ingress refuse a job.</summary>
    /// <param name="ingress">The subscriber's ingress.</param>
    /// <param name="logger">As above.</param>
    public Task RefuseWorkerJobAsync(IAsyncResponseIngress ingress, ILogger logger)
    {
        if (ingress is not IOversizedMessageIngress informed)
            return DropAsync("worker", logger);

        informed.RefuseWorkerJob(Size, "bytes");
        return Task.CompletedTask;
    }

    private Task DropAsync(string route, ILogger logger)
    {
        AsyncResponseDiagnostics.RecordOversizedInboundMessage(route);
        SafeLog.Try((Logger: logger, Route: route, Size), static state => state.Logger.LogError(
            "A {Route} message of {Size} bytes is over AsyncResponseOptions.MaxInboundMessageChars. It was left in the database and is acknowledged without dispatch.",
            state.Route,
            state.Size));
        return Task.CompletedTask;
    }
}

/// <summary>
/// What a subscriber says of itself: that it has started, once a claim has got through; that it fails, and once a minute that
/// it still does; and that it works again. A retry in between is a Debug line. Each has the error's stacks with it, and many
/// subscribers fail at the same time, when the log is needed for other things as well.
/// </summary>
internal sealed class DbSubscriberLog(ILogger logger, string providerName, string queue, DbSubscriberRole role, DbAckMode ackMode, TimeProvider clock)
{
    private readonly DbOutageLog _outage = new(clock);
    private bool _started;

    /// <summary>To be told of every claim that the database has answered.</summary>
    public void Answered()
    {
        var outage = _outage.Ended();
        if (_started && outage is null)
            return;

        // SafeLog, also below: a logging provider that throws would end the claim loop again and again.
        var isStart = !_started;
        _started = true;
        if (isStart)
        {
            SafeLog.Try((Logger: logger, Provider: providerName, Queue: queue, Role: role, AckMode: ackMode), static state => state.Logger.LogInformation(
                "{Provider} subscriber started. Queue: {Queue}. Role: {Role}. AckMode: {AckMode}.",
                state.Provider,
                state.Queue,
                state.Role,
                state.AckMode));
        }
        else
        {
            SafeLog.Try((Logger: logger, Provider: providerName, Queue: queue, Role: role, Outage: outage), static state => state.Logger.LogInformation(
                "{Provider} subscriber for queue {Queue} ({Role}) works again after {Outage}.",
                state.Provider,
                state.Queue,
                state.Role,
                state.Outage));
        }
    }

    /// <summary>To be told of every failure of the claim loop, with the level it has by its duration.</summary>
    public void Failed(LogLevel level, Exception exception, TimeSpan retryDelay)
        => SafeLog.Try(
            (Logger: logger, Level: _outage.LevelOf(level), Error: exception, Provider: providerName, Queue: queue, Role: role, Delay: retryDelay),
            static state => state.Logger.Log(
                state.Level,
                state.Error,
                "{Provider} subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.",
                state.Provider,
                state.Queue,
                state.Role,
                state.Delay));
}

/// <summary>The levels of the lines about one thing that fails again and again: the first and then one a minute at its own, the rest at Debug.</summary>
internal sealed class DbOutageLog(TimeProvider clock)
{
    private static readonly TimeSpan Interval = TimeSpan.FromMinutes(1);
    private (long Since, long LastSaid, LogLevel At)? _outage;

    /// <summary>The level for the line about a failure. One that is worse than the last line's is said at once.</summary>
    public LogLevel LevelOf(LogLevel level)
    {
        var now = clock.GetTimestamp();
        if (_outage is { } known && level <= known.At && clock.GetElapsedTime(known.LastSaid, now) < Interval)
            return LogLevel.Debug;

        _outage = (_outage?.Since ?? now, now, level);
        return level;
    }

    /// <summary>To be told of every success. For how long it had failed before that, or <c>null</c> if it had not.</summary>
    public TimeSpan? Ended()
    {
        if (_outage is not { } outage)
            return null;

        _outage = null;
        return clock.GetElapsedTime(outage.Since);
    }
}

/// <summary>
/// What becomes of a claim whose answer comes late. Its lease began when the server began to work on it, so a claim that
/// had to wait for a lock can arrive with most of its lease used up, or all of it. And one that was still on its way at
/// the claim loop's stop arrives when nobody starts its job any more.
/// </summary>
internal static class DbLateClaim
{
    /// <summary>
    /// Runs <paramref name="claim"/> until it answers with a delivery that may be handed out, or with <c>null</c>
    /// because nothing is due.
    /// </summary>
    /// <param name="claim">
    /// The statement, with a limit of its own. A stop does not cancel it, but ends only the wait for it: the server may
    /// carry it out all the same, and a driver that is told to cancel may drop the answer.
    /// </param>
    /// <param name="lockTimeout">The lease the claim asks for.</param>
    /// <param name="providerName">The provider's name, for the error of a renewal without an answer.</param>
    /// <param name="clock">The store's clock.</param>
    /// <param name="stopping">The claim loop's stop.</param>
    public static async Task<DbTransportDelivery?> HandOutAsync(
        Func<Task<DbTransportDelivery?>> claim,
        TimeSpan lockTimeout,
        string providerName,
        TimeProvider clock,
        CancellationToken stopping)
    {
        while (true)
        {
            stopping.ThrowIfCancellationRequested();
            var claiming = claim();
            try
            {
                // After a third of the lease the heartbeat would renew it, so a claim that took longer is renewed here,
                // before its job starts.
                var claimed = await claiming.WaitAsync(stopping).ConfigureAwait(false);
                if (claimed is null || claimed.LeaseAge < lockTimeout / 3)
                    return claimed;

                var sent = clock.GetTimestamp();
                var held = await BoundedCall.RunAsync(
                    token => claimed.RenewAsync(token).AsTask(),
                    TimeLimit,
                    $"The {providerName} transport's confirmation of a claim",
                    stopping,
                    clock).ConfigureAwait(false);
                if (held)
                    return claimed with { LeaseAge = clock.GetElapsedTime(sent) };

                // A peer has taken the row over. The next one, then.
            }
            catch (Exception)
            {
                _ = GiveBackAsync(claiming);
                throw;
            }
        }
    }

    /// <summary>
    /// Releases at once what <paramref name="claim"/> has taken, since nobody here will start it. One try, which nobody
    /// waits for: if it fails, the row comes back when its lease ends. Never throws.
    /// </summary>
    private static async Task GiveBackAsync(Task<DbTransportDelivery?> claim)
    {
        try
        {
            if (await claim.ConfigureAwait(false) is not { } claimed)
                return;

            claimed.Count.WasNoAttempt = true;
            await claimed.NakAsync(TimeSpan.Zero).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The claim itself has failed, or the release.
        }
    }

    /// <summary>What the SQL drivers give a statement by themselves.</summary>
    private static readonly TimeSpan TimeLimit = TimeSpan.FromSeconds(30);
}

/// <summary>The correlation id of one response, kept once it has been read, since its body may have to be parsed for that.</summary>
internal sealed record DbCorrelationId(string? Value);

/// <summary>
/// Writes the dead-letter copy of a job that was acknowledged early. Its row is gone, so the copy is its only
/// durable record, and the outage that failed the job often refuses the copy as well. So it is repeated for as
/// long as the ACK of a finished job is, always under one id: a repetition after a lost reply adds no second copy.
/// <para>
/// Once the drain has lapsed there is less time (see <see cref="DbMessageDispatcherBase.CopyReserve"/>).
/// </para>
/// </summary>
internal static class DbDeadLetterCopy
{
    public static Task WriteAsync(
        Func<Task> insert,
        Func<Exception, bool> isTransient,
        TimeSpan patience,
        DbTransportOptions options,
        string sourceQueue,
        Guid messageId,
        string providerName,
        ILogger? logger,
        TimeProvider clock,
        CancellationToken stopping)
    {
        var subscriber = string.Equals(sourceQueue, options.WorkerQueue, StringComparison.Ordinal) ? options.WorkerSubscriber : options.ResponseSubscriber;
        return SettlementRetry.RunAsync(
            insert,
            isTransient,
            patience,
            DbMessageDispatcherBase.CopyReserve(subscriber),
            "The write of a dead-letter copy",
            stopping,
            clock,
            (error, failing) => SafeLog.Try((Logger: logger, Error: error, Provider: providerName, Id: messageId, Queue: sourceQueue, Failing: failing, Patience: patience), static s => s.Logger?.LogWarning(
                s.Error,
                "The dead-letter copy of already-ACKed {Provider} message {MessageId} from queue {SourceQueue} has been failing for {Elapsed}. It is repeated for up to {Budget} in all, and its background worker starts no other job meanwhile.",
                s.Provider,
                s.Id,
                s.Queue,
                s.Failing,
                s.Patience)));
    }
}

/// <summary>
/// The dead-letter retention prune every database transport runs after a publish: throttled to once
/// per <see cref="Throttle"/> per store on the monotonic clock, drained in bounded batches under a
/// budget, and guarded so it can never fail the publish it follows. A prune that throws would
/// report a COMMITTED publish as failed, and the caller's retry would run the job twice; a single
/// batch per window would be a hard ceiling that a poison storm outgrows. All of that lives here,
/// once, so that the three stores cannot drift apart in it: each supplies only its one-batch
/// delete.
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
