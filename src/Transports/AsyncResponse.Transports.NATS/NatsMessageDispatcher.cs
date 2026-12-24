using Microsoft.Extensions.Logging;
using NATS.Client.JetStream;
using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.NATS;

internal enum NatsSubscriberRole
{
    Worker,
    ResponseIngress
}

/// <summary>
/// Applies the acknowledgement, redelivery, and dead-letter policy to JetStream deliveries.
/// <list type="bullet">
/// <item><description><see cref="NatsAckMode.AckAfterHandlerCompletes"/>: run the handler, then ACK;
/// on failure NAK for redelivery until <see cref="NatsSubscriberOptions.MaxDeliveryAttempts"/>, then
/// dead-letter and terminate.</description></item>
/// <item><description><see cref="NatsAckMode.AckAfterEnqueue"/>: enqueue to a bounded background
/// queue and ACK immediately; background handler failures are dead-lettered and reported.</description></item>
/// </list>
/// </summary>
internal sealed class NatsMessageDispatcher : IAsyncDisposable
{
    private readonly Func<NatsJobDelivery, CancellationToken, Task> _handler;
    private readonly INatsJetStreamTransport _jetStream;
    private readonly NatsAsyncResponseTransportOptions _options;
    private readonly NatsSubscriberOptions _subscriberOptions;
    private readonly NatsTransportSubjectSchema _schema;
    private readonly ILogger _logger;
    private readonly NatsSubscriberRole _role;
    private readonly string _consumer;

    private readonly Channel<NatsJobDelivery>? _backgroundQueue;
    private readonly Task[]? _backgroundWorkers;
    private readonly CancellationTokenSource? _backgroundCts;
    private readonly WorkerIntakeGate? _intakeGate;
    private readonly TimeProvider _timeProvider;
    private readonly CancellationTokenSource _handedBack = new();

    // What a stop waits for settlements that get no answer. In early ACK the consume loop makes them one after
    // the other, so they have one budget together, and DisposeAsync takes what they used from the handlers' share.
    private readonly TimeSpan _settlementTimeAtStop;
    private readonly StopBudget? _sharedStopBudget;

    // One line for all deliveries that cannot be settled at the moment: an outage meets them all.
    private readonly Throttle _stillFailing = new(TimeSpan.FromMinutes(1));

    // Early ACK: messages a background worker has taken and not yet dealt with, one way or another.
    private int _running;

    // Whether a dead-letter copy was tried again for the whole CopyRetryWindow in vain, and none was
    // written since.
    private volatile bool _copiesRefused;

    // When a body could not be read back from the stream; 0 while it can, as far as anybody knows.
    private long _bodiesUnreadableSince;

    /// <summary>Runs the NatsMessageDispatcher operation.</summary>
    public NatsMessageDispatcher(
        Func<NatsJobDelivery, CancellationToken, Task> handler,
        INatsJetStreamTransport jetStream,
        NatsAsyncResponseTransportOptions options,
        NatsSubscriberOptions subscriberOptions,
        NatsTransportSubjectSchema schema,
        ILogger logger,
        NatsSubscriberRole role,
        string consumer,
        WorkerIntakeGate? intakeGate = null,
        TimeProvider? timeProvider = null)
    {
        NatsTransportOptionsValidator.ValidateSubscriber(options, subscriberOptions, role.ToString());

        _intakeGate = intakeGate;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _handler = handler;
        _jetStream = jetStream;
        _options = options;
        _subscriberOptions = subscriberOptions;
        _schema = schema;
        _logger = logger;
        _role = role;
        _consumer = consumer;
        _settlementTimeAtStop = NatsTransportOptionsValidator.SettlementTimeAtStop(options, subscriberOptions);

        if (subscriberOptions.AckMode is NatsAckMode.AckAfterEnqueue)
        {
            _sharedStopBudget = new StopBudget(_settlementTimeAtStop, _timeProvider);
            _backgroundQueue = Channel.CreateBounded<NatsJobDelivery>(new BoundedChannelOptions(subscriberOptions.BackgroundQueueCapacity)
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
    /// Whether the flow engine has handed a delivery back (<see cref="DurableFlowInterruptedException"/>)
    /// — inline, or in an early-ACK worker. That only happens because the host is stopping, and
    /// it arrives before the subscriber's token (the engine reacts to ApplicationStopping, which
    /// fires first), so the subscriber stops fetching from here on. Latched: the host does not
    /// come back from a stop.
    /// </summary>
    public bool HandBackSignalled => _handedBack.IsCancellationRequested;

    /// <summary>Trips with <see cref="HandBackSignalled"/>, for a fetch that is under way.</summary>
    public CancellationToken HandedBack => _handedBack.Token;

    /// <summary>
    /// Whether the subscriber must take no new delivery: a hand-back latched
    /// (<see cref="HandBackSignalled"/>), or — for the worker role — host stop has begun
    /// (<see cref="WorkerIntakeGate"/>). The latch stays the fallback when no host lifetime is
    /// registered. Both mean a live peer should take what this host has not started.
    /// </summary>
    public bool IntakeClosed => HandBackSignalled || (_intakeGate?.IsClosed ?? false);

    /// <summary>Handles the delivered message.</summary>
    public async Task HandleAsync(NatsJobDelivery delivery, CancellationToken cancellationToken)
    {
        var stop = NewStopBudget();

        // Pre-execution cap, BEFORE either ack mode (DB/Redis dispatcher parity). HandleFailureAsync
        // below is the only other place the cap is consulted, and it runs only when the handler THREW —
        // so a delivery that ends any other way (the process dies mid-handler, the host is killed, a
        // NAK fails) never reaches it. The consumer is created with MaxDeliver = -1 on the premise that
        // THIS dispatcher bounds attempts, so without this check such a message would be redelivered
        // forever after each AckWait, killing each replica in turn, and never be dead-lettered.
        //
        // A message the client could not decode goes the same way at its first delivery, whatever the
        // cap: the client will make the same of the same bytes. The handler would see an empty message,
        var cap = _subscriberOptions.MaxDeliveryAttempts;
        if (delivery.DecodeError is not null || (cap > 0 && delivery.NumDelivered > cap))
        {
            if (delivery.DecodeError is null)
            {
                SafeLog.Try((Logger: _logger, delivery.Subject, Role: _role, delivery.NumDelivered, Cap: cap), static state => state.Logger.LogError(
                    "Message on subject {Subject} ({Role}) arrived on delivery {NumDelivered} with a cap of {MaxDeliveryAttempts}; dead-lettering without executing it.",
                    state.Subject,
                    state.Role,
                    state.NumDelivered,
                    state.Cap));
            }
            else
            {
                SafeLog.Try((Logger: _logger, delivery.Subject, Role: _role, Error: delivery.DecodeError), static state => state.Logger.LogError(
                    state.Error,
                    "Message on subject {Subject} ({Role}) cannot be decoded, so it is not executed and leaves the queue.",
                    state.Subject,
                    state.Role));
                delivery = await WithStoredBodyAsync(delivery, cancellationToken).ConfigureAwait(false);
            }

            var exception = delivery.DecodeError ?? new InvalidOperationException(
                $"Message exceeded {cap} delivery attempts without settling (delivery {delivery.NumDelivered}).");
            if (await BuryAsync(delivery, exception, stop, cancellationToken).ConfigureAwait(false))
                await TermQuietlyAsync(delivery, stop, cancellationToken).ConfigureAwait(false);
            else
                await NakQuietlyAsync(delivery, stop, cancellationToken).ConfigureAwait(false);

            return;
        }

        if (_subscriberOptions.AckMode is NatsAckMode.AckAfterEnqueue)
        {
            await HandleEarlyAckAsync(delivery, stop, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await ExecuteHandlerAsync(delivery, cancellationToken, inline: true).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested || ex is DurableFlowInterruptedException)
        {
            // A stop, not a failure of the handler: the failure path would spend a redelivery delay on healthy
            // work, and at the attempt cap bury it. A handler that this subscriber's own stop has cancelled
            // leaves its message unsettled, and the server delivers it again when the ack wait lapses. (The
            // attempt is spent either way: JetStream counted it when it handed the message over.)
            if (ex is not DurableFlowInterruptedException)
                throw;

            // The flow engine has handed the run back, for another host to go on with. The latch comes first: it ends
            // this host's fetching, the fetch under way included, or the message would come straight back here. Then
            // the message goes back with no delay; left unsettled it would stay with this host for a whole ack wait.
            await _handedBack.CancelAsync().ConfigureAwait(false);
            await NakQuietlyAsync(delivery, stop, cancellationToken, TimeSpan.Zero).ConfigureAwait(false);
            SafeLog.Try(() => _logger.LogInformation(
                "Handler for message on subject {Subject} ({Role}) was interrupted because the host is stopping; handed the delivery back for immediate redelivery to a live peer.",
                delivery.Subject,
                _role));
            return;
        }
        catch (DurableFlowLeaseContendedException ex) when (ex.IsHeldByOwnJob)
        {
            // Nothing has failed. The message has come a second time, and the flow that it wakes up is alive on the first
            // delivery, in another process. If that one can reach the server, its next heartbeat takes the message back.
            // If not, this is what wakes the flow up should that process end, so it has to stay, and never counts as poison.
            if (!await RenewBeforeCapAsync(delivery, stop, cancellationToken).ConfigureAwait(false))
                await NakQuietlyAsync(delivery, stop, cancellationToken, LookAgainPause).ConfigureAwait(false);
            SafeLog.Try((Logger: _logger, delivery.Subject, ex.FlowId, delivery.NumDelivered), static state => state.Logger.LogDebug(
                "A message on subject {Subject} is a second delivery ({NumDelivered}) of a job whose flow {FlowId} is alive in another process. It is looked at again in a few minutes, and does not count as failed.",
                state.Subject,
                state.NumDelivered,
                state.FlowId));
            return;
        }
        catch (Exception ex)
        {
            await HandleFailureAsync(delivery, ex, stop, cancellationToken).ConfigureAwait(false);
            return;
        }

        // The ACK sits outside the handler's try/catch: a transient ack failure after a successful
        // handler must not be misread as a handler failure — NAK/dead-letter here would redeliver
        // (or bury) work whose side effects already completed. One that does not get through after all is
        // only logged: the ack window lapses on its own and at-least-once redelivery applies.
        try
        {
            await SettleAsync(delivery.AckAsync, "The ACK of a NATS message", delivery.Subject, stop, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => _logger.LogWarning(
                ex,
                "Failed to ACK NATS message on subject {Subject} ({Role}) after a successful handler; it may be redelivered.",
                delivery.Subject,
                _role));
        }
    }

    /// <summary>
    /// When to look again at a message whose flow is alive in another process. Each look takes one of the places for
    /// waiting flows until that process has renewed its lease, about ten seconds. So not too often, and often enough
    /// for a flow whose process has ended since.
    /// </summary>
    private static readonly TimeSpan LookAgainPause = TimeSpan.FromMinutes(5);

    /// <summary>
    /// For the wake-up of a flow that is alive: when the next delivery would be past the cap, the message is published anew
    /// and this one acknowledged. JetStream counts every delivery, those after an outage too, and nobody can set the count
    /// back. Past the cap a message is buried unseen, and then nothing wakes the flow up once its process has ended.
    /// Not with a cap of one: there every delivery after the first is buried, after a crash as well, so a copy would gain
    /// nothing, and be published anew at every look, without a pause.
    /// Returns whether it was done; if it could not be, the message stays.
    /// </summary>
    public Task<bool> RenewBeforeCapAsync(NatsJobDelivery delivery, CancellationToken stopping) => RenewBeforeCapAsync(delivery, NewStopBudget(), stopping);

    private async Task<bool> RenewBeforeCapAsync(NatsJobDelivery delivery, StopBudget stop, CancellationToken stopping)
    {
        var cap = _subscriberOptions.MaxDeliveryAttempts;
        if (cap <= 1 || delivery.NumDelivered < cap)
            return false;

        try
        {
            var headers = SendersHeaders(delivery);
            headers[MessageIdHeader] = Guid.NewGuid().ToString("N");
            using var stopSignal = StopSignal(stopping);
            await stop.SettleAsync(
                new ValueTask(_jetStream.PublishAsync(delivery.Subject, delivery.Payload, headers, CancellationToken.None)),
                "Publishing the wake-up of a flow anew",
                stopSignal.Token).ConfigureAwait(false);
            await SettleAsync(delivery.AckAsync, "The ACK of a NATS message", delivery.Subject, stop, stopping).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger: _logger, Error: ex, delivery.Subject, delivery.NumDelivered, Cap: cap), static state => state.Logger.LogWarning(
                state.Error,
                "The wake-up of a durable flow on subject {Subject} is at delivery {NumDelivered} of {MaxDeliveryAttempts} although the flow is alive, and could not be published anew. If it is delivered once more after the flow's process has ended, it is dead-lettered.",
                state.Subject,
                state.NumDelivered,
                state.Cap));
            return false;
        }
    }

    /// <summary>After a body could not be read back, the messages that follow are buried without theirs for so long.</summary>
    private static readonly TimeSpan UnreadableBodyPause = TimeSpan.FromMinutes(1);

    /// <summary>
    /// A message the client could not decode, with the body the stream still has. If that cannot be read
    /// (the user may lack the permission) the message keeps what the client kept, and leaves the queue all
    /// the same: a few messages of a broken producer that come back for their bodies would take the healthy
    /// ones' turns for good. Asked for as often as a publish is tried, which outlasts a leader election; a
    /// producer that breaks every message must not cost that much for each, hence the pause.
    /// </summary>
    private async Task<NatsJobDelivery> WithStoredBodyAsync(NatsJobDelivery delivery, CancellationToken cancellationToken)
    {
        if (delivery.ReadStoredBodyAsync is not { } readStoredBody || !_options.DeadLetterEnabled)
            return delivery;

        var since = Volatile.Read(ref _bodiesUnreadableSince);
        if (since == 0 || _timeProvider.GetElapsedTime(since) >= UnreadableBodyPause)
        {
            try
            {
                var body = await NatsTransportRetry.ExecuteAsync(
                    readStoredBody,
                    _options.PublishMaxAttempts,
                    _options.PublishRetryBaseDelay,
                    _options.PublishRetryMaxDelay,
                    cancellationToken,
                    _timeProvider).ConfigureAwait(false);
                Volatile.Write(ref _bodiesUnreadableSince, 0);
                return delivery with { Payload = body };
            }
            // A stop says nothing about the body: the message stays on the stream, for another host.
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                Volatile.Write(ref _bodiesUnreadableSince, _timeProvider.GetTimestamp());
                SafeLog.Try((Logger: _logger, Error: ex, delivery.Subject, Role: _role), static state => state.Logger.LogWarning(
                    state.Error,
                    "The body of a message on subject {Subject} ({Role}) that the NATS client could not decode could not be read back from its stream. Such messages are dead-lettered without their bodies for the next minute.",
                    state.Subject,
                    state.Role));
            }
        }

        return delivery with
        {
            DecodeError = new InvalidDataException(
                delivery.DecodeError!.Message + " Its body could not be read back from the stream, so this copy " +
                (delivery.Payload.Length > 0 ? "has its header lines instead." : "is empty."))
        };
    }

    // Single choke point for handler execution so both ACK modes emit the consumer receive span.
    private async Task ExecuteHandlerAsync(NatsJobDelivery delivery, CancellationToken cancellationToken, bool inline)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.nats.receive",
            ActivityKind.Consumer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "nats");
        activity?.SetTag("asyncresponse.nats.role", _role.ToString());
        activity?.SetTag("asyncresponse.nats.ack_mode", _subscriberOptions.AckMode.ToString());
        activity?.SetTag("messaging.system", "nats");
        activity?.SetTag("messaging.destination.name", delivery.Subject);
        activity?.SetTag("messaging.nats.num_delivered", delivery.NumDelivered);

        if (delivery.Headers.TryGetValue(_options.CorrelationIdHeader, out var correlationId))
            AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        try
        {
            await _handler(delivery, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not DurableFlowInterruptedException
            && !(inline && ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            // The flow engine's host-stop hand-back and, on the inline path, a cancellation caused
            // by this subscriber's own stopping token are shutdowns, not failed receives (parity
            // with the other transports): no error span on every rolling deploy. On the early-ACK
            // background path the token is the drain budget: its cancel strands an already-ACKed
            // message, which is a failure (GooglePubSubMessageDispatcher parity).
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    private async Task HandleEarlyAckAsync(NatsJobDelivery delivery, StopBudget stop, CancellationToken cancellationToken)
    {
        // Accept into the background queue and ACK. If the queue is saturated, wait for a worker to
        // free a slot instead of NAKing: the wait blocks the consume loop, so the subscriber stops
        // pulling new messages until capacity frees rather than churning NAK/redeliver cycles.
        if (!_backgroundQueue!.Writer.TryWrite(delivery))
        {
            try
            {
                SafeLog.Try(() => _logger.LogDebug("Background queue full for {Role}; pausing the consume loop until capacity frees.", _role));

                // Wait for the slot, then re-check intake before taking it. Without the check a
                // delivery parked here when a worker sets HandBackSignalled would still be enqueued
                // and ACKed once a slot frees — the next flow wake-up for this stopping host to
                // hand back, a dead-letter copy where a live peer could run it. Hand it back
                // unstarted instead, with no delay, as the batch loop does with the rest of its
                // batch. Host stop (the worker's intake gate) wakes the wait at once rather than
                // when a slot frees: from then on nothing new is settled first.
                using var parked = _intakeGate is null
                    ? null
                    : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _intakeGate.HostStopping);
                do
                {
                    bool writable;
                    try
                    {
                        writable = await _backgroundQueue.Writer.WaitToWriteAsync(parked?.Token ?? cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && IntakeClosed)
                    {
                        writable = true; // the intake gate closed: hand it back below
                    }

                    if (!writable)
                        throw new ChannelClosedException();

                    if (IntakeClosed)
                    {
                        await NakQuietlyAsync(delivery, stop, cancellationToken, TimeSpan.Zero).ConfigureAwait(false);
                        return;
                    }
                }
                while (!_backgroundQueue.Writer.TryWrite(delivery));
            }
            catch (Exception ex) when (ex is OperationCanceledException or ChannelClosedException)
            {
                // Subscriber stopping or dispatcher disposing while parked: the delivery was never
                // enqueued or started, so NAK at once (like the intake-closed hand-back) so a live
                // peer takes it without waiting out RedeliveryDelay; if the NAK itself fails the
                // AckWait lapses to the same effect.
                SafeLog.Try(() => _logger.LogDebug("Background queue unavailable for {Role} during shutdown; NAKing message for redelivery.", _role));
                await NakQuietlyAsync(delivery, stop, cancellationToken, TimeSpan.Zero).ConfigureAwait(false);
                return;
            }
        }

        // The ACK sits outside the enqueue try/catch, and never NAKs or escapes: the delivery is
        // already owned by a background worker, so a NAK would redeliver a job that is being
        // executed, and a thrown ack failure would unwind the consume loop and rebuild the whole
        // subscriber. One that does not get through is only logged; at-least-once redelivery applies.
        try
        {
            await SettleAsync(delivery.AckAsync, "The ACK of a NATS message", delivery.Subject, stop, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => _logger.LogWarning(
                ex,
                "Failed to ACK NATS message on subject {Subject} ({Role}) after enqueueing it for background execution; it may be redelivered.",
                delivery.Subject,
                _role));
        }
    }

    private async Task BackgroundWorkerLoopAsync(CancellationToken cancellationToken)
    {
        // Token-less ReadAllAsync: on shutdown the queue is completed and fully drained, so every
        // already-ACKed delivery is either attempted or explicitly dead-lettered below — never
        // silently dropped.
        await foreach (var delivery in _backgroundQueue!.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            Interlocked.Increment(ref _running);
            try
            {
                // Once the drain budget has lapsed, STOP executing (DB/Redis/Pub-Sub parity). The
                // token below cannot stop the real handler — it is
                // `_ingress.HandleWorkerMessageAsync(payload)`, whose target takes no
                // CancellationToken — so without this check the loop would keep starting fresh work
                // beyond the host's shutdown budget, and every entry still queued at process exit
                // would vanish with no record (ACKed at enqueue, so JetStream never redelivers it).
                // Route the rest through the dead-letter/OnBackgroundFailure path.
                if (_backgroundCts!.IsCancellationRequested)
                {
                    await RouteUndrainedAsync(delivery, CancellationToken.None).ConfigureAwait(false);
                    continue;
                }

                await ExecuteHandlerAsync(delivery, cancellationToken, inline: false).ConfigureAwait(false);
            }
            catch (DurableFlowInterruptedException ex)
            {
                // The flow engine's host-stop hand-back, raised on ApplicationStopping — usually
                // before this dispatcher's drain has begun. Not a handler failure, so no Error log;
                // but the message was ACKed at enqueue and JetStream will never redeliver it, so
                // beyond the OnBackgroundFailure report a dead-letter copy under its own reason is
                // its only durable record (Redis dispatcher parity): a replay is safe, the run
                // resuming from its last checkpoint. The copy is written FIRST and the log says
                // whether it exists (Redis/Kafka/RabbitMQ parity): logged before the write, the
                // Warning would claim a copy that a failed write never made, and no Error would say
                // that the wake-up is lost. With dead-lettering disabled no copy is attempted (the
                // burial would only log it as dropped).
                await _handedBack.CancelAsync().ConfigureAwait(false);
                var copied = _options.DeadLetterEnabled
                    && await DeadLetterAsync(delivery, ex, CancellationToken.None, HandedBackAfterCommitReason, CopyRetryTime).ConfigureAwait(false);
                if (copied)
                {
                    SafeLog.Try(() => _logger.LogWarning(
                        "NATS background handler for already-ACKed message on subject {Subject} ({Role}) was handed back by the flow engine because the host is stopping; JetStream will not redeliver it. Dead-lettered a copy ({Reason}) and surfacing via OnBackgroundFailure.",
                        delivery.Subject,
                        _role,
                        HandedBackAfterCommitReason));
                }
                else
                {
                    // No copy exists: the wake-up is lost unless the report records it, so say so at Error.
                    var why = _options.DeadLetterEnabled ? "the dead-letter write failed" : "no dead-letter destination is configured";
                    SafeLog.Try(() => _logger.LogError(
                        "NATS background handler for already-ACKed message on subject {Subject} ({Role}) was handed back by the flow engine because the host is stopping; JetStream will not redeliver it, and {Why}, so the wake-up is lost unless OnBackgroundFailure records it (resume the flow explicitly).",
                        delivery.Subject,
                        _role,
                        why));
                }

                await InvokeBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (_backgroundCts!.IsCancellationRequested)
            {
                // The drain budget lapsed with this already-ACKed message still unprocessed:
                // JetStream will not redeliver it, so surface the drop through OnBackgroundFailure
                // instead of dead-lettering a never-run job as a handler failure.
                SafeLog.Try(() => _logger.LogWarning(
                    "NATS background handler for already-ACKed message on subject {Subject} ({Role}) was canceled during dispatcher shutdown; surfacing via OnBackgroundFailure.",
                    delivery.Subject,
                    _role));
                await InvokeBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                SafeLog.Try(() => _logger.LogError(ex, "Background handler failed for {Role} on subject {Subject} after early ACK.", _role, delivery.Subject));
                await DeadLetterAsync(delivery, ex, CancellationToken.None, retryFor: CopyRetryTime).ConfigureAwait(false);
                await InvokeBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _running);
            }
        }
    }

    /// <summary>
    /// Buries an already-ACKed entry the drain budget left unstarted, then reports it: JetStream
    /// will never redeliver it, so the dead-letter copy and the OnBackgroundFailure report are its
    /// only record. For a worker that came free after the drain lapsed; the dispose reserve buries
    /// everything first and reports afterwards, each report bounded (see <see cref="DisposeAsync"/>).
    /// </summary>
    private async Task RouteUndrainedAsync(NatsJobDelivery delivery, CancellationToken cancellationToken)
    {
        var lapsed = DrainLapsed();
        await BuryUndrainedAsync(delivery, lapsed, CopyRetryTime, cancellationToken).ConfigureAwait(false);
        await InvokeBackgroundFailureAsync(delivery, lapsed).ConfigureAwait(false);
    }

    private static OperationCanceledException DrainLapsed()
        => new("The ACK-after-enqueue drain budget lapsed before this already-ACKed message was handled.");

    /// <summary>
    /// Writes the dead-letter copy of an already-ACKed entry the drain budget left unstarted and
    /// returns whether one was written. The log claims a copy only when there is one: with
    /// dead-lettering disabled, or a burial that failed, the job is lost unless the
    /// OnBackgroundFailure report records it — which is said at Error.
    /// </summary>
    private async Task<bool> BuryUndrainedAsync(NatsJobDelivery delivery, Exception lapsed, TimeSpan retryFor, CancellationToken cancellationToken)
    {
        if (!_options.DeadLetterEnabled)
        {
            SafeLog.Try(() => _logger.LogError(
                "NATS background handler for already-ACKed message on subject {Subject} ({Role}) was not started: the drain budget had lapsed. JetStream will not redeliver it, and no dead-letter destination is configured, so the job is lost unless OnBackgroundFailure records it.",
                delivery.Subject,
                _role));
            return false;
        }

        var buried = !cancellationToken.IsCancellationRequested
            && await DeadLetterAsync(delivery, lapsed, cancellationToken, retryFor: retryFor).ConfigureAwait(false);
        if (buried)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "NATS background handler for already-ACKed message on subject {Subject} ({Role}) was not started: the drain budget had lapsed. Dead-lettered it; surfacing via OnBackgroundFailure.",
                delivery.Subject,
                _role));
        }
        else
        {
            SafeLog.Try(() => _logger.LogError(
                "NATS background handler for already-ACKed message on subject {Subject} ({Role}) was not started: the drain budget had lapsed, and its dead-letter copy could not be written. JetStream will not redeliver it, so the job is lost unless OnBackgroundFailure records it.",
                delivery.Subject,
                _role));
        }

        return buried;
    }

    private async Task HandleFailureAsync(NatsJobDelivery delivery, Exception exception, StopBudget stop, CancellationToken cancellationToken)
    {
        var maxAttempts = _subscriberOptions.MaxDeliveryAttempts;
        if (maxAttempts > 0 && delivery.NumDelivered >= maxAttempts)
        {
            SafeLog.Try(() => _logger.LogError(
                exception,
                "Message on subject {Subject} ({Role}) failed after {Attempts} attempts; dead-lettering.",
                delivery.Subject,
                _role,
                delivery.NumDelivered));

            if (await BuryAsync(delivery, exception, stop, cancellationToken).ConfigureAwait(false))
            {
                await TermQuietlyAsync(delivery, stop, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                SafeLog.Try(() => _logger.LogWarning(
                    exception,
                    "Dead-letter publish failed for subject {Subject} ({Role}); NAKing so the message can be retried.",
                    delivery.Subject,
                    _role));
                await NakQuietlyAsync(delivery, stop, cancellationToken).ConfigureAwait(false);
            }
        }
        else
        {
            SafeLog.Try(() => _logger.LogWarning(
                exception,
                "Message on subject {Subject} ({Role}) failed on attempt {Attempt}; NAKing for redelivery.",
                delivery.Subject,
                _role,
                delivery.NumDelivered));
            await NakQuietlyAsync(delivery, stop, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The time a stop has for settling one delivery, however many calls that takes. In early ACK all deliveries
    /// share it.
    /// </summary>
    private StopBudget NewStopBudget() => _sharedStopBudget ?? new StopBudget(_settlementTimeAtStop, _timeProvider);

    /// <summary>Trips when the subscriber stops, or before that when the host does.</summary>
    private CancellationTokenSource StopSignal(CancellationToken stopping)
        => CancellationTokenSource.CreateLinkedTokenSource(stopping, _intakeGate?.HostStopping ?? CancellationToken.None);

    /// <summary>
    /// Makes one settlement call, and repeats it while the connection does not take it: a job that is done must not
    /// run again over one lost write. That goes on for as long as an ack wait, while the heartbeat holds the
    /// message, and at a stop only while <paramref name="stop"/> lasts. Then the last failure is thrown.
    /// </summary>
    private Task SettleAsync(Func<ValueTask> settle, string what, string subject, StopBudget stop, CancellationToken stopping)
    {
        // On a healthy connection the call only hands the client a line to write, and is done at once.
        var first = settle();
        if (!first.IsCompletedSuccessfully)
            return RepeatAsync(first.AsTask(), settle, what, subject, stop, stopping);

        first.GetAwaiter().GetResult();
        return Task.CompletedTask;
    }

    private async Task RepeatAsync(Task? first, Func<ValueTask> settle, string what, string subject, StopBudget stop, CancellationToken stopping)
    {
        using var stopSignal = StopSignal(stopping);
        var stopped = stopSignal.Token;
        await SettlementRetry.RunAsync(
            () =>
            {
                var call = first ?? settle().AsTask();
                first = null;
                return stop.SettleAsync(new ValueTask(call), what, stopped).AsTask();
            },
            // A cancellation is the client's own here: it gives up a write that has waited too long for the connection.
            ex => (ex is OperationCanceledException || NatsTransportRetry.IsTransient(ex)) && !(stopped.IsCancellationRequested && stop.Remaining() == TimeSpan.Zero),
            budget: _options.AckWait,
            stopBudget: _settlementTimeAtStop,
            what,
            stopped,
            _timeProvider,
            (ex, failing) =>
            {
                if (!_stillFailing.TryPass())
                    return;

                SafeLog.Try(() => _logger.LogWarning(
                    ex,
                    "{Settlement} on subject {Subject} ({Role}) has been failing for {Failing}. It is tried again for as long as the server waits for it ({AckWait}).",
                    what,
                    subject,
                    _role,
                    failing,
                    _options.AckWait));
            }).ConfigureAwait(false);
    }

    /// <summary>
    /// NAKs with the configured redelivery delay (or <paramref name="delay"/>). One that does not get through is
    /// only logged: the redelivery then waits for the ack wait instead of the delay.
    /// </summary>
    private async Task NakQuietlyAsync(NatsJobDelivery delivery, StopBudget stop, CancellationToken stopping, TimeSpan? delay = null)
    {
        try
        {
            await SettleAsync(() => delivery.NakAsync(delay ?? _subscriberOptions.RedeliveryDelay), "The NAK of a NATS message", delivery.Subject, stop, stopping).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => _logger.LogWarning(
                ex,
                "Failed to NAK NATS message on subject {Subject} ({Role}); redelivery falls back to AckWait.",
                delivery.Subject,
                _role));
        }
    }

    /// <summary>
    /// Ends the deliveries of a message that has been buried. One that does not get through is only logged: the
    /// message then comes once more, and gets a second copy.
    /// </summary>
    private async Task TermQuietlyAsync(NatsJobDelivery delivery, StopBudget stop, CancellationToken stopping)
    {
        try
        {
            await SettleAsync(delivery.TermAsync, "The TERM of a NATS message", delivery.Subject, stop, stopping).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => _logger.LogWarning(
                ex,
                "Failed to TERM NATS message on subject {Subject} ({Role}) after dead-lettering; it may redeliver and be dead-lettered again.",
                delivery.Subject,
                _role));
        }
    }

    /// <summary>
    /// Hands messages that never started back to the server, with no redelivery delay, so that an idle host can
    /// take them at once. They would otherwise stay with this one for the rest of their ack wait, and it is
    /// usually stopping for a deploy. A failure is not worth more than a line: the ack wait lapses all the same.
    /// </summary>
    public async Task HandBackUnstartedAsync(IEnumerable<NatsJobDelivery> deliveries, CancellationToken stopping)
    {
        var stop = NewStopBudget();
        foreach (var delivery in deliveries)
        {
            try
            {
                await SettleAsync(() => delivery.NakAsync(TimeSpan.Zero), "The NAK of a NATS message", delivery.Subject, stop, stopping).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                SafeLog.Try(() => _logger.LogDebug(
                    ex,
                    "Failed to hand back an unstarted NATS message on subject {Subject} ({Role}); it redelivers when its AckWait lapses.",
                    delivery.Subject,
                    _role));
            }
        }
    }

    /// <summary>
    /// Buries a message JetStream still holds, and returns whether it is done with. A stop does not cancel that, but
    /// waits for it only while <paramref name="stop"/> lasts: the message then comes back, to a host that can bury it.
    /// </summary>
    private async Task<bool> BuryAsync(NatsJobDelivery delivery, Exception exception, StopBudget stop, CancellationToken stopping)
    {
        using var stopSignal = StopSignal(stopping);
        return await DeadLetterAsync(
            delivery,
            exception,
            CancellationToken.None,
            wait: copy => stop.SettleAsync(new ValueTask(copy), "Writing a dead-letter copy", stopSignal.Token)).ConfigureAwait(false);
    }

    /// <summary>
    /// Leads the <c>AR-DeadLetter-Reason</c> of an already-ACKed early-ACK message the flow engine
    /// handed back at host stop, so the copy can be told from a handler failure.
    /// </summary>
    internal const string HandedBackAfterCommitReason = "handed_back_after_commit";

    /// <summary>
    /// How long the dead-letter copy of an already-ACKed message is tried again. The copy is its only
    /// record, and a stream that has lost its leader refuses it at once, while an election takes up to
    /// about ten seconds. It holds a background worker for that long, so there is an end to it.
    /// </summary>
    private static readonly TimeSpan CopyRetryWindow = TimeSpan.FromSeconds(15);

    /// <summary>
    /// How long the next such copy is tried again: not at all after a whole window in vain, until one is
    /// written. Each further failing job would cost its worker those seconds, and the healthy jobs behind it.
    /// </summary>
    private TimeSpan CopyRetryTime => _copiesRefused ? TimeSpan.Zero : CopyRetryWindow;

    private const string MessageIdHeader = "Nats-Msg-Id";
    private const string ReasonHeader = "AR-DeadLetter-Reason";
    private const string SourceSubjectHeader = "AR-DeadLetter-Source-Subject";
    private const string RoleHeader = "AR-DeadLetter-Role";

    /// <summary>
    /// What a copy does without when it is too large, in this order. Its own headers make it larger
    /// than the message was, and a message may fill the server's limit to the last byte. Without them
    /// it is never larger.
    /// </summary>
    private static readonly string[][] ExpendableHeaders = [[ReasonHeader], [SourceSubjectHeader, RoleHeader], [MessageIdHeader]];

    /// <summary>
    /// The headers of a message for another publish of it, without every <c>Nats-*</c> one. Those are directives for the
    /// first publish and metadata of the server, and it would apply them again: with the same <c>Nats-Msg-Id</c> a copy
    /// inside the duplicate window is dropped, and <c>Nats-Expected-*</c>, <c>Nats-Rollup</c> or <c>Nats-TTL</c> of a
    /// producer make the stream refuse it.
    /// </summary>
    private static Dictionary<string, string> SendersHeaders(NatsJobDelivery delivery)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, value) in delivery.Headers)
        {
            if (!name.StartsWith("Nats-", StringComparison.OrdinalIgnoreCase))
                headers[name] = value;
        }

        return headers;
    }

    /// <summary>
    /// Writes a dead-letter copy and returns whether the message is done with. <paramref name="retryFor"/>
    /// is set for a message that is already ACKed, and says how long a refused copy is tried again.
    /// JetStream still holds any other message, and its next delivery repeats the burial; <paramref name="wait"/>
    /// then limits how long the copy is waited for.
    /// </summary>
    private async Task<bool> DeadLetterAsync(
        NatsJobDelivery delivery,
        Exception exception,
        CancellationToken cancellationToken,
        string? reasonCode = null,
        TimeSpan? retryFor = null,
        Func<Task, ValueTask>? wait = null)
    {
        if (!_options.DeadLetterEnabled)
        {
            SafeLog.Try(() => _logger.LogError(
                exception,
                "Message on subject {Subject} ({Role}) is unprocessable and dead-lettering is disabled; it will be dropped.",
                delivery.Subject,
                _role));
            return true;
        }

        var headers = SendersHeaders(delivery);

        // Capped (RabbitMQ/Kafka parity) so an arbitrarily long exception message does not cost a
        // large message its reason (see ExpendableHeaders); surrogate-aware (see
        // PortableText.TruncateWellFormed).
        // The Message getter is user code (a custom exception can throw or return null); a burial
        // must not depend on it, or the worker faults / the consume loop unwinds with no settlement.
        var message = SafeMessage(exception);
        var reason = reasonCode is null ? message : $"{reasonCode}: {message}";
        headers[ReasonHeader] = SanitizeHeaderValue(PortableText.TruncateWellFormed(reason, MaxDeadLetterReasonLength));
        headers[SourceSubjectHeader] = delivery.Subject;
        headers[RoleHeader] = _role.ToString();

        // One id for every attempt: a copy whose confirmation was lost is not stored twice. Not for a
        // message JetStream still holds, whose second burial may be a second message (see above).
        if (retryFor is not null)
            headers[MessageIdHeader] = Guid.NewGuid().ToString("N");

        try
        {
            var copy = WriteCopyAsync(delivery.Payload, headers, retryFor ?? TimeSpan.Zero, cancellationToken);
            await (wait?.Invoke(copy) ?? new ValueTask(copy)).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Not for a refusal of this copy alone (too large, say), which the next one may not meet.
            if (retryFor > TimeSpan.Zero && NatsTransportRetry.IsUnanswered(ex) && !cancellationToken.IsCancellationRequested)
                _copiesRefused = true;
            SafeLog.Try(() => _logger.LogError(ex, "Failed to dead-letter message from subject {Subject} ({Role}).", delivery.Subject, _role));
            return false;
        }

        _copiesRefused = false;

        // Logged after the outcome, outside the try: inside it a provider that throws would read as a failed burial.
        SafeLog.Try(() => _logger.LogInformation("Dead-lettered message from subject {Subject} ({Role}) to {DeadLetterSubject}.", delivery.Subject, _role, _schema.DeadLetterSubject));
        if (!headers.ContainsKey(ReasonHeader))
        {
            SafeLog.Try(() => _logger.LogWarning(
                exception,
                "The dead-letter copy of a message from subject {Subject} ({Role}) carries no reason, because with it the copy exceeds the size NATS accepts. The reason is this error.",
                delivery.Subject,
                _role));
        }

        return true;
    }

    /// <summary>
    /// Publishes the copy, without some of its own headers if it is too large with them, and tries it again
    /// while nobody answers, until <paramref name="retryFor"/> has passed since the first failure. (Not
    /// since the first attempt: an attempt made while the connection is down waits for it, and a server
    /// that has just come back is the one whose streams have no leader yet.) A refusal that will not pass
    /// ends it at once.
    /// </summary>
    private async Task WriteCopyAsync(string payload, Dictionary<string, string> headers, TimeSpan retryFor, CancellationToken cancellationToken)
    {
        long? failingSince = null;
        var givenUp = 0;
        var askedForTheStream = false;
        await AsyncResponseRetry.ExecuteAsync(
            async token =>
            {
                while (true)
                {
                    try
                    {
                        return await _jetStream.PublishAsync(_schema.DeadLetterSubject, payload, headers, token).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (givenUp < ExpendableHeaders.Length && NatsTransportRetry.IsTooLarge(ex))
                    {
                        foreach (var name in ExpendableHeaders[givenUp++])
                            headers.Remove(name);
                    }
                    catch (NatsJSPublishNoResponseException) when (retryFor > TimeSpan.Zero && !askedForTheStream)
                    {
                        // Nobody answers while a stream elects its leader, nor when there is no stream.
                        askedForTheStream = true;
                        if (await _jetStream.IsStreamMissingAsync(_schema.DeadLetterStream, token).ConfigureAwait(false))
                            throw new InvalidOperationException($"The NATS dead-letter stream '{_schema.DeadLetterStream}' does not exist.");
                        throw;
                    }
                }
            },
            ex =>
            {
                failingSince ??= _timeProvider.GetTimestamp();
                return NatsTransportRetry.IsUnanswered(ex) && _timeProvider.GetElapsedTime(failingSince.Value) < retryFor;
            },
            maxAttempts: int.MaxValue,
            _options.PublishRetryBaseDelay,
            _options.PublishRetryMaxDelay,
            cancellationToken,
            _timeProvider).ConfigureAwait(false);
    }

    private async Task InvokeBackgroundFailureAsync(NatsJobDelivery delivery, Exception exception)
    {
        if (_subscriberOptions.OnBackgroundFailure is null)
            return;

        try
        {
            delivery.Headers.TryGetValue(_options.CorrelationIdHeader, out var correlationId);
            var context = new NatsBackgroundFailureContext(delivery.Subject, _consumer, _role.ToString(), delivery.NumDelivered, correlationId, exception);
            await _subscriberOptions.OnBackgroundFailure(context).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => _logger.LogError(ex, "OnBackgroundFailure callback threw for {Role}.", _role));
        }
    }

    /// <summary>Longest <c>AR-DeadLetter-Reason</c> header value, in UTF-16 code units.</summary>
    internal const int MaxDeadLetterReasonLength = 512;

    private static string SafeMessage(Exception exception)
    {
        try
        {
            return exception.Message ?? exception.GetType().Name;
        }
        catch (Exception)
        {
            return exception.GetType().Name;
        }
    }

    private static string SanitizeHeaderValue(string value)
        => value.Replace('\r', ' ').Replace('\n', ' ');

    /// <summary>Releases resources held by this instance.</summary>
    public async ValueTask DisposeAsync()
    {
        if (_backgroundQueue is null)
            return;

        _backgroundQueue.Writer.TryComplete();

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded (DbTransportShared parity): most of it
        // lets queued and running handlers finish, and the rest is RESERVED for burying whatever
        // is still queued once it lapses. What the consume loop has spent on settlements since the stop
        // began comes out of the handlers' share.
        var routingReserve = TimeSpan.FromTicks(_subscriberOptions.BackgroundDrainTimeout.Ticks / 4);
        var drainBudget = _subscriberOptions.BackgroundDrainTimeout - routingReserve - (_settlementTimeAtStop - _sharedStopBudget!.Remaining());
        var workers = Task.WhenAll(_backgroundWorkers!);
        try
        {
            await workers.WaitAsync(drainBudget, _timeProvider).ConfigureAwait(false);
            _backgroundCts!.Dispose();
            return;
        }
        catch (TimeoutException)
        {
            await _backgroundCts!.CancelAsync().ConfigureAwait(false);

            // The running ones too: they were ACKed when they were queued, so a process that exits
            // before they finish loses them, and nothing else says so.
            var (running, queued) = (Volatile.Read(ref _running), _backgroundQueue.Reader.Count);
            if (_options.DeadLetterEnabled)
                SafeLog.Try(() => _logger.LogWarning("Background handlers for {Role} did not drain within {Timeout}: {Running} still running, {Queued} still queued. Dead-lettering the queued ones; an already-ACKed job that is running may be interrupted by host shutdown.", _role, drainBudget, running, queued));
            else
                SafeLog.Try(() => _logger.LogWarning("Background handlers for {Role} did not drain within {Timeout}: {Running} still running, {Queued} still queued. Reporting the queued ones through OnBackgroundFailure (dead-lettering is disabled); an already-ACKed job that is running may be interrupted by host shutdown.", _role, drainBudget, running, queued));
        }
        catch (Exception ex)
        {
            // WhenAll only completes once every worker has finished, so the source is safe to dispose here.
            SafeLog.Try(() => _logger.LogDebug(ex, "Background worker drain for {Role} ended with an error.", _role));
            _backgroundCts!.Dispose();
            return;
        }

        // Bury the queued entries HERE, not in the worker loop: an entry still queued when the
        // drain lapses means every worker is inside a handler (an idle one would have dequeued
        // it), and the handler takes no token. The workers' own drain-lapsed routing runs only
        // once some handler happens to finish, which can be after this method has returned and
        // the host has torn the connection down or exited: those already-ACKed jobs would vanish
        // with only a warning. A worker that does come free routes entries too; each is read
        // exactly once.
        //
        // EVERY entry is buried before ANY is reported: the report awaits the user's
        // OnBackgroundFailure, and awaited between burials with no bound, one slow callback (a
        // write to a database that is down) would hold this reserve — and DisposeAsync — past
        // BackgroundDrainTimeout, with the entries behind it neither buried nor counted.
        //
        // While copies are written they may take the whole reserve. While they are not, the reports are the
        // only record, and need their share of it: refused copies get the first half, all of them together,
        // however slowly they are refused, and then no further one is tried.
        using var reserve = new CancellationTokenSource(routingReserve, _timeProvider);
        using var refusals = new CancellationTokenSource(routingReserve / 2, _timeProvider);
        var reserveStarted = _timeProvider.GetTimestamp();
        var lapsed = DrainLapsed();
        var routed = new List<NatsJobDelivery>();
        var unburied = 0;
        var written = false;
        while (!reserve.IsCancellationRequested && _backgroundQueue.Reader.TryRead(out var undrained))
        {
            routed.Add(undrained);
            var retryFor = _copiesRefused ? TimeSpan.Zero : routingReserve / 2 - _timeProvider.GetElapsedTime(reserveStarted);
            written = await BuryUndrainedAsync(undrained, lapsed, retryFor, written ? reserve.Token : refusals.Token).ConfigureAwait(false);
            if (!written)
                unburied++;
        }

        await ReportUndrainedAsync(routed, lapsed, routingReserve, reserve.Token).ConfigureAwait(false);

        try
        {
            // What remains of the reserve lets a handler that honors the cancellation report it.
            await workers.WaitAsync(reserve.Token).ConfigureAwait(false);
            ReportLostUndrained(unburied, routingReserve);
            _backgroundCts.Dispose();
            return;
        }
        catch (OperationCanceledException) when (reserve.IsCancellationRequested)
        {
            ReportLostUndrained(unburied, routingReserve);
        }
        catch (Exception ex)
        {
            ReportLostUndrained(unburied, routingReserve);
            SafeLog.Try(() => _logger.LogDebug(ex, "Background worker drain for {Role} ended with an error.", _role));
            _backgroundCts.Dispose();
            return;
        }

        // The workers are still running and observe _backgroundCts.Token inside ReadAllAsync, so disposing
        // it now would throw ObjectDisposedException inside them. Dispose once they actually finish, off
        // the shutdown path, so the source is not leaked either.
        _ = workers.ContinueWith(
            _ => _backgroundCts.Dispose(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Reports the entries the dispose reserve routed through OnBackgroundFailure, each bounded by
    /// what remains of the reserve — and run on the thread pool, not on the stop path, where a
    /// callback that works synchronously or blocks could not be bounded at all. A callback that
    /// outlives the reserve is abandoned — it keeps running, and never faults
    /// (<see cref="InvokeBackgroundFailureAsync"/> logs its own failure) — and it and the reports
    /// behind it are counted in one Error.
    /// </summary>
    private async Task ReportUndrainedAsync(List<NatsJobDelivery> routed, Exception lapsed, TimeSpan routingReserve, CancellationToken reserve)
    {
        if (_subscriberOptions.OnBackgroundFailure is null)
            return;

        for (var i = 0; i < routed.Count; i++)
        {
            var delivery = routed[i];
            try
            {
                reserve.ThrowIfCancellationRequested();
                await Task.Run(() => InvokeBackgroundFailureAsync(delivery, lapsed), CancellationToken.None).WaitAsync(reserve).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (reserve.IsCancellationRequested)
            {
                var unreported = routed.Count - i;
                SafeLog.Try(() => _logger.LogError(
                    "{Count} OnBackgroundFailure report(s) for drain-lapsed NATS message(s) ({Role}) did not complete within the reserved {Reserve}; they were not awaited further (their dead-letter copies are unaffected).",
                    unreported,
                    _role,
                    routingReserve));
                return;
            }
        }
    }

    /// <summary>
    /// The loss line of the dispose reserve: every already-ACKed entry it did not bury — still
    /// queued when the reserve ran out, read with no dead-letter copy written (burial failed or
    /// dead-lettering is disabled), or still running — is gone at process exit, since JetStream will
    /// not redeliver it.
    /// </summary>
    private void ReportLostUndrained(int unburied, TimeSpan routingReserve)
    {
        var stillQueued = _backgroundQueue!.Reader.Count;
        var stillRunning = Volatile.Read(ref _running);
        if (stillQueued + unburied + stillRunning == 0)
            return;

        SafeLog.Try(() => _logger.LogError(
            "{Count} already-ACKed NATS message(s) for {Role} were neither finished nor dead-lettered by the end of the reserved {Reserve} ({Queued} still queued, {Unburied} with no dead-letter copy written, {Running} still running); they are lost at process exit (JetStream will not redeliver them) unless OnBackgroundFailure recorded them.",
            stillQueued + unburied + stillRunning,
            _role,
            routingReserve,
            stillQueued,
            unburied,
            stillRunning));
    }
}
