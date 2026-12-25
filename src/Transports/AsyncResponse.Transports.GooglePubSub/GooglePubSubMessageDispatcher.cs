using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.GooglePubSub;

internal enum GooglePubSubSubscriberRole
{
    Worker,
    ResponseIngress
}

internal abstract class GooglePubSubMessageDispatcher : IAsyncDisposable
{
    private readonly Func<PubsubMessage, CancellationToken, Task> _handler;
    private readonly GooglePubSubAsyncResponseOptions _transportOptions;
    private readonly GooglePubSubSubscriberOptions _subscriberOptions;
    private readonly string _subscriptionId;
    private readonly GooglePubSubSubscriberRole _role;
    private readonly TaskCompletionSource _clientStopping = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Runs the GooglePubSubMessageDispatcher operation.</summary>
    protected GooglePubSubMessageDispatcher(
        Func<PubsubMessage, CancellationToken, Task> handler,
        GooglePubSubAsyncResponseOptions transportOptions,
        GooglePubSubSubscriberOptions subscriberOptions,
        ILogger logger,
        string subscriptionId,
        GooglePubSubSubscriberRole role)
    {
        _handler = handler;
        _transportOptions = transportOptions;
        _subscriberOptions = subscriberOptions;
        Logger = logger;
        _subscriptionId = subscriptionId;
        _role = role;
    }

    protected ILogger Logger { get; }

    /// <summary>
    /// Creates the configured dispatcher. <paramref name="intakeGate"/> is the worker role's
    /// host-stop gate: from <c>ApplicationStopping</c> on, the early-ACK dispatcher holds every new
    /// delivery for the client stop instead of acknowledging it. <paramref name="clock"/> clocks the pauses
    /// of the ack-after-handler dispatcher. <paramref name="order"/> says when it is a response's turn.
    /// </summary>
    public static GooglePubSubMessageDispatcher Create(
        Func<PubsubMessage, CancellationToken, Task> handler,
        GooglePubSubAsyncResponseOptions transportOptions,
        GooglePubSubSubscriberOptions subscriberOptions,
        ILogger logger,
        string subscriptionId,
        GooglePubSubSubscriberRole role,
        WorkerIntakeGate? intakeGate = null,
        TimeProvider? clock = null,
        ResponseOrder? order = null)
    {
        ValidateOptions(transportOptions, subscriberOptions, role);

        return subscriberOptions.AckMode == GooglePubSubAckMode.AckAfterHandlerCompletes
            ? new AwaitingGooglePubSubMessageDispatcher(
                handler,
                transportOptions,
                subscriberOptions,
                logger,
                subscriptionId,
                role,
                clock,
                order)
            : new QueuedGooglePubSubMessageDispatcher(
                handler,
                transportOptions,
                subscriberOptions,
                logger,
                subscriptionId,
                role,
                intakeGate,
                order);
    }

    /// <summary>The option that holds the subscriber options of <paramref name="role"/>, by its name.</summary>
    internal static string OptionOf(GooglePubSubSubscriberRole role)
        => role is GooglePubSubSubscriberRole.Worker
            ? nameof(GooglePubSubAsyncResponseOptions.WorkerSubscriber)
            : nameof(GooglePubSubAsyncResponseOptions.ResponseSubscriber);

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateOptions(
        GooglePubSubAsyncResponseOptions transportOptions,
        GooglePubSubSubscriberOptions subscriberOptions,
        GooglePubSubSubscriberRole role)
    {
        var optionPath = $"{nameof(GooglePubSubAsyncResponseOptions)}.{OptionOf(role)}";

        GooglePubSubOptionsValidator.ValidateTimeouts(transportOptions);
        GooglePubSubOptionsValidator.ValidateStreamingPull(subscriberOptions, optionPath);

        if (!string.IsNullOrWhiteSpace(transportOptions.WorkerSubscriptionId)
            && !string.IsNullOrWhiteSpace(transportOptions.ResponseSubscriptionId)
            && StringComparer.Ordinal.Equals(transportOptions.WorkerSubscriptionId, transportOptions.ResponseSubscriptionId))
        {
            throw new InvalidOperationException(
                $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.WorkerSubscriptionId)} and " +
                $"{nameof(GooglePubSubAsyncResponseOptions.ResponseSubscriptionId)} must be distinct so worker and response subscribers do not consume each other's messages.");
        }

        if (!string.IsNullOrWhiteSpace(transportOptions.WorkerTopicId)
            && !string.IsNullOrWhiteSpace(transportOptions.ResponseTopicId)
            && StringComparer.Ordinal.Equals(transportOptions.WorkerTopicId, transportOptions.ResponseTopicId))
        {
            throw new InvalidOperationException(
                $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.WorkerTopicId)} and " +
                $"{nameof(GooglePubSubAsyncResponseOptions.ResponseTopicId)} must be distinct so worker jobs and responses do not share one topic.");
        }

        switch (subscriberOptions.AckMode)
        {
            case GooglePubSubAckMode.AckAfterHandlerCompletes:
                // The stop drains the in-flight handlers for at most BackgroundDrainTimeout,
                // clamped (not validated) to what the host budget leaves after the bounded client
                // stop (ShutdownTimeout). So ShutdownTimeout itself must fit: a value above the
                // host budget would have the host kill the process mid-stop.
                ShutdownBudgetValidator.Validate(
                    "Pub/Sub",
                    $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.HostShutdownTimeout)}",
                    transportOptions.HostShutdownTimeout,
                    ($"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.ShutdownTimeout)}", transportOptions.ShutdownTimeout));
                return;

            case GooglePubSubAckMode.AckAfterEnqueue:
                if (subscriberOptions.BackgroundWorkerCount <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(GooglePubSubSubscriberOptions.BackgroundWorkerCount)} must be explicitly configured " +
                        $"when {nameof(GooglePubSubSubscriberOptions.AckMode)} is {nameof(GooglePubSubAckMode.AckAfterEnqueue)}.");
                }

                if (subscriberOptions.BackgroundQueueCapacity <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(GooglePubSubSubscriberOptions.BackgroundQueueCapacity)} must be explicitly configured " +
                        $"when {nameof(GooglePubSubSubscriberOptions.AckMode)} is {nameof(GooglePubSubAckMode.AckAfterEnqueue)}.");
                }

                AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.BackgroundDrainTimeout, optionPath, nameof(GooglePubSubSubscriberOptions.BackgroundDrainTimeout));

                // Pub/Sub spends the background drain plus the bounded subscriber-client stop
                // (ShutdownTimeout) at shutdown; both must fit inside the host budget.
                // The worker and response subscribers are two hosted services that the host stops ONE
                // AFTER THE OTHER inside one budget, so with both roles in early ACK both stop paths are
                // summed. Each of them alone can fit while the second drain gets only what the first has
                // left, and it is then cut off with already-ACKed messages still queued, which Pub/Sub
                // cannot redeliver. An ack-after-handler sibling is not added: its wait yields to an
                // early-ACK one (GooglePubSubSubscriberService.ResolveInFlightDrainBudget).
                var shutdownPath = $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.ShutdownTimeout)}";
                var (other, otherPath) = role is GooglePubSubSubscriberRole.Worker
                    ? (transportOptions.ResponseSubscriber, $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.ResponseSubscriber)}")
                    : (transportOptions.WorkerSubscriber, $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.WorkerSubscriber)}");
                List<(string, TimeSpan)> components =
                [
                    ($"{optionPath}.{nameof(GooglePubSubSubscriberOptions.BackgroundDrainTimeout)}", subscriberOptions.BackgroundDrainTimeout),
                    (shutdownPath, transportOptions.ShutdownTimeout),
                ];
                if (other is { AckMode: GooglePubSubAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriberOptions))
                {
                    // Checked first, so the sum below only ever adds timer-backed values.
                    AsyncResponseChannelOptions.EnsureTimerBacked(other.BackgroundDrainTimeout, otherPath, nameof(GooglePubSubSubscriberOptions.BackgroundDrainTimeout));
                    components.Add(($"{otherPath}.{nameof(GooglePubSubSubscriberOptions.BackgroundDrainTimeout)}", other.BackgroundDrainTimeout));
                    components.Add(($"{shutdownPath} (other subscriber's client stop)", transportOptions.ShutdownTimeout));
                }

                ShutdownBudgetValidator.Validate(
                    "Pub/Sub",
                    $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.HostShutdownTimeout)}",
                    transportOptions.HostShutdownTimeout,
                    [.. components]);

                return;

            default:
                throw new InvalidOperationException(
                    $"{optionPath}.{nameof(GooglePubSubSubscriberOptions.AckMode)} has unsupported value '{subscriberOptions.AckMode}'.");
        }
    }

    /// <summary>Handles the delivered message.</summary>
    public abstract Task<SubscriberClient.Reply> HandleAsync(
        PubsubMessage message,
        CancellationToken subscriberCancellationToken);

    /// <summary>Releases resources held by this instance.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>
    /// Host stop, before the subscriber client is stopped: stops starting deliveries (each one
    /// arriving from now on is held, unstarted, until <see cref="ReleaseHeldDeliveries"/>) and
    /// waits up to <paramref name="budget"/> on <paramref name="clock"/> for the handlers already
    /// running. A no-op for the early-ACK dispatcher, whose handlers run off the SDK callback.
    /// </summary>
    public virtual Task DrainInFlightAsync(TimeSpan budget, TimeProvider clock) => Task.CompletedTask;

    /// <summary>Handlers running inside an SDK callback right now (for the stop's abandonment log).</summary>
    internal virtual int InFlightCount => 0;

    /// <summary>Counts the durable flows that wait in this process on the messages it holds; <c>null</c> where none can.</summary>
    public virtual Func<int>? CountWaitingFlows => null;

    /// <summary>
    /// Another client is about to hand over messages. All its places are free, whatever is still being worked on that an
    /// earlier one has handed over.
    /// </summary>
    public virtual void BeginClient()
    {
    }

    /// <summary>
    /// Hands back (Nack) every delivery held for the client stop — since
    /// <see cref="DrainInFlightAsync"/> began, handed back by the flow engine, or (early ACK) taken
    /// after the host stop began; called immediately before the subscriber client is stopped.
    /// </summary>
    public void ReleaseHeldDeliveries() => _clientStopping.TrySetResult();

    /// <summary>
    /// Waits until a response's turn has come. Returns the reply when there is nothing to be handled any more: for the same
    /// message once more that of its first delivery, or a NACK when <paramref name="noMoreStarts"/> has tripped. The client
    /// extends the deadline of a message that waits here, as it does for any other in hand.
    /// </summary>
    protected async ValueTask<SubscriberClient.Reply?> WaitForTurnAsync(
        ResponseOrder.Turn turn,
        CancellationToken noMoreStarts,
        CancellationToken subscriberCancellationToken)
    {
        if (!turn.HasCome)
        {
            using var over = CancellationTokenSource.CreateLinkedTokenSource(noMoreStarts, subscriberCancellationToken);
            if (!await turn.WaitAsync(over.Token).ConfigureAwait(false))
                return await HoldUntilClientStopAsync(subscriberCancellationToken).ConfigureAwait(false);
        }

        return turn.ReplyOfFirst;
    }

    /// <summary>
    /// Holds a delivery that must not start — it arrived during the stop's drain, the flow engine
    /// handed it back at host stop, or (early ACK) it arrived after the host stop began — until the
    /// client stop, then hands it back. The streaming pull runs until the client is stopped. A Nack
    /// returned at once would free its flow-control slot, and Pub/Sub would redeliver the message
    /// straight away, often to this same stream, for the whole stop window: a Nack storm that
    /// spends a DeadLetterPolicy's delivery attempts on healthy backlog and on the flow wake-ups
    /// handed over at the stop. Held, the delivery keeps its slot (the SDK keeps extending its
    /// lease), so the pull stalls once the slots are full, and the client stop's NackImmediately
    /// hands it back exactly once — one delivery attempt.
    /// </summary>
    protected async Task<SubscriberClient.Reply> HoldUntilClientStopAsync(CancellationToken subscriberCancellationToken)
    {
        try
        {
            await _clientStopping.Task.WaitAsync(subscriberCancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (subscriberCancellationToken.IsCancellationRequested)
        {
            // The SDK's own hard stop: hand it back now.
        }

        return SubscriberClient.Reply.Nack;
    }

    /// <summary>Runs the ExecuteHandlerAsync operation.</summary>
    protected async Task ExecuteHandlerAsync(
        PubsubMessage message,
        CancellationToken cancellationToken,
        bool logFailures = true)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.pubsub.receive",
            ActivityKind.Consumer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "google_pubsub");
        activity?.SetTag("asyncresponse.pubsub.role", _role.ToString());
        activity?.SetTag("asyncresponse.pubsub.ack_mode", _subscriberOptions.AckMode.ToString());
        activity?.SetTag("messaging.system", "gcp_pubsub");
        activity?.SetTag("messaging.destination.name", _subscriptionId);
        activity?.SetTag("messaging.message.id", message.MessageId);

        if (activity is not null && GooglePubSubCorrelationIdExtractor.ReadAttribute(message, _transportOptions) is { } correlationId)
            AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        try
        {
            await _handler(message, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is DurableFlowInterruptedException || (logFailures && (IsHostStop(ex, cancellationToken) || IsNotYet(ex))))
        {
            // The inline (ACK-after-handler) path hands the delivery back on a host stop, and the
            // flow engine's hand-back is not a failure on the early-ACK path either (its caller
            // warns and surfaces it): nothing failed, so no error log and no error span on every
            // rolling deploy. Nor has a job failed whose flow is alive on it (see IsNotYet).
            throw;
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            if (logFailures)
            {
                // An Error each time, because any attempt can be the last: no subscriber is told how many a DeadLetterPolicy allows.
                SafeLog.Try(
                    (Logger, ex, message.MessageId),
                    static state => state.Logger.LogError(
                        state.ex,
                        "Pub/Sub message handling failed for message {MessageId}. Pub/Sub delivers it again for as often as its subscription allows.",
                        state.MessageId));
            }

            throw;
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is the host stopping rather than a handler failure: a
    /// cancellation once the subscriber's own token has fired, or the durable-flow engine's
    /// <see cref="DurableFlowInterruptedException"/>, which it throws on <c>ApplicationStopping</c>
    /// — BEFORE any hosted service stops, so usually while the subscriber's token is still live.
    /// </summary>
    protected static bool IsHostStop(Exception exception, CancellationToken subscriberCancellationToken)
        => exception is OperationCanceledException
            && (subscriberCancellationToken.IsCancellationRequested || exception is DurableFlowInterruptedException);

    /// <summary>
    /// Whether <paramref name="exception"/> says that the flow this job wakes is alive on this very job, which Pub/Sub has
    /// delivered a second time: past <c>MaxTotalAckExtension</c> it does so whether or not the first handler still runs.
    /// </summary>
    protected static bool IsNotYet(Exception exception)
        => exception is DurableFlowLeaseContendedException { IsHeldByOwnJob: true };

    /// <summary>Whether the application wants to hear of a job that is lost after its ACK.</summary>
    protected bool ReportsBackgroundFailures => _subscriberOptions.OnBackgroundFailure is not null;

    /// <summary>
    /// Reports a lost job to <c>OnBackgroundFailure</c>. <c>true</c> when the callback ran to its end;
    /// <c>false</c> when none is set, or it threw (logged). Never throws.
    /// </summary>
    protected async ValueTask<bool> NotifyBackgroundFailureAsync(
        PubsubMessage message,
        Exception exception,
        string subscriptionId,
        GooglePubSubSubscriberRole role)
    {
        var callback = _subscriberOptions.OnBackgroundFailure;
        if (callback is null)
            return false;

        try
        {
            await callback(new GooglePubSubBackgroundFailureContext(
                subscriptionId,
                role.ToString(),
                message,
                exception)).ConfigureAwait(false);
            return true;
        }
        catch (Exception callbackException)
        {
            SafeLog.Try(
                (Logger, callbackException, message.MessageId, subscriptionId),
                static state => state.Logger.LogError(
                    state.callbackException,
                    "Pub/Sub background failure callback failed for already-ACKed message {MessageId} on {SubscriptionId}.",
                    state.MessageId,
                    state.subscriptionId));
            return false;
        }
    }
}

internal sealed class AwaitingGooglePubSubMessageDispatcher(
    Func<PubsubMessage, CancellationToken, Task> handler,
    GooglePubSubAsyncResponseOptions transportOptions,
    GooglePubSubSubscriberOptions subscriberOptions,
    ILogger logger,
    string subscriptionId,
    GooglePubSubSubscriberRole role,
    TimeProvider? clock = null,
    ResponseOrder? order = null)
    : GooglePubSubMessageDispatcher(handler, transportOptions, subscriberOptions, logger, subscriptionId, role)
{
    /// <summary>
    /// The longest pause between two looks at a flow that is alive already. A look asks the store every two seconds,
    /// for up to 20, so it is not repeated at once. For as long the flow can wait when its process has died.
    /// </summary>
    internal static readonly TimeSpan BetweenLooks = TimeSpan.FromMinutes(5);

    /// <summary>
    /// For how long one delivery is kept like that. The client extends its deadline for <c>MaxTotalAckExtension</c>, and
    /// the last look needs a part of it.
    /// </summary>
    private readonly TimeSpan _looksFor = subscriberOptions.MaxTotalAckExtension * 0.75;

    /// <summary>
    /// The age at which the wake-up of a waiting flow is to be replaced by a fresh one. Pub/Sub drops a message at the end
    /// of the subscription's retention, whoever holds it. Nothing tells a subscriber how long that is: 7 days, unless
    /// somebody has set it. A day leaves room for a shorter one, and for a message that has waited in the queue before; a
    /// fresh message a day costs nothing.
    /// </summary>
    private static readonly TimeSpan MessageLife = TimeSpan.FromDays(1);

    /// <summary>Ends every pause in here. Never disposed: without a timer it holds nothing to release.</summary>
    private readonly CancellationTokenSource _noMorePauses = new();

    private readonly TimeProvider _clock = clock ?? TimeProvider.System;
    private readonly bool _isWorker = role is GooglePubSubSubscriberRole.Worker;
    private readonly TimeSpan _redeliveryDelay = subscriberOptions.RedeliveryDelay;
    private readonly DeliveriesInHand _inHand = new(logger, subscriptionId, role, subscriberOptions, clock ?? TimeProvider.System);

    private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _inFlight;
    private int _stopping;

    /// <inheritdoc />
    internal override int InFlightCount => Volatile.Read(ref _inFlight);

    /// <inheritdoc />
    public override Func<int>? CountWaitingFlows => _isWorker ? _inHand.CountWaiting : null;

    /// <inheritdoc />
    public override void BeginClient() => _inHand.BeginClient();

    /// <summary>Handles the delivered message.</summary>
    public override async Task<SubscriberClient.Reply> HandleAsync(
        PubsubMessage message,
        CancellationToken subscriberCancellationToken)
    {
        var turn = order?.Begin(message);
        var slot = CreateSlot(message, turn);
        var size = DeliveriesInHand.SizeOf(message);
        var client = _inHand.Add(size, slot);
        var reply = SubscriberClient.Reply.Nack;
        try
        {
            if (turn is not null && await WaitForTurnAsync(turn, _noMorePauses.Token, subscriberCancellationToken).ConfigureAwait(false) is { } settled)
                return reply = settled;

            return reply = await HandleInHandAsync(message, slot, turn, subscriberCancellationToken).ConfigureAwait(false);
        }
        finally
        {
            turn?.End(reply);
            _inHand.Remove(client, size, slot);
        }
    }

    /// <summary>
    /// What the flow engine, or a recovery callback that waits, is to know of the delivery. As a place among others the slot
    /// has no meaning here, where the client decides how many deliveries run at once.
    /// </summary>
    private DeliverySlot CreateSlot(PubsubMessage message, ResponseOrder.Turn? turn)
    {
        var places = new DeliverySlots(places: 1, waitingLimit: 1);
        if (!_isWorker)
            return new DeliverySlot(places) { LetsNextOfKeyRun = turn is null ? null : turn.LetNextRun };

        // Pub/Sub counts deliveries only where a DeadLetterPolicy limits them, tells the count only then, and lets nobody
        // set it back: a flow would lose one for every crash of a process it only waits in. Told so, the engine lets the
        // flow wait under a fresh message. Also one that is alive, whose first delivery is
        // past MaxTotalAckExtension: nothing takes the message back, and each time it comes again counts.
        var isRedelivery = message.GetDeliveryAttempt() > 1;
        return new DeliverySlot(places)
        {
            IsRedelivery = isRedelivery,
            EarlierHoldIsGone = isRedelivery,
            MessageEndsUtc = message.PublishTime is { } published ? published.ToDateTime() + MessageLife : null
        };
    }

    private async Task<SubscriberClient.Reply> HandleInHandAsync(
        PubsubMessage message,
        DeliverySlot slot,
        ResponseOrder.Turn? turn,
        CancellationToken subscriberCancellationToken)
    {
        // Counted BEFORE the stop flag is read (and the stop sets its flag with a full fence
        // before reading the count), so a delivery either sees the stop or is waited for.
        Interlocked.Increment(ref _inFlight);
        if (Volatile.Read(ref _stopping) != 0)
        {
            // The host is stopping: start nothing the stop budget cannot cover — and do not count
            // this delivery as running, so the drain never waits for it.
            LeaveInFlight();
            return await HoldUntilClientStopAsync(subscriberCancellationToken).ConfigureAwait(false);
        }

        DeliverySlot.SetCurrent(slot);
        await DeliverySlot.TakeTurnAsync().ConfigureAwait(false);

        var arrived = _clock.GetTimestamp();
        var failed = false;
        try
        {
            TimeSpan left;
            do
            {
                try
                {
                    await ExecuteHandlerAsync(message, subscriberCancellationToken).ConfigureAwait(false);
                    return SubscriberClient.Reply.Ack;
                }
                catch (Exception ex) when (IsNotYet(ex) && (left = _looksFor - _clock.GetElapsedTime(arrived)) > TimeSpan.Zero)
                {
                    // The flow has waited for longer than the client extends a deadline, and this second delivery
                    // is what wakes it up from now on. A Nack would bring it straight back, for as long as
                    // the flow waits, and each time one attempt closer to a DeadLetterPolicy's limit. So it is
                    // kept as the first one was, and looked at again now and then: the flow may have ended,
                    // or its process have died.
                    SafeLog.Try(
                        (Logger, message.MessageId),
                        static state => state.Logger.LogDebug(
                            "Pub/Sub message {MessageId} is the wake-up of a durable flow that is alive on it already; it is kept, and looked at again.",
                            state.MessageId));
                }
            }
            while (await PauseAsync(left < BetweenLooks ? left : BetweenLooks, subscriberCancellationToken).ConfigureAwait(false));

            // The stop has begun meanwhile: held below, like a delivery that arrives during the drain.
        }
        catch (Exception ex) when (IsHostStop(ex, subscriberCancellationToken))
        {
            // Host shutdown, not a handler failure. Pub/Sub's handler contract offers no
            // "leave unsettled": the only redelivery primitive is Nack (an expired ack
            // deadline counts a delivery attempt exactly the same), so Nack is returned here
            // too — but through this explicit branch so shutdown cancellation is never
            // mistaken for (or later routed through) a failure policy.
            if (subscriberCancellationToken.IsCancellationRequested)
                return SubscriberClient.Reply.Nack;

            // The flow engine saw the host stop (ApplicationStopping) before this subscriber's
            // stop, while the pull is still live: a Nack now is redelivered at once, often to
            // this same stream, interrupted again — a Nack loop spending a DeadLetterPolicy's
            // attempts until the stop begins. Held below instead, like a delivery arriving during
            // the drain (ASB/SQS stop-receiving parity). Falls through once out of the in-flight
            // count, so the drain never waits for it.
        }
        catch (Exception ex)
        {
            // A flow that is still alive after the last look has not failed. The next delivery looks again for as long.
            if (IsNotYet(ex))
                return SubscriberClient.Reply.Nack;

            failed = true;
        }
        finally
        {
            // A failed one comes back behind the others anyway, so they need not wait for its delay as well.
            turn?.LetNextRun();
            LeaveInFlight();
        }

        // Without a RetryPolicy Pub/Sub delivers a NACKed message again within milliseconds, and a dependency that is away
        // for a second would take it through all the attempts of a DeadLetterPolicy. A stop does not wait for the pause:
        // the message is held then like one that arrives during the drain.
        if (failed && (_redeliveryDelay == TimeSpan.Zero || await PauseAsync(_redeliveryDelay, subscriberCancellationToken).ConfigureAwait(false)))
            return SubscriberClient.Reply.Nack;

        return await HoldUntilClientStopAsync(subscriberCancellationToken).ConfigureAwait(false);
    }

    private void LeaveInFlight()
    {
        if (Interlocked.Decrement(ref _inFlight) == 0 && Volatile.Read(ref _stopping) != 0)
            _drained.TrySetResult();
    }

    /// <summary><c>false</c> when the pause has ended early, because the subscriber stops or its client is gone.</summary>
    private async Task<bool> PauseAsync(TimeSpan pause, CancellationToken subscriberCancellationToken)
    {
        using var over = CancellationTokenSource.CreateLinkedTokenSource(_noMorePauses.Token, subscriberCancellationToken);
        await Task.Delay(pause, _clock, over.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return !over.IsCancellationRequested;
    }

    /// <summary>
    /// Waits, before the client is stopped, for the handlers already running. The SDK's stop hands
    /// every message still in leasing back at once: any stop timeout under its 30-second hard-stop
    /// window skips WaitForProcessing. Without this wait every job in flight would run twice on
    /// every rolling deploy: its ack deadline would not be extended any more, a peer would get it
    /// mid-run, and its eventual Ack would be dropped. Draining first keeps each running handler's
    /// lease and lets its Ack reach the client's ack queue before the stop.
    /// </summary>
    public override async Task DrainInFlightAsync(TimeSpan budget, TimeProvider clock)
    {
        Interlocked.Exchange(ref _stopping, 1);
        _noMorePauses.Cancel();
        _inHand.StopLooking();
        var inFlight = Volatile.Read(ref _inFlight);
        if (inFlight == 0)
            _drained.TrySetResult();

        SafeLog.Try(
            (Logger, budget, inFlight),
            static state => state.Logger.LogInformation(
                "Pub/Sub subscriber is stopping: holding new deliveries for the client stop and waiting up to {Budget} for {InFlight} running handler(s) before stopping the client.",
                state.budget,
                state.inFlight));
        try
        {
            await _drained.Task.WaitAsync(budget, clock).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            SafeLog.Try(
                (Logger, budget),
                static state => state.Logger.LogWarning(
                    "Pub/Sub handlers still running on stop did not finish within {Budget} (BackgroundDrainTimeout, shortened to what the host shutdown budget leaves); stopping the subscriber client hands their messages back for redelivery.",
                    state.budget));
        }
    }

    /// <summary>Releases anything still held, should the client stop never have been reached.</summary>
    public override ValueTask DisposeAsync()
    {
        _noMorePauses.Cancel();
        _inHand.StopLooking();
        ReleaseHeldDeliveries();
        return ValueTask.CompletedTask;
    }
}

internal sealed class QueuedGooglePubSubMessageDispatcher : GooglePubSubMessageDispatcher
{
    private readonly Channel<PubsubMessage> _queue;
    private readonly Task[] _workers;
    private readonly CancellationTokenSource _drainCancellation = new();
    private readonly TimeSpan _drainTimeout;
    private readonly string _subscriptionId;
    private readonly GooglePubSubSubscriberRole _role;
    private readonly WorkerIntakeGate? _intakeGate;
    private readonly ResponseOrder? _order;
    private int _pendingCount;
    private int _runningCount;
    private int _disposeStarted;
    private int _intakeClosedLogged;

    /// <summary>Runs the QueuedGooglePubSubMessageDispatcher operation.</summary>
    public QueuedGooglePubSubMessageDispatcher(
        Func<PubsubMessage, CancellationToken, Task> handler,
        GooglePubSubAsyncResponseOptions transportOptions,
        GooglePubSubSubscriberOptions subscriberOptions,
        ILogger logger,
        string subscriptionId,
        GooglePubSubSubscriberRole role,
        WorkerIntakeGate? intakeGate = null,
        ResponseOrder? order = null)
        : base(handler, transportOptions, subscriberOptions, logger, subscriptionId, role)
    {
        _order = order;
        _drainTimeout = subscriberOptions.BackgroundDrainTimeout;
        _subscriptionId = subscriptionId;
        _role = role;
        _intakeGate = intakeGate;
        _queue = Channel.CreateBounded<PubsubMessage>(new BoundedChannelOptions(subscriberOptions.BackgroundQueueCapacity)
        {
            AllowSynchronousContinuations = false,
            // Wait powers the queue-full backpressure path in HandleAsync: WriteAsync parks the
            // subscriber callback until a worker frees a slot instead of dropping or NACKing.
            FullMode = BoundedChannelFullMode.Wait,
            // Never single-reader: once the drain budget lapses, DisposeAsync reads the queue
            // alongside the workers to surface what is still queued.
            SingleReader = false,
            SingleWriter = false
        });

        _workers = Enumerable.Range(0, subscriberOptions.BackgroundWorkerCount)
            .Select(workerIndex => Task.Run(() => RunWorkerAsync(workerIndex)))
            .ToArray();

        // Guarded: the workers are already running, so a throwing provider must not abort
        // construction and leak them (SQS/RabbitMQ parity) — nor fault the subscriber at startup.
        SafeLog.Try(() => Logger.LogInformation(
            "Created Pub/Sub ACK-after-enqueue dispatcher for {SubscriptionId} with {WorkerCount} worker(s), queue capacity {QueueCapacity}, drain timeout {DrainTimeout}.",
            _subscriptionId,
            subscriberOptions.BackgroundWorkerCount,
            subscriberOptions.BackgroundQueueCapacity,
            _drainTimeout));
    }

    internal int PendingCount => Volatile.Read(ref _pendingCount);
    internal int RunningCount => Volatile.Read(ref _runningCount);

    /// <summary>Handles the delivered message.</summary>
    public override async Task<SubscriberClient.Reply> HandleAsync(
        PubsubMessage message,
        CancellationToken subscriberCancellationToken)
    {
        // Responses to one id get into the queue in their order.
        if (_order?.Begin(message) is not { } turn)
            return await EnqueueAsync(message, subscriberCancellationToken).ConfigureAwait(false);

        var reply = SubscriberClient.Reply.Nack;
        try
        {
            return reply = await WaitForTurnAsync(turn, CancellationToken.None, subscriberCancellationToken).ConfigureAwait(false)
                ?? await EnqueueAsync(message, subscriberCancellationToken).ConfigureAwait(false);
        }
        finally
        {
            turn.End(reply);
        }
    }

    private async Task<SubscriberClient.Reply> EnqueueAsync(
        PubsubMessage message,
        CancellationToken subscriberCancellationToken)
    {
        // Host stop has begun (ApplicationStopping) and this is the worker: acknowledging now would
        // settle a delivery this stopping host may no longer run — among them the flow wake-ups the
        // engine's hand-overs had just published for a live replica, which reach their first timer
        // here, are handed back, and (ACKed) are lost. The streaming pull cannot stop short of the
        // client stop, so hold the delivery unstarted and hand it back then instead.
        if (_intakeGate?.IsClosed == true)
            return await HoldForHostStopAsync(message, subscriberCancellationToken).ConfigureAwait(false);

        try
        {
            Interlocked.Increment(ref _pendingCount);
            if (_queue.Writer.TryWrite(message))
            {
                // Enqueued: from here the reply is Ack whatever the log does — a throwing logger
                // reaching the catch below would NACK a message a worker is already running.
                SafeLog.Try(
                    (Logger, message.MessageId, _subscriptionId, PendingCount, RunningCount),
                    static state => state.Logger.LogDebug(
                        "Enqueued Pub/Sub message {MessageId} for background handling on {SubscriptionId}. Pending={PendingCount}, Running={RunningCount}.",
                        state.MessageId,
                        state._subscriptionId,
                        state.PendingCount,
                        state.RunningCount));
                return SubscriberClient.Reply.Ack;
            }

            // Queue full: apply backpressure instead of NACKing. A NACK burns one delivery attempt of
            // a DeadLetterPolicy configured on the subscription, so a saturated worker pool would
            // dead-letter healthy, never-executed messages. The streaming pull is flow-control-bounded
            // to the queue capacity, so at most capacity callbacks wait here; the await completes as
            // soon as a background worker frees a slot.
            SafeLog.Try(
                (Logger, _subscriptionId, message.MessageId, PendingCount, RunningCount),
                static state => state.Logger.LogDebug(
                    "Pub/Sub background queue is full for {SubscriptionId}; waiting for capacity before ACKing message {MessageId}. Pending={PendingCount}, Running={RunningCount}.",
                    state._subscriptionId,
                    state.MessageId,
                    state.PendingCount,
                    state.RunningCount));
            // The wait also ends when the host stop begins (the intake gate), so a delivery parked
            // here is never acknowledged after it: capacity freed by the drain would otherwise
            // enqueue — and settle — it then.
            using var intake = _intakeGate is { } gate
                ? CancellationTokenSource.CreateLinkedTokenSource(subscriberCancellationToken, gate.HostStopping)
                : null;
            await _queue.Writer.WriteAsync(message, intake?.Token ?? subscriberCancellationToken).ConfigureAwait(false);
            return SubscriberClient.Reply.Ack;
        }
        catch (OperationCanceledException) when (!subscriberCancellationToken.IsCancellationRequested && _intakeGate?.IsClosed == true)
        {
            // The host stop began while this delivery waited for capacity: never written, so hold it.
            Interlocked.Decrement(ref _pendingCount);
            return await HoldForHostStopAsync(message, subscriberCancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Cancellation (subscriber stopping) or a completed channel (dispatcher disposing):
            // NACK so Pub/Sub redelivers the message to the next subscriber instance.
            Interlocked.Decrement(ref _pendingCount);
            if (ex is OperationCanceledException or ChannelClosedException)
            {
                SafeLog.Try(
                    (Logger, message.MessageId, _subscriptionId),
                    static state => state.Logger.LogDebug(
                        "Pub/Sub message {MessageId} for {SubscriptionId} could not be enqueued during shutdown; returning NACK.",
                        state.MessageId,
                        state._subscriptionId));
            }
            else
            {
                SafeLog.Try(
                    (Logger, ex, message.MessageId, _subscriptionId),
                    static state => state.Logger.LogError(state.ex, "Failed to enqueue Pub/Sub message {MessageId} for {SubscriptionId}; returning NACK.", state.MessageId, state._subscriptionId));
            }

            return SubscriberClient.Reply.Nack;
        }
    }

    /// <summary>
    /// Holds a delivery taken after the host stop began, unstarted and unacknowledged, until the
    /// client stop hands it back (one delivery attempt; see <see cref="GooglePubSubMessageDispatcher.HoldUntilClientStopAsync"/>).
    /// </summary>
    private Task<SubscriberClient.Reply> HoldForHostStopAsync(PubsubMessage message, CancellationToken subscriberCancellationToken)
    {
        if (Interlocked.Exchange(ref _intakeClosedLogged, 1) == 0)
        {
            SafeLog.Try(
                (Logger, _role, _subscriptionId),
                static state => state.Logger.LogInformation(
                    "Pub/Sub {Role} subscriber for {SubscriptionId} stops taking deliveries: the host is stopping. Deliveries arriving from now on are held unstarted and handed back when the subscriber client stops.",
                    state._role,
                    state._subscriptionId));
        }

        SafeLog.Try(
            (Logger, message.MessageId, _subscriptionId),
            static state => state.Logger.LogDebug(
                "Holding Pub/Sub message {MessageId} for {SubscriptionId} unstarted until the subscriber client stops: the host is stopping.",
                state.MessageId,
                state._subscriptionId));
        return HoldUntilClientStopAsync(subscriberCancellationToken);
    }

    /// <summary>Releases resources held by this instance.</summary>
    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStarted, 1) != 0)
            return;

        // Anything still held for a client stop that was never reached is handed back now.
        ReleaseHeldDeliveries();

        _queue.Writer.TryComplete();
        SafeLog.Try(
            (Logger, _subscriptionId, PendingCount, RunningCount),
            static state => state.Logger.LogInformation(
                "Draining Pub/Sub ACK-after-enqueue dispatcher for {SubscriptionId}. Pending={PendingCount}, Running={RunningCount}.",
                state._subscriptionId,
                state.PendingCount,
                state.RunningCount));

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded (database-transport parity): most of it
        // lets queued and running handlers finish, and the last quarter is RESERVED for surfacing
        // whatever is still queued once that lapses.
        var surfacingReserve = TimeSpan.FromTicks(_drainTimeout.Ticks / 4);
        try
        {
            await Task.WhenAll(_workers).WaitAsync(_drainTimeout - surfacingReserve).ConfigureAwait(false);
            _drainCancellation.Dispose();
            SafeLog.Try(
                (Logger, _subscriptionId, PendingCount, RunningCount),
                static state => state.Logger.LogInformation(
                    "Drained Pub/Sub ACK-after-enqueue dispatcher for {SubscriptionId}. Pending={PendingCount}, Running={RunningCount}.",
                    state._subscriptionId,
                    state.PendingCount,
                    state.RunningCount));
        }
        catch (TimeoutException ex)
        {
            _drainCancellation.Cancel();
            SafeLog.Try(
                (Logger, ex, _subscriptionId, PendingCount, RunningCount),
                static state => state.Logger.LogWarning(
                    state.ex,
                    "Timed out while draining Pub/Sub ACK-after-enqueue dispatcher for {SubscriptionId}. Pending={PendingCount}, Running={RunningCount}. Already ACKed work may be interrupted by host shutdown.",
                    state._subscriptionId,
                    state.PendingCount,
                    state.RunningCount));

            // A worker reports a lapsed entry only once it comes free. With every worker still inside a
            // handler that ignores the token, none does before this returns and the process ends, so the
            // dispose reports what is still queued itself.
            await SurfaceUndrainedAsync(surfacingReserve).ConfigureAwait(false);

            // The workers are still running and read _drainCancellation.Token each loop, so disposing
            // it now would throw ObjectDisposedException inside them. Dispose once they actually finish,
            // off the shutdown path, so the source is not leaked either.
            _ = Task.WhenAll(_workers).ContinueWith(
                _ => _drainCancellation.Dispose(),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
        catch (Exception ex)
        {
            // A worker faulted outside its own handler guard (DB/NATS dispatcher parity). WhenAll
            // only completes once every worker has finished, so the source is safe to dispose here
            // — and the fault must not escape DisposeAsync and mask the real shutdown path.
            _drainCancellation.Dispose();
            SafeLog.Try(
                (Logger, ex, _subscriptionId),
                static state => state.Logger.LogDebug(state.ex, "Pub/Sub ACK-after-enqueue dispatcher drain for {SubscriptionId} ended with an error.", state._subscriptionId));
        }
    }

    /// <summary>
    /// Reports every entry still queued after the drain budget lapsed through <c>OnBackgroundFailure</c>,
    /// and logs the loss at Error with its count. Waits for the reports for as long as
    /// <paramref name="reserve"/> lasts (<see cref="UndrainedReports"/>).
    /// </summary>
    private async Task SurfaceUndrainedAsync(TimeSpan reserve)
    {
        // All of them before the first report: a worker that comes free would take its turn with the rest.
        var undrained = new List<PubsubMessage>();
        while (_queue.Reader.TryRead(out var message))
        {
            Interlocked.Decrement(ref _pendingCount);
            undrained.Add(message);
        }

        if (undrained.Count == 0)
            return;

        var finished = await UndrainedReports.RunAsync(undrained, message => SurfaceLapsedAsync(message).AsTask(), reserve).ConfigureAwait(false);
        SafeLog.Try(
            (Logger, _subscriptionId, undrained.Count, finished, reserve, Reports: ReportsBackgroundFailures),
            static state =>
            {
                if (state.Reports)
                {
                    state.Logger.LogError(
                        "The Pub/Sub ACK-after-enqueue drain budget for {SubscriptionId} lapsed with {Count} already-ACKed message(s) never handled — Pub/Sub cannot redeliver them. Each goes to OnBackgroundFailure: {Finished} of the reports had finished within the reserved {Reserve}, and the end of the process cuts off the others.",
                        state._subscriptionId,
                        state.Count,
                        state.finished,
                        state.reserve);
                }
                else
                {
                    state.Logger.LogError(
                        "The Pub/Sub ACK-after-enqueue drain budget for {SubscriptionId} lapsed with {Count} already-ACKed message(s) never handled — Pub/Sub cannot redeliver them. OnBackgroundFailure is not set, so they are lost; the warnings before this one name them.",
                        state._subscriptionId,
                        state.Count);
                }
            });
    }

    private ValueTask<bool> SurfaceLapsedAsync(PubsubMessage message)
    {
        SafeLog.Try(
            (Logger, message.MessageId, _subscriptionId),
            static state => state.Logger.LogWarning(
                "Pub/Sub background handler for already-ACKed message {MessageId} on {SubscriptionId} was not started: the drain budget had lapsed.",
                state.MessageId,
                state._subscriptionId));

        return NotifyBackgroundFailureAsync(
            message,
            new OperationCanceledException(
                "The ACK-after-enqueue drain budget lapsed before this already-ACKed message was handled."),
            _subscriptionId,
            _role);
    }

    private async Task RunWorkerAsync(int workerIndex)
    {
        await foreach (var message in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            Interlocked.Decrement(ref _pendingCount);
            Interlocked.Increment(ref _runningCount);

            // Once the drain budget has lapsed, STOP executing. The token below cannot stop the
            // real handler: it is the ingress, whose target takes no CancellationToken. Past the
            // budget the loop would go on starting jobs that the end of the process cuts off, and
            // every message still queued by then would vanish with no record (they were ACKed at
            // enqueue, so Pub/Sub will not redeliver them). Route them through OnBackgroundFailure
            // instead of losing them.
            if (_drainCancellation.IsCancellationRequested)
            {
                await SurfaceLapsedAsync(message).ConfigureAwait(false);
                Interlocked.Decrement(ref _runningCount);
                continue;
            }

            try
            {
                SafeLog.Try(
                    (Logger, workerIndex, message.MessageId, _subscriptionId, PendingCount, RunningCount),
                    static state => state.Logger.LogDebug(
                        "Pub/Sub background worker {WorkerIndex} handling message {MessageId} for {SubscriptionId}. Pending={PendingCount}, Running={RunningCount}.",
                        state.workerIndex,
                        state.MessageId,
                        state._subscriptionId,
                        state.PendingCount,
                        state.RunningCount));
                await ExecuteHandlerAsync(
                    message,
                    _drainCancellation.Token,
                    logFailures: false).ConfigureAwait(false);
            }
            catch (DurableFlowInterruptedException ex)
            {
                // The flow engine handed the job back because the host is stopping (Redis/NATS
                // parity): not a handler failure — but the message was ACKed at enqueue, Pub/Sub
                // will not redeliver it, and the transport writes no dead-letter copy, so the
                // wake-up is lost unless the report records it: an Error, as on every sibling
                // transport that cannot write a copy.
                SafeLog.Try(
                    (Logger, message.MessageId, _subscriptionId),
                    static state => state.Logger.LogError(
                        "Pub/Sub background handler for already-ACKed message {MessageId} on {SubscriptionId} was handed back by the flow engine because the host is stopping; Pub/Sub will not redeliver it, and no dead-letter copy can be written for an ACKed message, so the wake-up is lost unless OnBackgroundFailure records it (resume the flow explicitly).",
                        state.MessageId,
                        state._subscriptionId));
                await NotifyBackgroundFailureAsync(
                    message,
                    ex,
                    _subscriptionId,
                    _role).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // A throwing logger must not end this loop: the workers are the only thing that
                // runs the already-ACKed jobs queued behind this one.
                SafeLog.Try(
                    (Logger, ex, message.MessageId, _subscriptionId),
                    static state => state.Logger.LogError(
                        state.ex,
                        "Pub/Sub background handler failed for already-ACKed message {MessageId} on {SubscriptionId}.",
                        state.MessageId,
                        state._subscriptionId));
                await NotifyBackgroundFailureAsync(
                    message,
                    ex,
                    _subscriptionId,
                    _role).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _runningCount);
            }
        }
    }
}
