using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;

namespace AsyncResponse.Transports.AzureServiceBus;

internal abstract class AzureServiceBusSubscriberService : BackgroundService
{
    private readonly IAzureServiceBusClient _client;

    /// <summary>The worker role's host-stop intake gate; <c>null</c> for the response role, which is never gated.</summary>
    private readonly WorkerIntakeGate? _intakeGate;

    private readonly RenewalFailures _renewalFailures = new();
    private readonly RenewalFailures _settlementFailures = new();

    /// <summary>Whether the log has said how short a time the messages live. Only the subscriber's own loop touches it.</summary>
    private bool _warnedOfTimeToLive;

    /// <summary>The receiver in use; <c>null</c> while there is none. Only the subscriber's own loop touches it.</summary>
    private OpenReceiver? _receiver;

    /// <summary>The deliveries taken in ack-after-handler mode that have not ended, those that wait included.</summary>
    private int _openDeliveries;

    protected AzureServiceBusSubscriberService(
        IOptions<AzureServiceBusAsyncResponseOptions> options,
        IAzureServiceBusClient client,
        ILogger logger,
        WorkerIntakeGate? intakeGate = null)
    {
        Options = options.Value;
        AzureServiceBusOptionsValidator.ValidateCommon(Options);
        _client = client;
        Logger = logger;
        _intakeGate = intakeGate;
    }

    protected AzureServiceBusAsyncResponseOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }

    /// <summary>Clocks the lock renewal, the pause before a retry and the stop budget; replaced by tests to drive them virtually.</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>What a receive may last beyond the time that it waits for messages.</summary>
    private static readonly TimeSpan ReceiveMargin = TimeSpan.FromMilliseconds(250);

    /// <summary>The first receive of an attempt waits no longer than this for a message: with it the link is open, or it fails.</summary>
    private static readonly TimeSpan FirstReceiveWaitTime = TimeSpan.FromSeconds(1);

    /// <summary>For how long a message is taken to be held whose lock's end is not known. Azure's default lock lasts a minute.</summary>
    private static readonly TimeSpan UnknownLock = TimeSpan.FromSeconds(30);

    /// <summary>A shorter time to live than this is worth a warning.</summary>
    private static readonly TimeSpan ShortTimeToLive = TimeSpan.FromHours(1);

    /// <summary>
    /// How long the receive that is under way when the intake closes may go on. Set by tests whose receives never end by
    /// themselves. They do hear that they have been given up, so then their end is waited for, however slow the machine is.
    /// </summary>
    internal TimeSpan? LastReceiveLimit { get; set; }

    /// <summary>
    /// As long as a receive takes by itself, but at most half of what the stop has: giving back what it brings needs the
    /// rest. A receive for several messages keeps the first ones for a moment, and the AMQP library drops them, still
    /// locked, when its call is cancelled meanwhile.
    /// </summary>
    private TimeSpan LastReceivePatience
    {
        get
        {
            if (LastReceiveLimit is { } limit)
                return limit;

            var whole = Options.ReceiveWaitTime + ReceiveMargin;
            var half = Options.ShutdownTimeout / 2;
            return whole < half ? whole : half;
        }
    }

    /// <summary>Whether messages stay locked while they are handled, and their locks are renewed meanwhile.</summary>
    private bool RenewsLocks => SubscriberOptions is { AckMode: AzureServiceBusAckMode.AckAfterHandlerCompletes, LockRenewalInterval: not null };

    protected abstract string QueueName { get; }
    protected abstract AzureServiceBusSubscriberOptions SubscriberOptions { get; }
    protected abstract AzureServiceBusSubscriberRole SubscriberRole { get; }
    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(AzureServiceBusTransportDelivery delivery, CancellationToken cancellationToken);

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>.
    /// <c>BackgroundService.StartAsync</c> does not run <c>ExecuteAsync</c> inline
    /// (Microsoft.Extensions.Hosting.Abstractions 10.0.0 and later), so a throw there would not
    /// fail host startup: it surfaces only through the host's background-exception handling — or
    /// never, when a fast stop discards the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        _ = QueueName; // Resolving the name enforces its Required check at startup too.
        AzureServiceBusMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        if (SubscriberOptions is { AckMode: AzureServiceBusAckMode.AckAfterHandlerCompletes, PrefetchCount: > 0 })
        {
            // Service Bus locks a prefetched message the moment it lands in the client buffer, and
            // the renewal heartbeat covers only what a receive has returned — so behind a slow
            // handler the buffered locks lapse, those messages run a second time on a peer, fail
            // their late Complete here, and burn DeliveryCount toward MaxDeliveryAttempts.
            // SafeLog: a throwing logging provider must not fail host startup over an advisory.
            SafeLog.Try(() => Logger.LogWarning(
                "Azure Service Bus {Role} subscriber for {Queue} prefetches {PrefetchCount} message(s) in AckAfterHandlerCompletes mode: buffered messages are locked but never renewed while they wait behind the running handler, so a slow handler lets their locks expire and they run twice. At most {MostWaiting} failed message(s) and waiting durable flow(s) together may keep a place in that window: any other failed message is retried at once, and any other flow that waits holds up the queue. Keep PrefetchCount × handler latency well under the queue's LockDuration, or set PrefetchCount = 0.",
                SubscriberRole,
                QueueName,
                SubscriberOptions.PrefetchCount,
                AzureServiceBusRetryHold.MostWaiting(SubscriberOptions.PrefetchCount)));
        }
        else if (SubscriberOptions is { AckMode: AzureServiceBusAckMode.AckAfterEnqueue, PrefetchCount: > 0 })
        {
            // Early ACK completes a message only once the background queue accepts it, and while
            // that queue is saturated the receive loop parks — but the client buffer keeps up to
            // PrefetchCount messages locked, never renewed, all that time. Saturated for longer
            // than the queue's LockDuration, the buffered locks lapse: those messages run on a
            // peer, then again here once handed out, and burn DeliveryCount.
            SafeLog.Try(() => Logger.LogWarning(
                "Azure Service Bus {Role} subscriber for {Queue} prefetches {PrefetchCount} message(s) in AckAfterEnqueue mode: buffered messages are locked but never renewed while the receive loop waits for background capacity, so a background queue saturated for longer than the queue's LockDuration lets their locks expire and they run twice. Set PrefetchCount = 0, or keep it well under what the background workers drain within one LockDuration.",
                SubscriberRole,
                QueueName,
                SubscriberOptions.PrefetchCount));
        }

        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var queue = QueueName;
        using var state = States?.Add("azure_service_bus", SubscriberRole is AzureServiceBusSubscriberRole.Worker ? "worker" : "response", queue);
        if (_intakeGate is { } gate)
            await gate.WaitUntilOpenAsync(state, Logger, Clock, stoppingToken).ConfigureAwait(false);

        // What the stop may spend, the way the validator counts it: one ShutdownTimeout for the receive that is
        // under way then, settling what is in hand, handing back what never started and joining the renewals, one
        // for abandoning the messages that wait for their retry and closing the receiver. Without lock renewal it
        // counts a single one, and they share it. The clock of the first one starts with the stop itself, on the
        // thread that stops the subscriber.
        var closeBudget = new StopBudget(Options.ShutdownTimeout, Clock);
        var settleBudget = RenewsLocks ? new StopBudget(Options.ShutdownTimeout, Clock) : closeBudget;
        using var stopStartsTheClock = stoppingToken.UnsafeRegister(static budget => ((StopBudget)budget!).Remaining(), settleBudget);

        // The dispatcher outlives the supervised attempts below: under early ACK it holds jobs that Service
        // Bus has already completed, and disposing it runs the stop-time drain. A receive fault that outlived
        // the SDK's retries must not drain them on a host that goes on running. It captures nothing per
        // attempt: every settlement goes through the delivery's own receiver.
        await using var dispatcher = AzureServiceBusMessageDispatcher.Create(
            CountsPlaces ? (delivery, token) => HandleThroughTheStopAsync(delivery, settleBudget, token) : HandleMessageAsync,
            Options,
            SubscriberOptions,
            Logger,
            queue,
            SubscriberRole);

        // So do the places and the deliveries in them: a flow that waits goes on while the loop is rebuilt.
        var slots = CountsPlaces ? CreateSlots(queue, state) : null;
        using var intake = new DeliveryIntake(_intakeGate, stoppingToken);
        try
        {
            await SubscriberSupervisor.RunAsync(
                ct => RunSubscriberAsync(queue, dispatcher, slots, intake, settleBudget, closeBudget, state, ct),
                stoppingToken,
                failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                (level, ex, retryDelay) => Logger.Log(
                    level,
                    ex,
                    "Azure Service Bus subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.",
                    queue,
                    SubscriberRole,
                    retryDelay),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                state: state).ConfigureAwait(false);
        }
        finally
        {
            state?.Paused();

            // The handlers take no token, so only their return, or the end of the host's budget, ends this
            // wait. Until then they renew and settle through the receiver, which therefore closes last.
            if (slots is not null)
                await slots.WhenAllEndedAsync().ConfigureAwait(false);
            await CloseReceiverInUseAsync(queue, closeBudget).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Whether deliveries are worked on in <see cref="DeliverySlots"/>. Not under early ACK, where the
    /// dispatcher's background workers run the handlers.
    /// </summary>
    private bool CountsPlaces => SubscriberOptions.AckMode is AzureServiceBusAckMode.AckAfterHandlerCompletes;

    private DeliverySlots CreateSlots(string queue, SubscriberState? state)
    {
        var isWorker = SubscriberRole is AzureServiceBusSubscriberRole.Worker;
        var subscriber = isWorker ? nameof(AzureServiceBusAsyncResponseOptions.WorkerSubscriber) : nameof(AzureServiceBusAsyncResponseOptions.ResponseSubscriber);

        // The message of a waiting flow keeps its place in the prefetch window, like a failed one that waits
        // for its retry (AzureServiceBusRetryHold.MostWaiting).
        var window = AzureServiceBusRetryHold.MostWaiting(SubscriberOptions.PrefetchCount);
        var limit = Math.Min(window, SubscriberOptions.MaxWaitingJobs);
        Action<int>? report = SubscriberOptions.MaxWaitingJobs == 0
            ? null
            : window <= SubscriberOptions.MaxWaitingJobs
                ? waiting => WarnThatTheWindowIsFull(queue, $"{subscriber}.{nameof(AzureServiceBusSubscriberOptions.PrefetchCount)}", limit, waiting)
                : waiting => DeliverySlots.WarnThatManyWait(
                    Logger,
                    $"the Azure Service Bus queue {queue}",
                    $"{subscriber}.{nameof(AzureServiceBusSubscriberOptions.MaxWaitingJobs)}",
                    limit,
                    waiting);
        var slots = new DeliverySlots(SubscriberOptions.MaxConcurrency, limit, report);
        if (state is not null && isWorker)
            (state.CountWaitingFlows, state.WaitingLimit) = (() => slots.Waiting, limit);
        return slots;
    }

    /// <summary>
    /// Says that nothing more is received. With more than a third of the prefetch window waiting, the client library asks
    /// Service Bus for nothing (<see cref="AzureServiceBusRetryHold.MostWaiting"/>), whatever room there is among the
    /// <see cref="DeliverySlots"/>. What the flows wait for may be a job of this very queue.
    /// </summary>
    private void WarnThatTheWindowIsFull(string queue, string option, int limit, int waiting)
        => SafeLog.Try(
            (Logger, waiting, queue, option, SubscriberOptions.PrefetchCount, limit),
            static state => state.Logger.LogWarning(
                "{Waiting} durable flow(s) from the Azure Service Bus queue {Queue} wait in this process, more than the {Limit} for which {Option} ({PrefetchCount}) leaves room: once the other prefetched messages are used up, Service Bus hands out nothing more to this process until one of them goes on. Set the option to 0, or add replicas.",
                state.waiting,
                state.queue,
                state.limit,
                state.option,
                state.PrefetchCount));

    private async Task RunSubscriberAsync(
        string queue,
        AzureServiceBusMessageDispatcher dispatcher,
        DeliverySlots? slots,
        DeliveryIntake intake,
        StopBudget settleBudget,
        StopBudget closeBudget,
        SubscriberState? state,
        CancellationToken stoppingToken)
    {
        // After a fault the one that was in use, when deliveries are still open on it (see below).
        var (receiver, retries) = _receiver ??= new OpenReceiver(
            _client.CreateReceiver(queue, SubscriberOptions),
            new AzureServiceBusRetryHold(SubscriberOptions.RedeliveryDelay, SubscriberOptions.PrefetchCount, Clock, Logger, queue, () => WaitingFlows(slots)));

        // SafeLog: a throwing logging provider would fail every attempt before its first receive.
        SafeLog.Try(() => Logger.LogInformation(
            "Azure Service Bus subscriber started. Queue: {Queue}. Role: {Role}. AckMode: {AckMode}.",
            queue,
            SubscriberRole,
            SubscriberOptions.AckMode));

        // Service Bus locks, and once a lock lapses counts, every message a receive hands over, not the one a
        // handler starts. So an ACK-after-handler subscriber asks for no more than can start right away: a handler
        // that kills the process (stack overflow, OOM, FailFast) then costs only those a delivery attempt that were
        // running beside it, and the rest stays on the entity, where any peer can take it. Early ACK settles each
        // message as it is accepted, so it takes as many as its queue has room for.
        var waitTime = Options.ReceiveWaitTime < FirstReceiveWaitTime ? Options.ReceiveWaitTime : FirstReceiveWaitTime;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                // Never request more messages than can be started, or under early ACK queued, right away: each
                // of them is locked from the receive on, and giving one back costs a delivery attempt.
                var hasRoom = slots?.WaitForRoomAsync(stoppingToken) ?? dispatcher.WaitForCapacityAsync(stoppingToken).AsTask();
                await SubscriberState.WaitForRoomAsync(state, hasRoom).ConfigureAwait(false);
                await SubscriberState.WaitForRoomAsync(state, retries.WaitForRoomAsync(stoppingToken).AsTask()).ConfigureAwait(false);

                if (stoppingToken.IsCancellationRequested)
                    break;

                // The worker subscriber is registered first, so it stops last. Until its own stop it receives
                // nothing more once the host is stopping: among what it would take are the wake-ups that the
                // flow engine has just published for a replica that goes on running.
                if (intake.IsClosed)
                {
                    state?.Paused();
                    await StopReceivingUntilStoppedAsync(
                        queue,
                        intake.HostIsStopping ? "the host is stopping" : "the flow engine handed a delivery back because the host is stopping",
                        stoppingToken).ConfigureAwait(false);
                    return;
                }

                var room = slots?.Room ?? dispatcher.FreeCapacity;
                if (slots is not null && room == 0)
                    continue; // a flow has come back from its wait in between, and has taken the place

                var (size, wait) = (Math.Min(Options.MaxMessagesPerReceive, room), waitTime);
                var messages = await intake.ReceiveAsync(
                    givenUp => receiver.ReceiveMessagesAsync(size, wait, givenUp),
                    () => LastReceivePatience,
                    Clock,
                    LastReceiveLimit is null ? null : Timeout.InfiniteTimeSpan).ConfigureAwait(false);
                if (messages is null)
                    continue; // the stop has begun

                state?.Receiving();
                waitTime = Options.ReceiveWaitTime;
                if (messages.Count == 0)
                    continue;

                WarnOfShortTimeToLive(messages[0], queue);
                if (slots is null)
                {
                    await EnqueueBatchAsync(dispatcher, messages, queue, retries, intake, settleBudget, stoppingToken).ConfigureAwait(false);
                    continue;
                }

                // Every message is started at once, so that its lock is renewed from here on, also while it
                // waits for its turn.
                var started = new Task[messages.Count];
                for (var index = 0; index < messages.Count; index++)
                {
                    var key = OrderKeyOf(messages[index]);
                    var delivery = messages[index] with { ResponseId = key };
                    if (!TakesInHand(delivery, queue))
                    {
                        started[index] = Task.CompletedTask;
                        continue;
                    }

                    Interlocked.Increment(ref _openDeliveries);
                    started[index] = slots.RunAsync(
                        () => HandleDeliveryAsync(dispatcher, delivery, queue, retries, intake, settleBudget, stoppingToken),
                        key,
                        stoppingToken);
                }

                await Task.WhenAll(started).ConfigureAwait(false);
            }
        }
        finally
        {
            // A message is renewed and settled through the receiver that took it, and a waiting flow can keep
            // one for days. So a receiver with open deliveries stays: after a fault the next attempt goes on
            // with it (the SDK opens its links again by itself), and a stop closes it after the last of them.
            if (slots is null or { HasOpen: false })
            {
                await CloseReceiverInUseAsync(
                    queue,
                    stoppingToken.IsCancellationRequested ? closeBudget : new StopBudget(Options.ShutdownTimeout, Clock)).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Parks the receive loop until this subscriber's own stop: nothing more is received.</summary>
    private async Task StopReceivingUntilStoppedAsync(string queue, string reason, CancellationToken stoppingToken)
    {
        SafeLog.Try(
            (Logger, SubscriberRole, queue, reason),
            static state => state.Logger.LogInformation(
                "Azure Service Bus {Role} subscriber for {Queue} stops receiving: {Reason}.",
                state.SubscriberRole,
                state.queue,
                state.reason));
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Closes the receiver in use, if there is one, within <paramref name="budget"/>. The messages waiting for
    /// their retry go first: their abandons need it open.
    /// </summary>
    private async Task CloseReceiverInUseAsync(string queue, StopBudget budget)
    {
        if (_receiver is not { } inUse)
            return;

        _receiver = null;
        await inUse.Retries.AbandonAllAsync(budget.Remaining()).ConfigureAwait(false);
        await inUse.Receiver.WaitForReturnsAsync(budget.Remaining() / 2).ConfigureAwait(false); // The rest is for the close.
        await CloseReceiverAsync(inUse.Receiver, queue, budget.Remaining()).ConfigureAwait(false);

        try
        {
            // Waits for nothing: the receiver is closed, or its close has been given up and reported.
            await inUse.Receiver.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, ex, queue),
                static state => state.Logger.LogDebug(state.ex, "Disposing the Azure Service Bus receiver for {Queue} failed.", state.queue));
        }
    }

    private async Task CloseReceiverAsync(IAzureServiceBusReceiver receiver, string queue, TimeSpan budget)
    {
        var shutdown = new CancellationTokenSource(budget, Clock);
        try
        {
            // The token bounds the link drain, the one step the SDK waits for; WaitAsync also
            // covers a close that ignores its token. Called even with nothing left: only a close
            // given up here keeps the dispose after it from waiting for the drain unbounded.
            await receiver.CloseAsync(shutdown.Token).WaitAsync(budget, Clock).ConfigureAwait(false);
            shutdown.Dispose();
        }
        catch (Exception ex)
        {
            // The source stays undisposed: an abandoned close may still hold its token.
            SafeLog.Try(
                (Logger, ex, queue, SubscriberRole, budget),
                static state => state.Logger.LogWarning(
                    state.ex,
                    "Azure Service Bus receiver for {Queue} ({Role}) did not close cleanly within the shutdown budget ({ShutdownTimeout}); abandoning it.",
                    state.queue,
                    state.SubscriberRole,
                    state.budget));
        }
    }

    /// <summary>
    /// What <paramref name="delivery"/> keeps its order by. One that cannot be read has none; its handler runs
    /// into the same, where a failure is dealt with.
    /// </summary>
    private string? OrderKeyOf(AzureServiceBusTransportDelivery delivery)
    {
        try
        {
            return ResponseIdOf(delivery);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>The correlation id of a response; <c>null</c> when it has none, and for a job.</summary>
    protected virtual string? ResponseIdOf(AzureServiceBusTransportDelivery delivery) => null;

    /// <summary>How many deliveries wait without a place: what is open beyond the places that are taken.</summary>
    private int WaitingFlows(DeliverySlots? slots)
        => slots is null
            ? 0
            : Math.Max(0, Volatile.Read(ref _openDeliveries) - (SubscriberOptions.MaxConcurrency - slots.Room));

    // The responses that this process works on, by what tells a message from every other, each with the delivery that is in hand.
    private readonly ConcurrentDictionary<(long SequenceNumber, string MessageId), AzureServiceBusTransportDelivery> _responsesInHand = new();

    /// <summary>
    /// Whether a delivery is to be handled. Not a response that is in hand here already, because its lock was lost: published
    /// again it might pass for the next answer to its id, for which its own recovery callback waits. It comes once more when
    /// this delivery's lock is over, and finds nobody then.
    /// </summary>
    private bool TakesInHand(AzureServiceBusTransportDelivery delivery, string queue)
    {
        if (SubscriberRole is AzureServiceBusSubscriberRole.Worker || _responsesInHand.TryAdd((delivery.SequenceNumber, delivery.MessageId), delivery))
            return true;

        SafeLog.Try(
            (Logger, MessageId: delivery.LogId, queue, delivery.DeliveryCount),
            static state => state.Logger.LogDebug(
                "Azure Service Bus message {MessageId} on {Queue} has come again (delivery {DeliveryCount}) while this process still works on it. It is left to the delivery in hand.",
                state.MessageId,
                state.queue,
                state.DeliveryCount));
        return false;
    }

    private void LetGo(AzureServiceBusTransportDelivery delivery)
        => _responsesInHand.TryRemove(KeyValuePair.Create((delivery.SequenceNumber, delivery.MessageId), delivery));

    /// <summary>
    /// The handler, for the dispatcher that settles after it. One that returns during the stop gets a whole
    /// budget for what is left to settle, however long it ran on.
    /// </summary>
    private async Task HandleThroughTheStopAsync(AzureServiceBusTransportDelivery delivery, StopBudget settleBudget, CancellationToken stoppingToken)
    {
        try
        {
            await HandleMessageAsync(delivery, stoppingToken).ConfigureAwait(false);
        }
        finally
        {
            if (stoppingToken.IsCancellationRequested)
                settleBudget.Restart();
        }
    }

    /// <summary>
    /// Works on one delivery: waits for its turn, has it handled and settled, or gives it back when it is not
    /// to start any more. Its lock is renewed for all of that time.
    /// </summary>
    private async Task HandleDeliveryAsync(
        AzureServiceBusMessageDispatcher dispatcher,
        AzureServiceBusTransportDelivery delivery,
        string queue,
        AzureServiceBusRetryHold retries,
        DeliveryIntake intake,
        StopBudget settleBudget,
        CancellationToken stoppingToken)
    {
        LockHold? hold = null;
        var renewing = Task.CompletedTask;

        // Not linked to the stop token: the handler keeps running when the host stops, since it takes no
        // token, and with its lock left to lapse a peer would run the same job beside it.
        using var ended = new CancellationTokenSource();
        if (SubscriberOptions.LockRenewalInterval is { } renewalInterval)
        {
            hold = new LockHold();
            renewing = RenewLockLoopAsync(delivery, hold, renewalInterval, queue, ended.Token);
        }

        var patience = PatienceForTurn(delivery, hold);
        var handBack = Task.CompletedTask;
        try
        {
            if (!await intake.WaitForTurnAsync(patience, Clock).ConfigureAwait(false))
            {
                if (!intake.IsClosed)
                {
                    SafeLog.Try(
                        (Logger, MessageId: delivery.LogId, queue, patience),
                        static state => state.Logger.LogDebug(
                            "Azure Service Bus message {MessageId} on {Queue} is abandoned: flows that went on have taken the places that were free when it was asked for, and it has waited {Patience} for its turn.",
                            state.MessageId,
                            state.queue,
                            state.patience));
                }

                hold?.SuppressRenewal();
                handBack = HandBackUnstartedAsync([delivery], 0, queue, StepBudget(settleBudget, stoppingToken));
            }
            else if (hold is { IsLost: true })
            {
                // Service Bus delivers it again, or has done so: started here as well, it would run twice.
                SafeLog.Try(
                    (Logger, MessageId: delivery.LogId, queue),
                    static state => state.Logger.LogInformation(
                        "Azure Service Bus message {MessageId} on {Queue} is not started: its lock was lost while it waited for its turn, and Service Bus delivers it once more.",
                        state.MessageId,
                        state.queue));
            }
            else
            {
                // Service Bus counts every delivery, and nobody can set the count back: a flow would lose one for
                // every crash of a process it only waits in. Told so, the engine lets it wait under a fresh message.
                // Told when the message's time to live is over, it does so in time: a message past it stays as long
                // as it is locked, and is gone when its process dies or its run fails.
                if (SubscriberRole is AzureServiceBusSubscriberRole.Worker && DeliverySlot.Current is { } slot)
                {
                    slot.IsRedelivery = delivery.DeliveryCount > 1;
                    slot.MessageEndsUtc = delivery.ExpiresAt?.UtcDateTime;
                }

                var outcome = await dispatcher.HandleAsync(Track(delivery, hold, retries, queue, settleBudget, stoppingToken), stoppingToken).ConfigureAwait(false);
                if (outcome is AzureServiceBusDispatchOutcome.HandedBack)
                    intake.Close();
            }
        }
        finally
        {
            LetGo(delivery);
            ended.Cancel();
            await JoinRenewalAsync(renewing, queue, StepBudget(settleBudget, stoppingToken)).ConfigureAwait(false);
            await handBack.ConfigureAwait(false);
            Interlocked.Decrement(ref _openDeliveries);
        }
    }

    /// <summary>How long a job that was received for one of several places waits for it, once a flow that went on has taken that place.</summary>
    private static readonly TimeSpan PatienceForLostPlace = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long <paramref name="delivery"/> waits for its turn before it is given back. A response waits behind others to
    /// the same wait: given back it would only come again and wait as long, each time one delivery attempt closer to the
    /// dead-letter queue. So does a job in the only place there is, as long as its lock is renewed.
    /// <para>
    /// With several places one receive brings several jobs, and flows that go on meanwhile can take the places of them all.
    /// Another replica may have room, so they go back soon. Not a second time, for the same reason.
    /// </para>
    /// </summary>
    private TimeSpan PatienceForTurn(AzureServiceBusTransportDelivery delivery, LockHold? hold)
    {
        if (SubscriberRole is not AzureServiceBusSubscriberRole.Worker)
            return Timeout.InfiniteTimeSpan;
        if (SubscriberOptions.MaxConcurrency > 1 && delivery.DeliveryCount <= 1)
            return PatienceForLostPlace;

        return hold is not null ? Timeout.InfiniteTimeSpan : HoldRenewalPace.LongestWaitForTurn(delivery.LockLeft(Clock));
    }

    /// <summary>
    /// Says once that the worker queue's messages live for less than an hour: whatever waits in the queue for longer is gone,
    /// and unless the queue dead-letters what expires, without a trace.
    /// </summary>
    private void WarnOfShortTimeToLive(AzureServiceBusTransportDelivery delivery, string queue)
    {
        if (_warnedOfTimeToLive || SubscriberRole is not AzureServiceBusSubscriberRole.Worker || delivery.TimeToLive is not { } timeToLive || timeToLive >= ShortTimeToLive)
            return;

        _warnedOfTimeToLive = true;
        SafeLog.Try(
            (Logger, queue, timeToLive),
            static state => state.Logger.LogWarning(
                "Messages on the Azure Service Bus queue {Queue} live for {TimeToLive} only. A job, or the wake-up of a durable flow, that waits there for longer is gone, and nothing tells of it unless the queue dead-letters messages that expire. Raise the queue's DefaultMessageTimeToLive, and turn on dead-lettering on message expiration.",
                state.queue,
                state.timeToLive));
    }

    /// <summary>How long a step after the handler is waited for: a whole <c>ShutdownTimeout</c>, or what the stop has left of its one.</summary>
    private TimeSpan StepBudget(StopBudget settleBudget, CancellationToken stoppingToken)
        => stoppingToken.IsCancellationRequested ? settleBudget.Remaining() : Options.ShutdownTimeout;

    /// <summary>
    /// Waits for the renewal of a message that has ended. It normally completes at once. A renew still in
    /// flight does not hear its cancelled token before the SDK's current try is over (60 s), hence the limit:
    /// that would keep the place for as long, and hold the host's stop.
    /// </summary>
    private async Task JoinRenewalAsync(Task renewing, string queue, TimeSpan budget)
    {
        if (renewing.IsCompleted)
            return;

        try
        {
            await renewing.WaitAsync(budget, Clock).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            SafeLog.Try(
                (Logger, queue, SubscriberRole, budget),
                static state => state.Logger.LogWarning(
                    "Azure Service Bus lock renewal for {Queue} ({Role}) did not stop within the shutdown budget ({ShutdownTimeout}); abandoning the renewal task.",
                    state.queue,
                    state.SubscriberRole,
                    state.budget));
        }
    }

    /// <summary>
    /// Early ACK: hands a received batch to the background queue, one message after the other, and abandons
    /// what the end of the intake leaves of it. Every further message would be completed at Service Bus for a
    /// job that the drain may have to refuse.
    /// </summary>
    private async Task EnqueueBatchAsync(
        AzureServiceBusMessageDispatcher dispatcher,
        IReadOnlyList<AzureServiceBusTransportDelivery> messages,
        string queue,
        AzureServiceBusRetryHold retries,
        DeliveryIntake intake,
        StopBudget settleBudget,
        CancellationToken stoppingToken)
    {
        var next = 0;

        // The locks of all of them began with the receive, and nobody renews them. A Complete that Service Bus did not take
        // for that long has used up the others' as well: they are delivered again by themselves, and somebody may have them
        // already. Neither started here nor given back, they run once.
        var received = Clock.GetTimestamp();
        var held = HoldLeft(messages[0]);
        bool AreStillHeld() => Clock.GetElapsedTime(received) < 0.9 * held;
        try
        {
            while (next < messages.Count && !intake.IsClosed && (next == 0 || AreStillHeld()))
            {
                var message = messages[next++];
                await dispatcher.HandleAsync(Track(message, hold: null, retries, queue, settleBudget, stoppingToken), stoppingToken).ConfigureAwait(false);
            }
        }
        finally
        {
            // At the stop it shares the one ShutdownTimeout with the receiver close after it.
            if (AreStillHeld())
            {
                await HandBackUnstartedAsync(messages, next, queue, StepBudget(settleBudget, stoppingToken)).ConfigureAwait(false);
            }
            else if (next < messages.Count)
            {
                SafeLog.Try(
                    (Logger, Left: messages.Count - next, queue),
                    static state => state.Logger.LogInformation(
                        "{Count} message(s) received from the Azure Service Bus queue {Queue} are not started: Service Bus did not take the Complete of another one until their locks were over. It delivers them again.",
                        state.Left,
                        state.queue));
            }
        }
    }

    /// <summary>
    /// The delivery as the dispatcher settles it: a Complete or DeadLetter is repeated while Service Bus does not take it
    /// (<see cref="SettleAsync"/>), every settlement is bounded once the subscriber is
    /// stopping (<see cref="StopBudget"/>), a failed message waits for its retry instead of
    /// being abandoned at once (<see cref="AzureServiceBusRetryHold"/>), and the renewal hears that a
    /// settlement is on its way.
    /// <para>
    /// A renewal beat that races the Complete finds the lock released by it, which is no loss of the lock. A
    /// Complete or DeadLetter does not stop the renewing: the SDK waits 60 s on each try of a
    /// hanging one, as long as the default LockDuration, and a lock left to lapse meanwhile fails the
    /// next try with MessageLockLost — a finished, or given-up, job then runs again. An abandon does
    /// stop it: that job is to run again, and the wait before it never outlasts the lock.
    /// </para>
    /// </summary>
    private AzureServiceBusTransportDelivery Track(
        AzureServiceBusTransportDelivery delivery,
        LockHold? hold,
        AzureServiceBusRetryHold retries,
        string queue,
        StopBudget settleBudget,
        CancellationToken stoppingToken)
        => delivery with
        {
            CompleteAsync = () =>
            {
                hold?.MarkSettlementSent();
                return new ValueTask(SettleAsync(delivery, () => delivery.CompleteAsync().AsTask(), "Completing", queue, settleBudget, stoppingToken));
            },
            AbandonAsync = () =>
            {
                LetGo(delivery); // it may be back before this delivery has ended
                hold?.SuppressRenewal();

                // Under early ACK this is a message the full background queue refused, not a failed one.
                return CountsPlaces && retries.TryHold(delivery)
                    ? ValueTask.CompletedTask
                    : settleBudget.SettleAsync(delivery.AbandonAsync(), "Abandoning the message", stoppingToken);
            },
            DeadLetterAsync = (reason, description) =>
            {
                hold?.MarkSettlementSent();
                return new ValueTask(SettleAsync(delivery, () => delivery.DeadLetterAsync(reason, description).AsTask(), "Dead-lettering", queue, settleBudget, stoppingToken));
            }
        };

    /// <summary>
    /// For how long a message is held here from now on, by its lock. A lock that has ended by this host's clock says nothing:
    /// that clock may run ahead of Service Bus's.
    /// </summary>
    private TimeSpan HoldLeft(AzureServiceBusTransportDelivery delivery)
        => delivery.LockLeft(Clock) is { } left && left > TimeSpan.Zero ? left : UnknownLock;

    /// <summary>
    /// Settles a message for good, and goes on trying while Service Bus cannot be reached, for as long as the message is held.
    /// The SDK's own tries are over within about ten seconds, and a host name that cannot be resolved is not worth one to it.
    /// A message that stays unsettled runs its job once more: a finished one, or one that has used up its attempts.
    /// </summary>
    private Task SettleAsync(
        AzureServiceBusTransportDelivery delivery,
        Func<Task> settle,
        string settlement,
        string queue,
        StopBudget settleBudget,
        CancellationToken stoppingToken)
    {
        var budget = HoldLeft(delivery);
        return SettlementRetry.RunAsync(
            settle,
            static failure => failure is ServiceBusException { IsTransient: true } or TimeoutException,
            budget,
            Options.ShutdownTimeout,
            $"{settlement} the message",
            stoppingToken,
            Clock,
            (failure, failing) => SafeLog.Try(
                (Logger, Level: _settlementFailures.IsToBeWarnedAbout(Clock) ? LogLevel.Warning : LogLevel.Debug, failure, settlement, MessageId: delivery.LogId, queue, failing, budget),
                static state => state.Logger.Log(
                    state.Level,
                    state.failure,
                    "{Settlement} Azure Service Bus message {MessageId} on {Queue} has been failing for {Elapsed}. It is repeated for up to {Budget} in all: after that Service Bus delivers the message again, and its job runs once more.",
                    state.settlement,
                    state.MessageId,
                    state.queue,
                    state.failing,
                    state.budget)),
            settleBudget.Remaining);
    }

    /// <summary>
    /// Abandons messages that were never started, so that a peer can take them at once:
    /// <paramref name="messages"/> from <paramref name="firstUnstarted"/> on. Left alone they stay locked for
    /// the rest of their lock although nothing is processing them; the abandon counts the one delivery that
    /// lock expiry would have counted anyway. Best-effort and bounded by <paramref name="budget"/>: a
    /// message that cannot be handed back simply redelivers when its lock lapses.
    /// </summary>
    private async Task HandBackUnstartedAsync(
        IReadOnlyList<AzureServiceBusTransportDelivery> messages,
        int firstUnstarted,
        string queue,
        TimeSpan budget)
    {
        if (firstUnstarted >= messages.Count)
            return;

        var releases = new Task[messages.Count - firstUnstarted];
        for (var index = firstUnstarted; index < messages.Count; index++)
            releases[index - firstUnstarted] = ReleaseAsync(messages[index]);

        try
        {
            await Task.WhenAll(releases).WaitAsync(budget, Clock).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            SafeLog.Try(
                (Logger, queue, SubscriberRole, budget),
                static state => state.Logger.LogWarning(
                    "Handing unstarted Azure Service Bus messages back to {Queue} ({Role}) did not finish within the shutdown budget ({ShutdownTimeout}); they redeliver when their locks lapse.",
                    state.queue,
                    state.SubscriberRole,
                    state.budget));
        }

        async Task ReleaseAsync(AzureServiceBusTransportDelivery delivery)
        {
            try
            {
                await delivery.AbandonAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                SafeLog.Try(
                    (Logger, ex, MessageId: delivery.LogId, queue),
                    static state => state.Logger.LogWarning(
                        state.ex,
                        "Failed to hand unstarted Azure Service Bus message {MessageId} back to {Queue}; it redelivers when its lock lapses.",
                        state.MessageId,
                        state.queue));
            }
        }
    }

    /// <summary>
    /// Renews the lock of one message until <paramref name="cancellationToken"/> says that it has ended, or
    /// the lock is not to be renewed any more.
    /// </summary>
    private async Task RenewLockLoopAsync(
        AzureServiceBusTransportDelivery message,
        LockHold hold,
        TimeSpan renewalInterval,
        string queue,
        CancellationToken cancellationToken)
    {
        // A failed renew is repeated soon, not a whole interval later: at the documented settings only
        // two or three beats fit into a lock.
        var failuresInARow = 0;
        var wait = renewalInterval;
        try
        {
            while (true)
            {
                await Task.Delay(wait, Clock, cancellationToken).ConfigureAwait(false);
                wait = renewalInterval;

                // A message being abandoned is left alone; one being completed or dead-lettered is renewed
                // until that has returned. A renewal that comes after the settle RPC merely fails, and is
                // logged only at Debug.
                if (hold.IsRenewalSuppressed)
                    return;

                try
                {
                    await RenewLockAsync(message, renewalInterval, cancellationToken).ConfigureAwait(false);
                    failuresInARow = 0;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Our token interrupted the in-flight renew; not a renewal failure.
                    return;
                }
                catch (Exception ex) when (hold.IsSettlementSent || hold.IsRenewalSuppressed || cancellationToken.IsCancellationRequested)
                {
                    // The renew raced the handler's own settlement. Only a lost lock ends the renewal while
                    // the settlement is still on its way; anything else is worth another attempt.
                    SafeLog.Try(
                        (Logger, ex, MessageId: message.LogId, queue),
                        static state => state.Logger.LogDebug(
                            state.ex,
                            "Renewing the lock of Azure Service Bus message {MessageId} on {Queue} failed after its settlement had begun; the outcome of the settlement decides whether it redelivers.",
                            state.MessageId,
                            state.queue));
                    if (ex is ServiceBusException { Reason: ServiceBusFailureReason.MessageLockLost })
                        return;

                    wait = HoldRenewalPace.RetryDelay(++failuresInARow, renewalInterval, message.LockLeft(Clock));
                }
                catch (ServiceBusException ex) when (ex.Reason is ServiceBusFailureReason.MessageLockLost)
                {
                    // Definitive, not transient: a lost lock token can never be renewed again, and the
                    // message stays unsettled until its handler returns, which can take hours for a flow
                    // that waits.
                    hold.MarkLost();
                    SafeLog.Try(
                        (Logger, ex, MessageId: message.LogId, queue),
                        static state => state.Logger.LogWarning(
                            state.ex,
                            "The lock of Azure Service Bus message {MessageId} on {Queue} is lost and can no longer be renewed; Service Bus redelivers it while it is still being processed (at-least-once preserved). Renewal stops for this message.",
                            state.MessageId,
                            state.queue));
                    return;
                }
                catch (Exception ex)
                {
                    // Not every failure is a warning: an outage repeats it per attempt, and per message that
                    // waits.
                    var warn = _renewalFailures.IsToBeWarnedAbout(Clock);
                    wait = HoldRenewalPace.RetryDelay(++failuresInARow, renewalInterval, message.LockLeft(Clock));
                    SafeLog.Try(
                        (Logger, Level: warn ? LogLevel.Warning : LogLevel.Debug, ex, MessageId: message.LogId, queue, retryDelay: wait),
                        static state => state.Logger.Log(
                            state.Level,
                            state.ex,
                            "Failed to renew the lock of Azure Service Bus message {MessageId} on {Queue}; trying again in {RetryDelay}. If the lock lapses first, the message is redelivered while still being processed (at-least-once preserved).",
                            state.MessageId,
                            state.queue,
                            state.retryDelay));
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The message has ended.
        }
    }

    /// <summary>
    /// One attempt to renew a lock, given up after one interval, or sooner when little is left of the
    /// lock: the SDK looks at a token only between its own tries of 60 s each, so a renew the namespace
    /// never answers would last as long as the lock it was to extend. The end of the message reaches the
    /// call through its token as well, but does not end the wait for it; the join after the message does.
    /// </summary>
    private async Task RenewLockAsync(AzureServiceBusTransportDelivery message, TimeSpan renewalInterval, CancellationToken cancellationToken)
        => await BoundedCall.RunAsync(
            async givenUp =>
            {
                using var ended = CancellationTokenSource.CreateLinkedTokenSource(givenUp, cancellationToken);
                await message.RenewLockAsync(ended.Token).ConfigureAwait(false);
            },
            HoldRenewalPace.AttemptLimit(renewalInterval, message.LockLeft(Clock)),
            "Renewing the lock",
            CancellationToken.None,
            Clock).ConfigureAwait(false);

    /// <summary>A receiver, and the failed messages that wait for their retry under the locks it took.</summary>
    private sealed record OpenReceiver(IAzureServiceBusReceiver Receiver, AzureServiceBusRetryHold Retries);

    /// <summary>What the renewal of one message and its settlement have to know of each other.</summary>
    private sealed class LockHold
    {
        private volatile bool _renewalSuppressed;
        private volatile bool _settlementSent;
        private volatile bool _lost;

        /// <summary>The message is being abandoned: its lock is not to be renewed any more.</summary>
        public void SuppressRenewal() => _renewalSuppressed = true;

        public bool IsRenewalSuppressed => _renewalSuppressed;

        /// <summary>
        /// The Complete or DeadLetter is on its way. Read only to judge a renewal that failed; it does not
        /// stop the renewing.
        /// </summary>
        public void MarkSettlementSent() => _settlementSent = true;

        public bool IsSettlementSent => _settlementSent;

        /// <summary>Service Bus has said that the lock is lost.</summary>
        public void MarkLost() => _lost = true;

        public bool IsLost => _lost;
    }
}

internal sealed class AzureServiceBusWorkerSubscriber : AzureServiceBusSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Creates a worker subscriber for the configured Service Bus worker queue.</summary>
    public AzureServiceBusWorkerSubscriber(
        IOptions<AzureServiceBusAsyncResponseOptions> options,
        IAzureServiceBusClient client,
        IAsyncResponseIngress ingress,
        ILogger<AzureServiceBusWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, client, logger, new WorkerIntakeGate(hostLifetime, states))
    {
        _ingress = ingress;
        States = states;
    }

    /// <summary>
    /// Validates like every subscriber, then warns when the in-flight ceiling the worker transport
    /// advertises to the durable-flow engine is only an upper bound (SQS parity; interim guidance,
    /// see docs/transport-semantics.md). Unconditionally: every host registers a durable-flow store,
    /// so durable-flow jobs can ride this queue in any app.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        var start = base.StartAsync(cancellationToken);
        if (SubscriberOptions is { AckMode: AzureServiceBusAckMode.AckAfterHandlerCompletes, LockRenewalInterval: null })
        {
            // The transport cannot read the entity's LockDuration, so it advertises the 5-minute
            // Service Bus maximum as the in-flight ceiling the engine plans in-process waits
            // against — while Service Bus redelivers once the real lock lapses (60 s by default).
            // SafeLog: the loop is already started; a throwing provider must not fail host startup.
            SafeLog.Try(() => Logger.LogWarning(
                "Durable-flow jobs ride the Azure Service Bus worker queue {Queue}, and its subscriber disables lock renewal ({RenewalInterval} = null): the queue's own LockDuration (60 seconds unless configured otherwise) decides when Service Bus redelivers an in-flight job — a value the transport cannot read, so it advertises the 5-minute Service Bus maximum to the durable-flow engine instead. An awaited step or long step that outlives the real LockDuration then runs a second copy of the job on a peer, without a warning. Keep lock renewal on (the default), or keep every flow step well under the queue's LockDuration.",
                QueueName,
                $"{nameof(AzureServiceBusAsyncResponseOptions.WorkerSubscriber)}.{nameof(AzureServiceBusSubscriberOptions.LockRenewalInterval)}"));
        }

        return start;
    }

    protected override string QueueName
        => AzureServiceBusOptionsValidator.Required(Options.WorkerQueue, nameof(Options.WorkerQueue));

    protected override AzureServiceBusSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override AzureServiceBusSubscriberRole SubscriberRole => AzureServiceBusSubscriberRole.Worker;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(AzureServiceBusTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Body);
}

internal sealed class AzureServiceBusResponseIngressSubscriber : AzureServiceBusSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Creates a response subscriber for the configured Service Bus response queue.</summary>
    public AzureServiceBusResponseIngressSubscriber(
        IOptions<AzureServiceBusAsyncResponseOptions> options,
        IAzureServiceBusClient client,
        IAsyncResponseIngress ingress,
        ILogger<AzureServiceBusResponseIngressSubscriber> logger,
        SubscriberStates? states = null)
        : base(options, client, logger)
    {
        _ingress = ingress;
        States = states;
    }

    protected override string QueueName
        => AzureServiceBusOptionsValidator.Required(Options.ResponseQueue, nameof(Options.ResponseQueue));

    protected override AzureServiceBusSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override AzureServiceBusSubscriberRole SubscriberRole => AzureServiceBusSubscriberRole.ResponseIngress;

    /// <inheritdoc/>
    /// <remarks>Without a body, over the budget: a property may have the id all the same, and its waiter is told by it.</remarks>
    protected override string? ResponseIdOf(AzureServiceBusTransportDelivery delivery)
        => AzureServiceBusCorrelationIdExtractor.Extract(delivery, _ingress.IsOverInboundBudget(delivery.Body) ? string.Empty : delivery.Body, Options);

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(AzureServiceBusTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Body, delivery.ResponseId ?? ResponseIdOf(delivery));
}
