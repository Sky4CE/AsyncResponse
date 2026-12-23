using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncResponse.Transports.AzureServiceBus;

internal abstract class AzureServiceBusSubscriberService : BackgroundService
{
    private readonly IAzureServiceBusClient _client;

    /// <summary>The worker role's host-stop intake gate; <c>null</c> for the response role, which is never gated.</summary>
    private readonly WorkerIntakeGate? _intakeGate;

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

    /// <summary>Host stop has begun and this is the worker subscriber: take no new delivery.</summary>
    private bool IntakeClosed => _intakeGate?.IsClosed == true;

    protected AzureServiceBusAsyncResponseOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Clocks the lock renewal, the pause before a retry and the stop budget; replaced by tests to drive them virtually.</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>Whether messages stay locked while they are handled, and their locks are renewed meanwhile.</summary>
    private bool RenewsLocks => SubscriberOptions is { AckMode: AzureServiceBusAckMode.AckAfterHandlerCompletes, LockRenewalInterval: not null };

    protected abstract string QueueName { get; }
    protected abstract AzureServiceBusSubscriberOptions SubscriberOptions { get; }
    protected abstract AzureServiceBusSubscriberRole SubscriberRole { get; }
    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(AzureServiceBusTransportDelivery delivery, CancellationToken cancellationToken);

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>: since
    /// Microsoft.Extensions.Hosting.Abstractions 10.0.0, <c>BackgroundService.StartAsync</c> no
    /// longer runs <c>ExecuteAsync</c> inline, so a throw there surfaces only through the host's
    /// background-exception handling — or never, when a fast stop discards the queued work —
    /// instead of failing host startup synchronously.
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
                "Azure Service Bus {Role} subscriber for {Queue} prefetches {PrefetchCount} message(s) in AckAfterHandlerCompletes mode: buffered messages are locked but never renewed while they wait behind the running handler, so a slow handler lets their locks expire and they run twice. At most {MostWaiting} failed message(s) at a time wait for their RedeliveryDelay, any other is retried at once. Keep PrefetchCount × handler latency well under the queue's LockDuration, or set PrefetchCount = 0.",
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

        // The dispatcher outlives the supervised attempts below (SQS/Pub-Sub/NATS parity). In
        // complete-after-enqueue mode it holds work Service Bus already COMPLETED, and disposing
        // it runs the stop-time drain — so scoped to one attempt, any receive fault that outlived
        // the SDK's retries (throttling, a communication problem) on a host that was NOT stopping
        // paused consumption for the drain budget and then surfaced the still-queued work as
        // lapsed, work Service Bus can never redeliver. It captures nothing per attempt: every
        // settlement runs inside HandleAsync against the delivery's own receiver, so only host
        // stop drains it.
        await using var dispatcher = AzureServiceBusMessageDispatcher.Create(
            HandleMessageAsync,
            Options,
            SubscriberOptions,
            Logger,
            queue,
            SubscriberRole);

        await SubscriberSupervisor.RunAsync(
            ct => RunSubscriberAsync(queue, dispatcher, ct),
            stoppingToken,
            failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
            (ex, retryDelay) => Logger.LogWarning(
                ex,
                "Azure Service Bus subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.",
                queue,
                SubscriberRole,
                retryDelay),
            healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay)).ConfigureAwait(false);
    }

    private async Task RunSubscriberAsync(string queue, AzureServiceBusMessageDispatcher dispatcher, CancellationToken stoppingToken)
    {
        await using var receiver = _client.CreateReceiver(queue, SubscriberOptions);

        // SafeLog: a throwing logging provider here failed every supervised attempt before its
        // first receive, so the subscriber retried forever and consumed nothing.
        SafeLog.Try(() => Logger.LogInformation(
            "Azure Service Bus subscriber started. Queue: {Queue}. Role: {Role}. AckMode: {AckMode}.",
            queue,
            SubscriberRole,
            SubscriberOptions.AckMode));

        // Service Bus locks — and, once a lock lapses, counts — every message a receive hands over,
        // not the one a handler starts. ACK-after-handler works a batch serially, so every worker
        // job received behind a handler that kills the process (stack overflow, OOM, FailFast)
        // came back with its DeliveryCount bumped without ever having run, eating healthy
        // batch-mates' MaxDeliveryAttempts budget, and a long handler kept up to
        // MaxMessagesPerReceive - 1 jobs locked under the heartbeat while idle peers could have run
        // them. One message per receive leaves the rest on the entity, where any peer can take it
        // (NATS parity). Early ACK settles each message as it is accepted, so it keeps the batch.
        // The response subscriber keeps it too — one receive round trip per response would cut
        // response throughput — although its handler is not always short: a response whose
        // waiter is gone runs that correlation's recovery callbacks inline, retries included, so
        // with LockRenewalInterval = null slow callbacks can let batch-mates' locks lapse (a peer
        // then runs their callbacks too, each lapse counted). Callbacks are at-least-once by
        // contract; the default lock renewal covers the whole batch.
        var receiveSize = SubscriberOptions.AckMode is AzureServiceBusAckMode.AckAfterHandlerCompletes
            && SubscriberRole is AzureServiceBusSubscriberRole.Worker
                ? 1
                : Options.MaxMessagesPerReceive;

        // What the stop may spend, the way the validator counts it: one ShutdownTimeout for settling
        // the message in hand and handing the rest of its batch back, one for abandoning the messages
        // that wait for their retry and closing the receiver. Without lock renewal it counts a single
        // one, and they share it.
        var closeBudget = new StopBudget(Options.ShutdownTimeout, Clock);
        var settleBudget = RenewsLocks ? new StopBudget(Options.ShutdownTimeout, Clock) : closeBudget;
        var retries = new AzureServiceBusRetryHold(SubscriberOptions.RedeliveryDelay, SubscriberOptions.PrefetchCount, Clock, Logger, queue);
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                // In early-ACK mode, receiving while the background queue is saturated would burn
                // DeliveryCount via queue-full abandons, so wait for free capacity and never request
                // more messages than the dispatcher can accept.
                await dispatcher.WaitForCapacityAsync(stoppingToken).ConfigureAwait(false);
                await retries.WaitForRoomAsync(stoppingToken).ConfigureAwait(false);

                // Host stop has begun (ApplicationStopping), and the worker subscriber — registered
                // first, so stopped last — would keep receiving until its own stop: every flow
                // wake-up the engine's hand-overs had just published for a live replica, taken
                // here, reached its first timer on this stopping host and was handed back again —
                // under early ACK already completed, so lost. Checked before every receive (and
                // before every dispatch, in DispatchBatchAsync); the hand-back latch below stays as
                // the fallback for a host that registers no lifetime.
                if (IntakeClosed)
                {
                    await StopReceivingUntilStoppedAsync(queue, "the host is stopping", stoppingToken).ConfigureAwait(false);
                    return;
                }

                var maxMessages = Math.Min(receiveSize, dispatcher.FreeCapacity);

                var messages = await receiver.ReceiveMessagesAsync(
                    maxMessages,
                    Options.ReceiveWaitTime,
                    stoppingToken).ConfigureAwait(false);

                if (await DispatchBatchAsync(dispatcher, messages, queue, retries, settleBudget, stoppingToken).ConfigureAwait(false))
                {
                    // The flow engine handed a delivery back: ApplicationStopping has fired and
                    // this subscriber's own stop is next. Every job received from now on would be
                    // interrupted the same way and left locked for a whole LockDuration — among
                    // them the wake-ups the engine hands over for a replica still running to take
                    // at once. So stop receiving for the rest of the attempt (Redis/NATS rule) and
                    // wait for the stop.
                    await StopReceivingUntilStoppedAsync(
                        queue,
                        "the flow engine handed a delivery back because the host is stopping",
                        stoppingToken).ConfigureAwait(false);
                    return;
                }
            }
        }
        finally
        {
            // Whenever the host stop ends the attempt — an OCE out of the receive, or the loop
            // condition after a batch whose handler outlived the stop — close under the budget
            // the validator sums for it. Left to `await using`, ServiceBusReceiver.DisposeAsync
            // closes with no token at all, so a namespace stalling the link drain held the stop
            // past the host budget — and, after a receive fault, the retry. Bounded here, the later
            // dispose waits for nothing: the receiver is closed, or its close has been given up.
            // The messages waiting for their retry go first: their abandons need this receiver open.
            var budget = stoppingToken.IsCancellationRequested ? closeBudget : new StopBudget(Options.ShutdownTimeout, Clock);
            await retries.AbandonAllAsync(budget.Remaining()).ConfigureAwait(false);
            await CloseReceiverAsync(receiver, queue, budget.Remaining()).ConfigureAwait(false);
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

    private async Task CloseReceiverAsync(IAzureServiceBusReceiver receiver, string queue, TimeSpan budget)
    {
        var shutdown = new CancellationTokenSource(budget, Clock);
        try
        {
            // The token bounds the link drain, the one step the SDK waits for; WaitAsync also
            // covers a close that ignores its token. Called even with nothing left: only a close
            // given up here keeps the later `await using` dispose from waiting for the drain unbounded.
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
    /// Dispatches one received batch; returns <c>true</c> when the flow engine handed a delivery
    /// back because the host is stopping, which ends the batch the way the stop itself does.
    /// </summary>
    private async Task<bool> DispatchBatchAsync(
        AzureServiceBusMessageDispatcher dispatcher,
        IReadOnlyList<AzureServiceBusTransportDelivery> messages,
        string queue,
        AzureServiceBusRetryHold retries,
        StopBudget settleBudget,
        CancellationToken stoppingToken)
    {
        if (messages.Count == 0)
            return false;

        var progress = new BatchProgress(messages.Count);
        var next = 0;
        var handedBack = false;
        if (SubscriberOptions.AckMode is not AzureServiceBusAckMode.AckAfterHandlerCompletes
            || SubscriberOptions.LockRenewalInterval is not { } renewalInterval)
        {
            try
            {
                for (; next < messages.Count; next++)
                {
                    // The handler takes no token, so a stop cannot interrupt the message in hand —
                    // but it must not START the rest of the batch: every fresh handler runs against
                    // the host's shutdown budget, and in early-ACK mode every further enqueue
                    // completes work the drain budget may then have to refuse. From
                    // ApplicationStopping on the worker takes nothing new either: a message not yet
                    // dispatched is abandoned below — under early ACK never completed first.
                    if (stoppingToken.IsCancellationRequested || IntakeClosed)
                        break;

                    try
                    {
                        handedBack = await dispatcher.HandleAsync(
                                Track(messages[next], next, progress, retries, settleBudget, stoppingToken),
                                stoppingToken).ConfigureAwait(false)
                            is AzureServiceBusDispatchOutcome.HandedBack;
                    }
                    finally
                    {
                        progress.MarkSettled();
                    }

                    if (handedBack)
                        break;
                }
            }
            finally
            {
                // No renewal join to overlap here, so on the stop path the hand-back and the
                // receiver close after it share the ONE ShutdownTimeout the validator sums for
                // them — each taking a whole one overran the host budget by a ShutdownTimeout. A
                // hand-back while the subscriber is still live (a flow hand-back ended the batch)
                // keeps its own bound: the close comes later, with the stop.
                await HandBackUnstartedAsync(
                    messages,
                    Math.Max(next, progress.SettledCount),
                    queue,
                    stoppingToken.IsCancellationRequested ? settleBudget.Remaining() : Options.ShutdownTimeout).ConfigureAwait(false);
            }

            return handedBack;
        }

        // The batch is processed serially, so a slow handler lets the peek locks of the later (still
        // unsettled) messages expire and Service Bus redelivers them to a competing consumer while
        // they are still queued here — systematic duplicate processing. While the batch is in flight,
        // a background loop renews the lock of every unsettled message each interval.
        // NOT linked to the stop token: the handler in flight when the host stops keeps running
        // (it takes no token), and ending its renewal at that moment let its lock lapse under a
        // live handler — a peer then ran the same job a second time and the late Complete failed
        // with MessageLockLost. The renewal ends when the batch loop does (SQS/NATS parity).
        using var renewalCancellation = new CancellationTokenSource();
        var renewalTask = RenewLocksLoopAsync(messages, progress, renewalInterval, queue, renewalCancellation.Token);
        try
        {
            for (; next < messages.Count; next++)
            {
                // Same stop and intake rule as the renewal-free path above.
                if (stoppingToken.IsCancellationRequested || IntakeClosed)
                    break;

                try
                {
                    handedBack = await dispatcher.HandleAsync(
                            Track(messages[next], next, progress, retries, settleBudget, stoppingToken),
                            stoppingToken).ConfigureAwait(false)
                        is AzureServiceBusDispatchOutcome.HandedBack;
                }
                finally
                {
                    progress.MarkSettled();
                }

                if (handedBack)
                    break;
            }
        }
        finally
        {
            renewalCancellation.Cancel();

            // Hand back whatever never started — a stop, the intake gate, a flow hand-back, or a
            // handler that exited through the stop's cancellation, cut the batch short (NATS rule: a message whose
            // handler ran is past `next`). Started before the join below and bounded like it, so the
            // two overlap and spend one ShutdownTimeout, not two. At the stop that is the one the
            // settlement before them may have begun to spend, so the validator's sum stays true.
            var budget = stoppingToken.IsCancellationRequested ? settleBudget.Remaining() : Options.ShutdownTimeout;
            var handBack = HandBackUnstartedAsync(messages, Math.Max(next, progress.SettledCount), queue, budget);
            try
            {
                // Cancellation exits the sweep between messages, so this normally completes at once.
                // A renew still in flight does not hear it before the SDK's current try is over
                // (60 s), hence the bound: an unbounded await here would let a degraded namespace
                // hold the receive loop, and at shutdown the whole host budget.
                await renewalTask.WaitAsync(budget, Clock).ConfigureAwait(false);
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

            await handBack.ConfigureAwait(false);
        }

        return handedBack;
    }

    /// <summary>
    /// The delivery as the dispatcher settles it: every settlement is bounded once the subscriber is
    /// stopping (<see cref="StopBudget.SettleAsync"/>), a failed message waits for its retry instead of
    /// being abandoned at once (<see cref="AzureServiceBusRetryHold"/>), and the renewal sweep hears
    /// that a settlement is on its way.
    /// <para>
    /// Settlement runs inside <c>HandleAsync</c>, but the message counts as settled only after that
    /// returns, so a renewal beat racing the Complete found it still unsettled, renewed a lock the
    /// settle had just released and logged it as lost mid-processing — a false alarm on every such
    /// race. A Complete or DeadLetter does not stop the renewing: the SDK waits 60 s on each try of a
    /// hanging one, as long as the default LockDuration, and a lock left to lapse meanwhile fails the
    /// next try with MessageLockLost — a finished, or given-up, job then runs again. An abandon does
    /// stop it: that job is to run again, and the wait before it never outlasts the lock.
    /// </para>
    /// </summary>
    private AzureServiceBusTransportDelivery Track(
        AzureServiceBusTransportDelivery delivery,
        int index,
        BatchProgress progress,
        AzureServiceBusRetryHold retries,
        StopBudget settleBudget,
        CancellationToken stoppingToken)
        => delivery with
        {
            CompleteAsync = () =>
            {
                progress.MarkSettlementSent(index);
                return settleBudget.SettleAsync(delivery.CompleteAsync(), "Completing the message", stoppingToken);
            },
            AbandonAsync = () =>
            {
                progress.SuppressRenewal(index);

                // Under early ACK this is a message the full background queue refused, not a failed one.
                return SubscriberOptions.AckMode is AzureServiceBusAckMode.AckAfterHandlerCompletes && retries.TryHold(delivery)
                    ? ValueTask.CompletedTask
                    : settleBudget.SettleAsync(delivery.AbandonAsync(), "Abandoning the message", stoppingToken);
            },
            DeadLetterAsync = (reason, description) =>
            {
                progress.MarkSettlementSent(index);
                return settleBudget.SettleAsync(delivery.DeadLetterAsync(reason, description), "Dead-lettering the message", stoppingToken);
            }
        };

    /// <summary>
    /// Abandons the batch messages that were never started, so a peer can take them at once.
    /// Left alone they stay locked for the rest of their lock although nothing is processing them,
    /// stalling that work on every rolling deploy; the abandon counts the one delivery that lock
    /// expiry would have counted anyway. Best-effort and bounded by <paramref name="budget"/>: a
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
                    (Logger, ex, delivery.MessageId, queue),
                    static state => state.Logger.LogWarning(
                        state.ex,
                        "Failed to hand unstarted Azure Service Bus message {MessageId} back to {Queue}; it redelivers when its lock lapses.",
                        state.MessageId,
                        state.queue));
            }
        }
    }

    private async Task RenewLocksLoopAsync(
        IReadOnlyList<AzureServiceBusTransportDelivery> messages,
        BatchProgress progress,
        TimeSpan renewalInterval,
        string queue,
        CancellationToken cancellationToken)
    {
        // A failed renew is repeated soon, not a whole interval later: at the documented settings only
        // two or three beats fit into a lock.
        var failures = new int[messages.Count];
        var wait = renewalInterval;
        try
        {
            while (true)
            {
                await Task.Delay(wait, Clock, cancellationToken).ConfigureAwait(false);
                wait = renewalInterval;

                // Renew from the first unsettled message onward: that covers the message currently in
                // the handler plus everything still waiting its turn. A message being abandoned is
                // skipped (re-read per message: the handler loop moves on while the sweep renews one
                // RPC at a time); one being completed or dead-lettered is renewed until that has
                // returned. A renewal that comes after the settle RPC merely fails, and is logged
                // only at Debug — nothing is lost.
                for (var i = progress.SettledCount; i < messages.Count; i++)
                {
                    // The batch finished or the subscriber is stopping: exit quietly between messages
                    // instead of spending another attempt on each remaining renew.
                    if (cancellationToken.IsCancellationRequested)
                        return;

                    if (i < progress.SettledCount || progress.IsRenewalSuppressed(i))
                        continue;

                    var message = messages[i];
                    try
                    {
                        await RenewLockAsync(message, renewalInterval, cancellationToken).ConfigureAwait(false);
                        failures[i] = 0;
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        // Our token interrupted the in-flight renew; not a renewal failure.
                        return;
                    }
                    catch (Exception ex) when (IsSettling(progress, i, cancellationToken))
                    {
                        // The renew raced the handler's own settlement, or the batch's end. Only a
                        // lost lock ends the renewal while the settlement is still on its way;
                        // anything else is worth another attempt.
                        if (ex is ServiceBusException { Reason: ServiceBusFailureReason.MessageLockLost })
                            progress.SuppressRenewal(i);
                        else
                            wait = SoonerOf(wait, HoldRenewalPace.RetryDelay(++failures[i], renewalInterval, message.LockLeft(Clock)));
                        SafeLog.Try(
                            (Logger, ex, message.MessageId, queue),
                            static state => state.Logger.LogDebug(
                                state.ex,
                                "Renewing the lock of Azure Service Bus message {MessageId} on {Queue} failed after its settlement had begun; the outcome of the settlement decides whether it redelivers.",
                                state.MessageId,
                                state.queue));
                    }
                    catch (ServiceBusException ex) when (ex.Reason is ServiceBusFailureReason.MessageLockLost)
                    {
                        // Definitive, not transient: a lost lock token can never be renewed again,
                        // and the message stays unsettled until its handler returns — hours, for an
                        // awaited durable-flow step. Say so once and stop asking (SQS ceiling
                        // parity) instead of spending a failing RPC ahead of the healthy messages,
                        // plus a warning, on every remaining beat.
                        progress.SuppressRenewal(i);
                        SafeLog.Try(
                            (Logger, ex, message.MessageId, queue),
                            static state => state.Logger.LogWarning(
                                state.ex,
                                "The lock of Azure Service Bus message {MessageId} on {Queue} is lost and can no longer be renewed; Service Bus redelivers it while it is still being processed (at-least-once preserved). Renewal stops for this message.",
                                state.MessageId,
                                state.queue));
                    }
                    catch (Exception ex)
                    {
                        // Only the first failure in a row is a warning: an outage repeats it per attempt.
                        var retryDelay = HoldRenewalPace.RetryDelay(++failures[i], renewalInterval, message.LockLeft(Clock));
                        wait = SoonerOf(wait, retryDelay);
                        SafeLog.Try(
                            (Logger, Level: failures[i] == 1 ? LogLevel.Warning : LogLevel.Debug, ex, message.MessageId, queue, retryDelay),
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
        }
        catch (OperationCanceledException)
        {
            // The batch finished or the subscriber is stopping.
        }
    }

    /// <summary>
    /// One attempt to renew a lock, given up after one interval, or sooner when little is left of the
    /// lock: the SDK looks at a token only between its own tries of 60 s each, so a renew the namespace
    /// never answers would last as long as the lock it was to extend. The end of the batch reaches the
    /// call through its token as well, but does not end the wait for it; the join after the batch does.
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

    private static TimeSpan SoonerOf(TimeSpan first, TimeSpan second) => first < second ? first : second;

    /// <summary>
    /// Whether a failed renew of the message at <paramref name="index"/> merely raced its end: the
    /// handler has begun settling it (or already has), or the batch is over. Read at failure time —
    /// the sweep's own lock-lost mark is set only after this check.
    /// </summary>
    private static bool IsSettling(BatchProgress progress, int index, CancellationToken cancellationToken)
        => index < progress.SettledCount
            || progress.IsSettlementSent(index)
            || progress.IsRenewalSuppressed(index)
            || cancellationToken.IsCancellationRequested;

    private sealed class BatchProgress(int batchSize)
    {
        private readonly bool[] _renewalSuppressed = new bool[batchSize];
        private readonly bool[] _settlementSent = new bool[batchSize];
        private int _settledCount;

        public int SettledCount => Volatile.Read(ref _settledCount);

        public void MarkSettled() => Interlocked.Increment(ref _settledCount);

        /// <summary>
        /// Marks the message at <paramref name="index"/> as beyond renewal — its lock lost, or its
        /// job being abandoned; the sweep leaves it alone.
        /// </summary>
        public void SuppressRenewal(int index) => Volatile.Write(ref _renewalSuppressed[index], true);

        public bool IsRenewalSuppressed(int index) => Volatile.Read(ref _renewalSuppressed[index]);

        /// <summary>
        /// Marks that the Complete or DeadLetter of the message at <paramref name="index"/> is on its
        /// way. Read only to judge a renewal that failed; it does not stop the renewing.
        /// </summary>
        public void MarkSettlementSent(int index) => Volatile.Write(ref _settlementSent[index], true);

        public bool IsSettlementSent(int index) => Volatile.Read(ref _settlementSent[index]);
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
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, client, logger, new WorkerIntakeGate(hostLifetime))
    {
        _ingress = ingress;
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
        ILogger<AzureServiceBusResponseIngressSubscriber> logger)
        : base(options, client, logger)
    {
        _ingress = ingress;
    }

    protected override string QueueName
        => AzureServiceBusOptionsValidator.Required(Options.ResponseQueue, nameof(Options.ResponseQueue));

    protected override AzureServiceBusSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override AzureServiceBusSubscriberRole SubscriberRole => AzureServiceBusSubscriberRole.ResponseIngress;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(AzureServiceBusTransportDelivery delivery, CancellationToken cancellationToken)
    {
        var correlationId = !_ingress.IsOverInboundBudget(delivery.Body)
            ? AzureServiceBusCorrelationIdExtractor.Extract(delivery, delivery.Body, Options)
            : null;
        return _ingress.HandleResponseMessageAsync(delivery.Body, correlationId);
    }
}
