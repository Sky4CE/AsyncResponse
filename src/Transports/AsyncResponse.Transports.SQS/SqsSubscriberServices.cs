using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;

namespace AsyncResponse.Transports.SQS;

internal abstract class SqsSubscriberService : BackgroundService
{
    private readonly ISqsClient _client;

    /// <summary>The worker role's host-stop intake gate; <c>null</c> for the response role, which is never gated.</summary>
    private readonly WorkerIntakeGate? _intakeGate;

    private readonly RenewalFailures _renewalFailures = new();
    private readonly RenewalFailures _settlementFailures = new();

    /// <summary>Whether the queue has been asked for its redrive policy. Only the subscriber's own loop touches it.</summary>
    private bool _askedForRedrivePolicy;

    protected SqsSubscriberService(
        IOptions<SqsAsyncResponseOptions> options,
        ISqsClient client,
        ILogger logger,
        WorkerIntakeGate? intakeGate = null)
    {
        Options = options.Value;
        SqsOptionsValidator.ValidateCommon(Options);
        _client = client;
        Logger = logger;
        _intakeGate = intakeGate;
    }

    protected SqsAsyncResponseOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }

    /// <summary>Clocks the visibility renewal, the 12-hour in-flight ceiling and the stop budget; replaced by tests to drive them virtually.</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>How long the way of an answer may take, for a receive that is under way when the intake closes.</summary>
    private static readonly TimeSpan AnswerTime = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long a receive waits for a message where messages come, and the first one of an attempt, whose answer tells
    /// whether SQS answers at all. SQS counts in whole seconds.
    /// </summary>
    private static readonly TimeSpan ShortestPoll = TimeSpan.FromSeconds(1);

    /// <summary>For how long nothing has come before a receive waits a second longer.</summary>
    private static readonly TimeSpan QuietPerSecondOfPoll = TimeSpan.FromSeconds(30);

    /// <summary>What SQS gives a queue whose visibility timeout nobody has set.</summary>
    private static readonly TimeSpan DefaultVisibility = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long a renewal extends the visibility of a response where the options do not say. Longer than
    /// <see cref="DefaultVisibility"/>: SQS may be out of reach when the next one is due.
    /// </summary>
    private static readonly TimeSpan ResponseVisibility = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How often the visibility of a message is renewed, and how far; <c>null</c> for not at all. Responses are always renewed.
    /// Most are settled long before the first renewal. But a recovery callback may wait for another response, for as long as it
    /// likes: delivered again meanwhile, the response it was called for calls it once more on another replica, or passes for
    /// the one it waits for.
    /// </summary>
    private (TimeSpan Interval, TimeSpan Visibility)? Renewal
    {
        get
        {
            if (SubscriberOptions is { VisibilityRenewalInterval: { } interval, VisibilityTimeout: { } configured })
                return (interval, configured);
            if (SubscriberRole is SqsSubscriberRole.Worker)
                return null;

            var visibility = SubscriberOptions.VisibilityTimeout ?? ResponseVisibility;
            return (visibility / 4, visibility);
        }
    }

    // The responses that this process works on, by message id, each with the delivery that is in hand.
    private readonly ConcurrentDictionary<string, SqsTransportDelivery> _responsesInHand = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether a delivery is to be handled. Not a response that is in hand here already, because its visibility could not be
    /// renewed: published again it might pass for the next answer to its id, for which its own recovery callback waits. It
    /// comes once more when this delivery's visibility is over, and finds nobody then.
    /// </summary>
    private bool TakesInHand(SqsTransportDelivery delivery, string queue)
    {
        if (SubscriberRole is SqsSubscriberRole.Worker || delivery.MessageId.Length == 0 || _responsesInHand.TryAdd(delivery.MessageId, delivery))
            return true;

        SafeLog.Try(
            (Logger, delivery.MessageId, queue, delivery.ReceiveCount),
            static state => state.Logger.LogDebug(
                "SQS message {MessageId} on {Queue} has come again (receive {ReceiveCount}) while this process still works on it. It is left to the delivery in hand.",
                state.MessageId,
                state.queue,
                state.ReceiveCount));
        return false;
    }

    private void LetGo(SqsTransportDelivery delivery) => _responsesInHand.TryRemove(KeyValuePair.Create(delivery.MessageId, delivery));

    /// <summary>
    /// How long the receive that is under way when the intake closes may go on. Set by tests whose receives never end by
    /// themselves, or whose stops need not wait. They do hear that they have been given up, so then their end is waited for,
    /// however slow the machine is.
    /// </summary>
    internal TimeSpan? LastReceiveLimit { get; set; }

    /// <summary>
    /// The poll of the next receive, after <paramref name="quiet"/> without a message. SQS does not notice that the caller
    /// of a poll has gone: until the poll is over it gives it the next message all the same, which nobody sees then until its
    /// visibility timeout is over. So a stop has to wait for the end of its poll, and only a short one lets it. Long ones
    /// save requests where nothing comes, and there they have next to nothing to lose.
    /// </summary>
    private TimeSpan PollAfter(TimeSpan quiet)
    {
        var poll = TimeSpan.FromSeconds(Math.Floor(quiet / QuietPerSecondOfPoll));
        if (poll < ShortestPoll)
            poll = ShortestPoll;
        return poll < Options.ReceiveWaitTime ? poll : Options.ReceiveWaitTime;
    }

    /// <summary>
    /// How long a receive may go on whose <paramref name="poll"/> began at <paramref name="started"/>: until that is over and
    /// the answer is here. Where that takes more than half of what the stop has, it is not waited for, but an answer that is
    /// on its way already is. Giving back what the receive brings needs the other half.
    /// </summary>
    private TimeSpan LastReceivePatience(TimeSpan poll, long started)
    {
        if (LastReceiveLimit is { } limit)
            return limit;

        var half = Options.ShutdownTimeout / 2;
        var left = TimeSpan.FromSeconds(Math.Ceiling(poll.TotalSeconds)) - Clock.GetElapsedTime(started);
        var whole = left > TimeSpan.Zero ? left + AnswerTime : AnswerTime;
        return whole <= half ? whole : AnswerTime < half ? AnswerTime : half;
    }

    protected abstract string QueueName { get; }
    protected abstract SqsSubscriberOptions SubscriberOptions { get; }
    protected abstract SqsSubscriberRole SubscriberRole { get; }
    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(SqsTransportDelivery delivery, CancellationToken cancellationToken);

    /// <summary>
    /// Validates the subscriber options here, so that a bad one fails the host's start. At the top
    /// of <c>ExecuteAsync</c> it would not: from Microsoft.Extensions.Hosting.Abstractions 10.0.0
    /// on, <c>BackgroundService.StartAsync</c> only queues that method, and a throw there surfaces
    /// only through the host's background-exception handling, or never, when a fast stop discards
    /// the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        _ = QueueName; // Resolving the name enforces its Required check at startup too.
        SqsMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var queue = QueueName;
        using var state = States?.Add("aws_sqs", SubscriberRole is SqsSubscriberRole.Worker ? "worker" : "response", queue);
        if (_intakeGate is { } gate)
            await gate.WaitUntilOpenAsync(state, Logger, Clock, stoppingToken).ConfigureAwait(false);

        // The one ShutdownTimeout the validator counts for the stop: the receive that is under way then, settling what
        // is in hand, handing back what never started and joining the renewals share it. So its clock starts with the
        // stop itself, on the thread that stops the subscriber.
        var stopBudget = new StopBudget(Options.ShutdownTimeout, Clock);
        using var stopStartsTheClock = stoppingToken.UnsafeRegister(static budget => ((StopBudget)budget!).Remaining(), stopBudget);

        // The dispatcher outlives the supervised attempts below: under early ACK it holds jobs that SQS has
        // already deleted, and disposing it runs the stop-time drain. A receive fault (throttling, a network
        // blip) must not drain them on a host that goes on running. It captures nothing per attempt.
        await using var dispatcher = SqsMessageDispatcher.Create(
            CountsPlaces ? (delivery, token) => HandleThroughTheStopAsync(delivery, stopBudget, token) : HandleMessageAsync,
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
                ct => RunSubscriberAsync(queue, dispatcher, slots, intake, stopBudget, state, ct),
                stoppingToken,
                failures => AsyncResponseRetry.Backoff(
                    failures,
                    Options.SubscriberRetryBaseDelay,
                    Options.SubscriberRetryMaxDelay),
                (level, ex, retryDelay) => Logger.Log(
                    level,
                    ex,
                    "SQS subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.",
                    queue,
                    SubscriberRole,
                    retryDelay),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                state: state).ConfigureAwait(false);
        }
        finally
        {
            state?.Paused();

            // The handlers take no token, so only their return, or the end of the host's budget, ends this wait.
            if (slots is not null)
                await slots.WhenAllEndedAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Whether deliveries are worked on in <see cref="DeliverySlots"/>. Not under early ACK, where the
    /// dispatcher's background workers run the handlers.
    /// </summary>
    private bool CountsPlaces => SubscriberOptions.AckMode is SqsAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// How many messages of one queue SQS lets be received and not deleted at a time. With as many flows waiting it hands out
    /// nothing more, so the limit that the health check goes by has to be one less.
    /// </summary>
    private const int MostInFlight = 120_000;

    private DeliverySlots CreateSlots(string queue, SubscriberState? state)
    {
        var isWorker = SubscriberRole is SqsSubscriberRole.Worker;

        // Without renewal the message of a waiting flow comes back whenever its visibility lapses, to this
        // subscriber too once it goes on receiving. The engine puts it off with a delayed copy, which a FIFO
        // queue does not take. There it would come straight back for as long as the flow waits, and go round
        // ahead of the jobs that the flow has made room for. So such a flow keeps its place.
        var keepsPlace = isWorker && SqsQueueAddress.IsFifo(queue) && SubscriberOptions.VisibilityRenewalInterval is null;
        var limit = keepsPlace ? 0 : SubscriberOptions.MaxWaitingJobs;
        Action<int>? report = keepsPlace
            ? _ => SafeLog.Try(
                (Logger, queue),
                static s => s.Logger.LogWarning(
                    "A durable flow waits in process and holds up the jobs behind it on the FIFO queue {Queue}, as every flow that waits does while {Option} is not set. Set it, or use a standard queue for durable flows.",
                    s.queue,
                    $"{nameof(SqsAsyncResponseOptions.WorkerSubscriber)}.{nameof(SqsSubscriberOptions.VisibilityRenewalInterval)}"))
            : limit > 0
                ? waiting => DeliverySlots.WarnThatManyWait(
                    Logger,
                    $"the SQS queue {queue}",
                    $"{(isWorker ? nameof(SqsAsyncResponseOptions.WorkerSubscriber) : nameof(SqsAsyncResponseOptions.ResponseSubscriber))}.{nameof(SqsSubscriberOptions.MaxWaitingJobs)}",
                    limit,
                    waiting)
                : null;
        var slots = new DeliverySlots(SubscriberOptions.MaxConcurrency, limit, report);
        if (state is not null && isWorker)
            (state.CountWaitingFlows, state.WaitingLimit) = (() => slots.Waiting, Math.Min(limit, MostInFlight - 1));
        return slots;
    }

    private async Task RunSubscriberAsync(
        string queue,
        SqsMessageDispatcher dispatcher,
        DeliverySlots? slots,
        DeliveryIntake intake,
        StopBudget stopBudget,
        SubscriberState? state,
        CancellationToken stoppingToken)
    {
        // A queue configured by name resolves through GetQueueUrl; failures here (queue not yet
        // provisioned, endpoint still starting) surface to the retry loop above.
        var queueUrl = SqsQueueAddress.IsUrl(queue)
            ? queue
            : await _client.GetQueueUrlAsync(queue, stoppingToken).ConfigureAwait(false);

        SafeLog.Try(() => Logger.LogInformation(
            "SQS subscriber started. Queue: {Queue}. Role: {Role}. AckMode: {AckMode}.",
            queue,
            SubscriberRole,
            SubscriberOptions.AckMode));

        if (slots is not null && !_askedForRedrivePolicy)
        {
            _askedForRedrivePolicy = true;
            _ = CheckRedrivePolicyAsync(queueUrl, queue, dispatcher, stoppingToken);
        }

        // SQS counts every message a receive hands over (ApproximateReceiveCount) and starts its in-flight
        // clock at the receive, not when a handler starts. So an ACK-after-handler subscriber asks for no more
        // than can start right away: a handler that kills the process (stack overflow, OOM, FailFast) then costs
        // only those a receive that were running beside it, no job spends its visibility waiting behind others,
        // and the rest stays on the queue, where any peer can take it. Early ACK deletes each message as it is
        // accepted, so it takes as many as its queue has room for.
        //
        // On a FIFO queue the worker takes one at a time, however many places it has: SQS gives out nothing more of
        // a message group while one of its messages is in flight, but one receive may bring several of a group.
        var receiveSize = SubscriberRole is SqsSubscriberRole.Worker && slots is not null && SqsQueueAddress.IsFifo(queue)
            ? 1
            : Options.MaxMessagesPerReceive;
        var quiet = TimeSpan.Zero;
        var emptyShortPolls = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            // Never request more messages than can be started, or under early ACK queued, right away: SQS
            // counts every receive toward the queue's redrive policy.
            var hasRoom = slots?.WaitForRoomAsync(stoppingToken) ?? dispatcher.WaitForCapacityAsync(stoppingToken).AsTask();
            await SubscriberState.WaitForRoomAsync(state, hasRoom).ConfigureAwait(false);

            if (stoppingToken.IsCancellationRequested)
                break;

            // The worker subscriber is registered first, so it stops last. Until its own stop it receives
            // nothing more once the host is stopping: among what it would take are the wake-ups that the flow
            // engine has just published for a replica that goes on running.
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

            // Stamped BEFORE the call: the 12-hour in-flight ceiling counts from the broker-side
            // receive, which happens somewhere inside the long poll, so measuring from here can
            // only over-estimate a delivery's age — the safe direction for the renewal clamp.
            var receiveStarted = Clock.GetTimestamp();
            var request = new SqsReceiveRequest(queueUrl, Math.Min(receiveSize, room), PollAfter(quiet), SubscriberOptions.VisibilityTimeout);
            var deliveries = await intake.ReceiveAsync(
                givenUp => _client.ReceiveMessagesAsync(request, givenUp),
                () => LastReceivePatience(request.WaitTime, receiveStarted),
                Clock,
                LastReceiveLimit is null ? null : Timeout.InfiniteTimeSpan).ConfigureAwait(false);
            if (deliveries is null)
                continue; // the stop has begun

            state?.Receiving();
            quiet = deliveries.Count == 0 ? quiet + Clock.GetElapsedTime(receiveStarted) : TimeSpan.Zero;
            if (deliveries.Count == 0)
            {
                // A long poll holds an empty receive for the whole wait (any positive
                // ReceiveWaitTime reaches the wire as at least one second). Short polling —
                // ReceiveWaitTime = 0 — answers at once, so on an idle queue the loop would poll once per
                // network round trip: billed ReceiveMessage calls around the clock, per subscriber and
                // replica. So it backs off on the subscriber retry schedule, and starts over on the first
                // message.
                if (Options.ReceiveWaitTime == TimeSpan.Zero)
                {
                    var delay = AsyncResponseRetry.Backoff(++emptyShortPolls, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay);
                    await Task.Delay(delay, Clock, stoppingToken).ConfigureAwait(false);
                }

                continue;
            }

            emptyShortPolls = 0;
            var received = Clock.GetTimestamp();
            if (slots is null)
            {
                await EnqueueBatchAsync(dispatcher, deliveries, queue, intake, stopBudget, received, stoppingToken).ConfigureAwait(false);
                continue;
            }

            // Every delivery is started at once, so that its visibility is renewed from here on, also while it
            // waits for its turn.
            var started = new Task[deliveries.Count];
            for (var index = 0; index < deliveries.Count; index++)
            {
                var key = OrderKeyOf(deliveries[index]);
                var delivery = deliveries[index] with { ResponseId = key };
                started[index] = !TakesInHand(delivery, queue) ? Task.CompletedTask : slots.RunAsync(
                    () => HandleDeliveryAsync(dispatcher, delivery, queue, intake, stopBudget, receiveStarted, received, stoppingToken),
                    key,
                    stoppingToken);
            }

            await Task.WhenAll(started).ConfigureAwait(false);
        }
    }

    /// <summary>Parks the receive loop until this subscriber's own stop: nothing more is received.</summary>
    private async Task StopReceivingUntilStoppedAsync(string queue, string reason, CancellationToken stoppingToken)
    {
        SafeLog.Try(
            (Logger, SubscriberRole, queue, reason),
            static state => state.Logger.LogInformation(
                "SQS {Role} subscriber for {Queue} stops receiving: {Reason}.",
                state.SubscriberRole,
                state.queue,
                state.reason));
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(false);
    }

    /// <summary>
    /// How many receives a queue should allow at the least. A process that dies costs each message it holds one, and so does
    /// a stop that finds a message received and not started.
    /// </summary>
    private const int FewestReceives = 3;

    /// <summary>
    /// Asks the queue, once, how often it lets a message be received. The transport leaves that bound to the queue's redrive
    /// policy, which a queue does not have unless somebody gives it one. Runs beside the receive loop. Never throws.
    /// </summary>
    private async Task CheckRedrivePolicyAsync(string queueUrl, string queue, SqsMessageDispatcher dispatcher, CancellationToken stoppingToken)
    {
        string? policy;
        int? maxReceiveCount;
        try
        {
            policy = await AsyncResponseRetry.ExecuteAsync(
                token => _client.GetRedrivePolicyAsync(queueUrl, token),
                SqsWorkerTransport.IsWorthRepeating,
                maxAttempts: 8,
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(30),
                stoppingToken,
                Clock).ConfigureAwait(false);
            maxReceiveCount = string.IsNullOrWhiteSpace(policy) ? null : ReadMaxReceiveCount(policy);
        }
        catch (Exception ex)
        {
            if (stoppingToken.IsCancellationRequested)
                return;

            SafeLog.Try(
                (Logger, ex, queue, SubscriberRole),
                static state => state.Logger.LogWarning(
                    state.ex,
                    "The redrive policy of SQS queue {Queue} ({Role}) could not be read; that takes the right to sqs:GetQueueAttributes. Make sure that the queue has one, with a maxReceiveCount of at least 3: without it a message that fails every time is delivered again until SQS deletes it for its age, and no dead letter tells of it.",
                    state.queue,
                    state.SubscriberRole));
            return;
        }

        if (maxReceiveCount is not { } most)
        {
            SafeLog.Try(
                (Logger, queue, SubscriberRole),
                static state => state.Logger.LogWarning(
                    "SQS queue {Queue} ({Role}) has no redrive policy. A message that fails every time is delivered again until SQS deletes it for its age (4 days by default), and no dead letter tells of it. Give the queue a dead-letter queue, with a maxReceiveCount of at least 3.",
                    state.queue,
                    state.SubscriberRole));
            return;
        }

        dispatcher.MaxReceiveCount = most;
        if (most < FewestReceives)
        {
            SafeLog.Try(
                (Logger, queue, SubscriberRole, most),
                static state => state.Logger.LogWarning(
                    "SQS queue {Queue} ({Role}) moves a message to its dead-letter queue after {MaxReceiveCount} receive(s). A process that dies costs each message it holds one, and so does a stop that finds a message received and not started. So healthy jobs, responses and the wake-ups of waiting durable flows can end up there. Set maxReceiveCount to at least 3.",
                    state.queue,
                    state.SubscriberRole,
                    state.most));
        }
    }

    /// <summary>The bound in a redrive policy, which SQS returns as a number or in quotes.</summary>
    private static int ReadMaxReceiveCount(string policy)
    {
        using var json = JsonDocument.Parse(policy);
        var count = json.RootElement.GetProperty("maxReceiveCount");
        return count.ValueKind is JsonValueKind.String
            ? int.Parse(count.GetString()!, CultureInfo.InvariantCulture)
            : count.GetInt32();
    }

    /// <summary>
    /// What <paramref name="delivery"/> keeps its order by. One that cannot be read has none; its handler runs
    /// into the same, where a failure is dealt with.
    /// </summary>
    private string? OrderKeyOf(SqsTransportDelivery delivery)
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
    protected virtual string? ResponseIdOf(SqsTransportDelivery delivery) => null;

    /// <summary>
    /// The handler, for the dispatcher that settles after it. One that returns during the stop gets a whole
    /// budget for what is left to settle, however long it ran on.
    /// </summary>
    private async Task HandleThroughTheStopAsync(SqsTransportDelivery delivery, StopBudget stopBudget, CancellationToken stoppingToken)
    {
        try
        {
            await HandleMessageAsync(delivery, stoppingToken).ConfigureAwait(false);
        }
        finally
        {
            if (stoppingToken.IsCancellationRequested)
                stopBudget.Restart();
        }
    }

    /// <summary>
    /// Works on one delivery: waits for its turn, has it handled and settled, or gives it back when it is not
    /// to start any more. Its visibility is renewed for all of that time.
    /// </summary>
    private async Task HandleDeliveryAsync(
        SqsMessageDispatcher dispatcher,
        SqsTransportDelivery delivery,
        string queue,
        DeliveryIntake intake,
        StopBudget stopBudget,
        long receiveStarted,
        long received,
        CancellationToken stoppingToken)
    {
        VisibilityHold? hold = null;
        var renewing = Task.CompletedTask;

        // Not linked to the stop token: the handler keeps running when the host stops, since it takes no
        // token, and with its visibility left to lapse a peer would run the same job beside it.
        using var ended = new CancellationTokenSource();
        if (Renewal is { } renewal)
        {
            hold = new VisibilityHold();
            renewing = RenewVisibilityLoopAsync(delivery, hold, renewal.Interval, renewal.Visibility, queue, receiveStarted, received, ended.Token);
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
                        (Logger, delivery.MessageId, queue, patience),
                        static state => state.Logger.LogDebug(
                            "SQS message {MessageId} on {Queue} is made visible again: flows that went on have taken the places that were free when it was asked for, and it has waited {Patience} for its turn.",
                            state.MessageId,
                            state.queue,
                            state.patience));
                }

                handBack = HandBackUnstartedAsync([delivery], 0, hold, queue, StepBudget(stopBudget, stoppingToken));
            }
            else if (hold is { IsLost: true })
            {
                // SQS delivers it again, or has done so: started here as well, it would run twice.
                SafeLog.Try(
                    (Logger, delivery.MessageId, queue),
                    static state => state.Logger.LogInformation(
                        "SQS message {MessageId} on {Queue} is not started: it became visible again while it waited for its turn, and SQS delivers it once more.",
                        state.MessageId,
                        state.queue));
            }
            else
            {
                // SQS counts every receive, and nobody can set the count back: a flow would lose one for every
                // crash of a process it only waits in. Told so, the engine lets it wait under a fresh message. And the
                // receipt of the receive before is dead: on a FIFO queue each look at a flow that is alive costs one too.
                if (delivery.ReceiveCount > 1 && SubscriberRole is SqsSubscriberRole.Worker && DeliverySlot.Current is { } slot)
                    slot.IsRedelivery = slot.EarlierHoldIsGone = true;

                var outcome = await dispatcher.HandleAsync(Track(delivery, hold, queue, stopBudget, received, stoppingToken), stoppingToken).ConfigureAwait(false);
                if (outcome is SqsDispatchOutcome.HandedBack)
                    intake.Close();
            }
        }
        finally
        {
            LetGo(delivery);

            // Overlaps the hand-back, whose visibility change waits for a renewal still in flight.
            ended.Cancel();
            await JoinRenewalAsync(renewing, queue, StepBudget(stopBudget, stoppingToken)).ConfigureAwait(false);
            await handBack.ConfigureAwait(false);
        }
    }

    /// <summary>How long a job that was received for one of several places waits for it, once a flow that went on has taken that place.</summary>
    private static readonly TimeSpan PatienceForLostPlace = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long <paramref name="delivery"/> waits for its turn before it is given back. A response waits behind others to
    /// the same wait: given back it would only come again and wait as long, each time one receive closer to the dead-letter
    /// queue. So does a job in the only place there is, as long as its visibility is renewed.
    /// <para>
    /// With several places one receive brings several jobs, and flows that go on meanwhile can take the places of them all.
    /// Another replica may have room, so they go back soon. Not a second time, for the same reason.
    /// </para>
    /// </summary>
    private TimeSpan PatienceForTurn(SqsTransportDelivery delivery, VisibilityHold? hold)
    {
        if (SubscriberRole is not SqsSubscriberRole.Worker)
            return Timeout.InfiniteTimeSpan;
        if (SubscriberOptions.MaxConcurrency > 1 && delivery.ReceiveCount <= 1)
            return PatienceForLostPlace;

        return hold is not null ? Timeout.InfiniteTimeSpan : HoldRenewalPace.LongestWaitForTurn(SubscriberOptions.VisibilityTimeout);
    }

    /// <summary>How long a step after the handler is waited for: a whole <c>ShutdownTimeout</c>, or what the stop has left of its one.</summary>
    private TimeSpan StepBudget(StopBudget stopBudget, CancellationToken stoppingToken)
        => stoppingToken.IsCancellationRequested ? stopBudget.Remaining() : Options.ShutdownTimeout;

    /// <summary>
    /// Waits for the renewal of a message that has ended. The cancelled token reaches a
    /// <c>ChangeMessageVisibility</c> call in flight, so this normally completes at once. The limit is for
    /// an SDK call that does not hear it, in the middle of its own retries against a degraded endpoint:
    /// that would keep the place for the SDK's whole retry budget, and hold the host's stop.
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
                    "SQS visibility renewal for {Queue} ({Role}) did not stop within the shutdown budget ({ShutdownTimeout}); abandoning the renewal task.",
                    state.queue,
                    state.SubscriberRole,
                    state.budget));
        }
    }

    /// <summary>
    /// Early ACK: hands a received batch to the background queue, one message after the other, and makes
    /// visible again what the end of the intake leaves of it. Every further message would be deleted at SQS
    /// for a job that the drain may have to refuse.
    /// </summary>
    private async Task EnqueueBatchAsync(
        SqsMessageDispatcher dispatcher,
        IReadOnlyList<SqsTransportDelivery> deliveries,
        string queue,
        DeliveryIntake intake,
        StopBudget stopBudget,
        long received,
        CancellationToken stoppingToken)
    {
        var next = 0;

        // The visibility of all of them began with the receive, and nobody renews it. A delete that SQS did not take for
        // that long has used up the others' as well: they are delivered again by themselves, and somebody may have them
        // already. Neither started here nor given back, they run once.
        bool AreStillHeld() => Clock.GetElapsedTime(received) < 0.9 * (SubscriberOptions.VisibilityTimeout ?? DefaultVisibility);
        try
        {
            while (next < deliveries.Count && !intake.IsClosed && (next == 0 || AreStillHeld()))
            {
                var delivery = deliveries[next++];
                await dispatcher.HandleAsync(Track(delivery, hold: null, queue, stopBudget, received, stoppingToken), stoppingToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (AreStillHeld())
            {
                await HandBackUnstartedAsync(deliveries, next, hold: null, queue, StepBudget(stopBudget, stoppingToken)).ConfigureAwait(false);
            }
            else if (next < deliveries.Count)
            {
                SafeLog.Try(
                    (Logger, Left: deliveries.Count - next, queue),
                    static state => state.Logger.LogInformation(
                        "{Count} SQS message(s) received from {Queue} are not started: SQS did not take the delete of another one until their visibility was over. SQS delivers them again.",
                        state.Left,
                        state.queue));
            }
        }
    }

    /// <summary>
    /// The delivery as the dispatcher settles it. The delete is repeated while SQS does not take it
    /// (<see cref="DeleteAsync"/>), and every settlement is bounded once the subscriber is stopping
    /// (<see cref="StopBudget"/>). With renewal on (<paramref name="hold"/>)
    /// the delete also marks that it was sent: a beat racing it finds the message gone, which is its
    /// success, not a lost visibility to warn about. Renewing goes on until the delete has returned: a
    /// visibility left to lapse meanwhile lets a peer run the finished job again.
    /// </summary>
    private SqsTransportDelivery Track(
        SqsTransportDelivery delivery,
        VisibilityHold? hold,
        string queue,
        StopBudget stopBudget,
        long received,
        CancellationToken stoppingToken)
        => delivery with
        {
            DeleteAsync = () =>
            {
                hold?.MarkDeleteSent();
                return new ValueTask(DeleteAsync(delivery, DeleteBudget(hold, received), queue, stopBudget, stoppingToken));
            },
            ChangeVisibilityAsync = (visibility, token) =>
            {
                LetGo(delivery); // it may be back before this delivery has ended
                return stopBudget.SettleAsync(
                    hold is null
                        ? delivery.ChangeVisibilityAsync(visibility, token)
                        : ChangeVisibilityForGoodAsync(delivery, hold, visibility, token),
                    "Changing the visibility",
                    stoppingToken);
            }
        };

    /// <summary>
    /// How long a delete is worth repeating: for as long as the message is held here. With renewal on that is a whole
    /// visibility from now, and else what is left of the one from the receive. A queue's own visibility is not known; as
    /// long as SQS gives a new queue does no harm beyond it.
    /// </summary>
    private TimeSpan DeleteBudget(VisibilityHold? hold, long received)
    {
        if (SubscriberOptions.VisibilityTimeout is not { } visibility)
            return DefaultVisibility;

        return hold is null ? visibility - Clock.GetElapsedTime(received) : visibility;
    }

    /// <summary>
    /// Deletes a message whose job is done, and goes on trying while SQS cannot be reached or answers with an error of its
    /// own. The SDK's tries are over within a tenth of a second, and a message that is not deleted runs its job again, or
    /// ends up in the dead-letter queue as if it had failed.
    /// </summary>
    private Task DeleteAsync(SqsTransportDelivery delivery, TimeSpan budget, string queue, StopBudget stopBudget, CancellationToken stoppingToken)
        => SettlementRetry.RunAsync(
            () => delivery.DeleteAsync().AsTask(),
            SqsWorkerTransport.IsWorthRepeating,
            budget,
            Options.ShutdownTimeout,
            "Deleting the message",
            stoppingToken,
            Clock,
            (failure, failing) => SafeLog.Try(
                (Logger, Level: _settlementFailures.IsToBeWarnedAbout(Clock) ? LogLevel.Warning : LogLevel.Debug, failure, delivery.MessageId, queue, failing, budget),
                static state => state.Logger.Log(
                    state.Level,
                    state.failure,
                    "Deleting SQS message {MessageId} from {Queue} has been failing for {Elapsed}. Its job is done, and it is repeated for up to {Budget} in all: after that SQS delivers the message again.",
                    state.MessageId,
                    state.queue,
                    state.failing,
                    state.budget)),
            stopBudget.Remaining);

    /// <summary>
    /// A visibility change that must stay the last one of its message. The dispatcher's failure path
    /// shortens the visibility to <c>RedeliveryDelay</c> while the heartbeat still runs, so the suppression
    /// mark blocks future renewals, and the gate waits for one already in flight: its reply could otherwise
    /// overwrite the shorter delay.
    /// </summary>
    private async ValueTask ChangeVisibilityForGoodAsync(
        SqsTransportDelivery delivery,
        VisibilityHold hold,
        TimeSpan visibility,
        CancellationToken cancellationToken)
    {
        hold.SuppressRenewal();

        // Not the stop token: the handler in flight at the stop keeps running, so its failure can land after
        // the stop, and a token that has tripped already ends the wait even with the gate free. The retry
        // delay would be skipped, and the message sit out its full visibility. The time limit bounds it.
        if (!await hold.Gate.WaitAsync(Options.ShutdownTimeout, CancellationToken.None).ConfigureAwait(false))
            throw new TimeoutException("SQS visibility renewal did not settle before the retry-delay update budget elapsed.");
        try
        {
            await delivery.ChangeVisibilityAsync(visibility, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            hold.Gate.Release();
        }
    }

    /// <summary>
    /// Makes messages that were never started visible again at once: <paramref name="deliveries"/> from
    /// <paramref name="firstUnstarted"/> on. Left alone they stay invisible for the rest of their visibility
    /// timeout although nothing is processing them; the receive already counted toward the redrive policy
    /// either way. Best-effort, and waited for no longer than <paramref name="budget"/>: a message that
    /// cannot be handed back simply reappears when its visibility timeout lapses.
    /// </summary>
    private async Task HandBackUnstartedAsync(
        IReadOnlyList<SqsTransportDelivery> deliveries,
        int firstUnstarted,
        VisibilityHold? hold,
        string queue,
        TimeSpan budget)
    {
        if (firstUnstarted >= deliveries.Count)
            return;

        // The calls get a whole ShutdownTimeout even when the stop has less left to wait for them:
        // they are worth sending, and most land before the process ends.
        var callLimit = new CancellationTokenSource(Options.ShutdownTimeout, Clock);
        var releases = new Task[deliveries.Count - firstUnstarted];
        for (var index = firstUnstarted; index < deliveries.Count; index++)
            releases[index - firstUnstarted] = ReleaseAsync(deliveries[index]);

        try
        {
            await Task.WhenAll(releases).WaitAsync(budget, Clock).ConfigureAwait(false);
            callLimit.Dispose();
        }
        catch (TimeoutException)
        {
            // The source stays undisposed: the calls left behind still hold its token.
            SafeLog.Try(
                (Logger, queue, SubscriberRole, budget),
                static state => state.Logger.LogWarning(
                    "Handing unstarted SQS messages back to {Queue} ({Role}) did not finish within the shutdown budget ({ShutdownTimeout}); they reappear when their visibility timeout lapses.",
                    state.queue,
                    state.SubscriberRole,
                    state.budget));
        }

        async Task ReleaseAsync(SqsTransportDelivery delivery)
        {
            SemaphoreSlim? gate = null;
            try
            {
                if (hold is not null)
                {
                    // Same ordering rule as the retry delay: a renewal already in flight for this
                    // receipt must settle first, or its reply overwrites the release.
                    hold.SuppressRenewal();
                    await hold.Gate.WaitAsync(callLimit.Token).ConfigureAwait(false);
                    gate = hold.Gate;
                }

                await delivery.ChangeVisibilityAsync(TimeSpan.Zero, callLimit.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                SafeLog.Try(
                    (Logger, ex, delivery.MessageId, queue),
                    static state => state.Logger.LogWarning(
                        state.ex,
                        "Failed to hand unstarted SQS message {MessageId} back to {Queue}; it reappears when its visibility timeout lapses.",
                        state.MessageId,
                        state.queue));
            }
            finally
            {
                gate?.Release();
            }
        }
    }

    /// <summary>
    /// The visibility a renewal may still request for a delivery received
    /// <paramref name="inFlight"/> ago, or <c>null</c> once nothing is left. SQS never keeps a
    /// message invisible for more than 12 hours from its receive and REJECTS — it does not
    /// truncate — a <c>ChangeMessageVisibility</c> that would cross that, so an unclamped renewal
    /// fails on every beat from <c>12 h − VisibilityTimeout</c> onward and forfeits the tail of
    /// the ceiling. Rounded down to whole seconds because the adapter rounds requests up.
    /// </summary>
    internal static TimeSpan? ClampRenewalToInFlightCeiling(TimeSpan visibilityTimeout, TimeSpan inFlight)
    {
        var remaining = TimeSpan.FromSeconds(Math.Floor((SqsWorkerTransport.SqsMaxInFlightDuration - inFlight).TotalSeconds));
        if (remaining <= TimeSpan.Zero)
            return null;

        return visibilityTimeout < remaining ? visibilityTimeout : remaining;
    }

    /// <summary>
    /// Renews the invisibility of one message until <paramref name="cancellationToken"/> says that it has
    /// ended, or nothing can extend it any more.
    /// </summary>
    private async Task RenewVisibilityLoopAsync(
        SqsTransportDelivery delivery,
        VisibilityHold hold,
        TimeSpan renewalInterval,
        TimeSpan visibilityTimeout,
        string queue,
        long receiveStarted,
        long received,
        CancellationToken cancellationToken)
    {
        // When the current invisibility began: as the receive returned (receiveStarted can be a whole long
        // poll older), then with the start of the last renewal that went through. How long it is, the receive
        // does not say where it is the queue's own.
        var invisibleSince = received;
        var invisibleFor = SubscriberOptions.VisibilityTimeout ?? DefaultVisibility;
        TimeSpan VisibilityLeft() => invisibleFor - Clock.GetElapsedTime(invisibleSince);

        // A failed renewal is repeated soon, not a whole interval later: only two or three beats fit
        // into a visibility timeout.
        var failuresInARow = 0;
        var wait = renewalInterval;
        try
        {
            while (true)
            {
                await Task.Delay(wait, Clock, cancellationToken).ConfigureAwait(false);
                wait = renewalInterval;

                // A handled message is renewed until its delete has returned; a renewal that comes after the
                // delete merely fails, and is logged only at Debug. A failed message was not deleted, so its
                // receipt stays valid, and its visibility is the retry delay now: a late renewal would
                // succeed and stretch that to the full visibility timeout.
                if (hold.IsRenewalSuppressed)
                    return;

                try
                {
                    // Bounded: a call on a dead pooled connection otherwise takes the SDK's whole time limit
                    // for a try, 30 seconds or more, by which the visibility it was to extend may have ended.
                    var attemptStarted = Clock.GetTimestamp();
                    var ceilingReached = await BoundedCall.RunAsync(
                        givenUp => ExtendVisibilityAsync(delivery, hold, visibilityTimeout, receiveStarted, givenUp, cancellationToken),
                        HoldRenewalPace.AttemptLimit(renewalInterval, VisibilityLeft()),
                        "Renewing the visibility",
                        CancellationToken.None,
                        Clock).ConfigureAwait(false);
                    invisibleSince = attemptStarted;
                    invisibleFor = visibilityTimeout;
                    failuresInARow = 0;
                    if (ceilingReached)
                    {
                        // The ceiling, not a renewal fault: nothing can extend this delivery any further, so
                        // say so once instead of logging a rejected renewal on every remaining beat.
                        SafeLog.Try(
                            (Logger, delivery.MessageId, queue),
                            static state => state.Logger.LogWarning(
                                "SQS message {MessageId} on {Queue} has reached the 12-hour SQS in-flight ceiling; its visibility cannot be extended further and SQS will redeliver it while its handler is still running.",
                                state.MessageId,
                                state.queue));
                        return;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Our token interrupted the in-flight renewal; not a renewal failure.
                    return;
                }
                catch (Exception ex) when (hold.IsDeleteSent || hold.IsRenewalSuppressed || cancellationToken.IsCancellationRequested)
                {
                    // The beat raced the message's own end: its delete, or the retry delay that now owns its
                    // visibility. Only a receipt that is gone ends the renewal while the delete is still on
                    // its way; anything else is worth another attempt.
                    SafeLog.Try(
                        (Logger, ex, delivery.MessageId, queue),
                        static state => state.Logger.LogDebug(
                            state.ex,
                            "Renewing the visibility of SQS message {MessageId} on {Queue} failed after its settlement had begun; the outcome of the settlement decides whether it redelivers.",
                            state.MessageId,
                            state.queue));
                    if (IsReceiptGone(ex))
                        return;

                    wait = HoldRenewalPace.RetryDelay(++failuresInARow, renewalInterval, VisibilityLeft());
                }
                catch (Exception ex) when (IsReceiptGone(ex))
                {
                    // Definitive, not transient: this receipt can never be extended again, and the message
                    // stays unsettled until its handler returns, which can take hours for a flow that waits.
                    hold.MarkLost();
                    SafeLog.Try(
                        (Logger, ex, delivery.MessageId, queue),
                        static state => state.Logger.LogWarning(
                            state.ex,
                            "SQS refuses to extend the visibility of message {MessageId} on {Queue} any further: its receipt is no longer valid, so SQS redelivers it while it is still being processed (at-least-once preserved). Renewal stops for this message.",
                            state.MessageId,
                            state.queue));
                    return;
                }
                catch (Exception ex)
                {
                    // A cancellation that is not ours is a failed renewal like any other. Not every failure is
                    // a warning: an outage repeats it per attempt, and per message that waits.
                    var warn = _renewalFailures.IsToBeWarnedAbout(Clock);
                    wait = HoldRenewalPace.RetryDelay(++failuresInARow, renewalInterval, VisibilityLeft());
                    SafeLog.Try(
                        (Logger, Level: warn ? LogLevel.Warning : LogLevel.Debug, ex, delivery.MessageId, queue, retryDelay: wait),
                        static state => state.Logger.Log(
                            state.Level,
                            state.ex,
                            "Failed to renew visibility of SQS message {MessageId} on {Queue}; trying again in {RetryDelay}. If its visibility lapses first, the message is redelivered while still being processed (at-least-once preserved).",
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
    /// One attempt to extend a message's invisibility; <c>true</c> once SQS allows no further one. The
    /// call holds the message's gate until it has really ended, also when nobody waits for it any more,
    /// so a visibility change applied after it is not overwritten by it.
    /// </summary>
    private async Task<bool> ExtendVisibilityAsync(
        SqsTransportDelivery delivery,
        VisibilityHold hold,
        TimeSpan visibilityTimeout,
        long receiveStarted,
        CancellationToken givenUp,
        CancellationToken messageEnded)
    {
        using var ended = CancellationTokenSource.CreateLinkedTokenSource(givenUp, messageEnded);
        await hold.Gate.WaitAsync(ended.Token).ConfigureAwait(false);
        try
        {
            if (hold.IsRenewalSuppressed)
                return false;

            var extension = ClampRenewalToInFlightCeiling(visibilityTimeout, Clock.GetElapsedTime(receiveStarted));
            if (extension is { } clamped)
                await delivery.ChangeVisibilityAsync(clamped, ended.Token).ConfigureAwait(false);

            return extension != visibilityTimeout;
        }
        finally
        {
            hold.Gate.Release();
        }
    }

    /// <summary>
    /// Whether SQS says this receipt cannot be extended any more: the message is not in flight (its
    /// visibility lapsed), is gone, or was received again under a newer receipt. SQS reports a
    /// message that is gone as an invalid parameter value; the one other parameter a renewal sends,
    /// the timeout, is validated at startup and clamped to the 12-hour ceiling.
    /// </summary>
    private static bool IsReceiptGone(Exception exception)
        => exception is MessageNotInflightException or ReceiptHandleIsInvalidException
            || (exception is AmazonSQSException sqsException
                && sqsException.ErrorCode?.StartsWith("InvalidParameterValue", StringComparison.Ordinal) == true);

    /// <summary>What the renewal of one message and its settlement have to know of each other.</summary>
    private sealed class VisibilityHold
    {
        private volatile bool _renewalSuppressed;
        private volatile bool _deleteSent;
        private volatile bool _lost;

        /// <summary>One visibility change of the message at a time. Never disposed: an SDK call that was given up may still release it.</summary>
        public SemaphoreSlim Gate { get; } = new(1, 1);

        /// <summary>From here on the message's visibility is its settlement's own; the renewal leaves it alone.</summary>
        public void SuppressRenewal() => _renewalSuppressed = true;

        public bool IsRenewalSuppressed => _renewalSuppressed;

        /// <summary>
        /// The delete is on its way. Read only to judge a renewal that failed; it does not stop the renewing.
        /// </summary>
        public void MarkDeleteSent() => _deleteSent = true;

        public bool IsDeleteSent => _deleteSent;

        /// <summary>SQS has said that the message is not held here any more.</summary>
        public void MarkLost() => _lost = true;

        public bool IsLost => _lost;
    }
}

internal sealed class SqsWorkerSubscriber : SqsSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Creates a worker subscriber for the configured SQS worker queue.</summary>
    public SqsWorkerSubscriber(
        IOptions<SqsAsyncResponseOptions> options,
        ISqsClient client,
        IAsyncResponseIngress ingress,
        ILogger<SqsWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, client, logger, new WorkerIntakeGate(hostLifetime, states))
    {
        _ingress = ingress;
        States = states;
    }

    /// <summary>
    /// Validates like every subscriber, then warns about queue pairs that may be one queue (once
    /// per process: the worker subscriber speaks for the transport) and about the two SQS worker
    /// configurations in which durable flows run against limits the engine cannot see (see
    /// docs/transport-semantics.md). Unconditionally: every host registers a durable-flow store
    /// (Core's startup validator requires one), so durable-flow start, resume and wake-up jobs can
    /// ride this queue in any app, and a check for registered flows would always say yes.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        var start = base.StartAsync(cancellationToken);
        // Guarded: the loop is already running, so a throwing logging provider must not fail
        // StartAsync (and the host's start) for a subscriber that is consuming.
        foreach (var collision in SqsOptionsValidator.PossibleQueueCollisions(Options))
        {
            SafeLog.Try(() => Logger.LogWarning(
                "SQS {Collision} may be one queue: a queue name resolves in the client's own account and region, so the two collide unless the URL names another account's or region's queue. Configure both as URLs to make the comparison exact.",
                collision));
        }

        WarnAboutDurableFlowLimits();
        return start;
    }

    private void WarnAboutDurableFlowLimits()
    {
        if (SqsQueueAddress.IsFifo(Options.WorkerQueue))
        {
            // Flow start, resume and wake-up jobs carry no correlation id unless the flow was
            // started inside a request scope, and FIFO keeps every flow timer in process.
            SafeLog.Try(() => Logger.LogWarning(
                "The SQS worker queue {Queue} is a FIFO queue, and durable-flow jobs ride this queue: every job without a correlation id — durable-flow start, resume and wake-up jobs among them — shares the single MessageGroupId '{FallbackGroup}' ({FallbackOption}), which SQS delivers strictly one at a time across all consumers. FIFO also keeps flow timers in process, so one flow parked on a timer or an awaited step holds that group — and with it every other flow — for as long as it waits. Prefer a standard worker queue for durable flows.",
                Options.WorkerQueue,
                Options.FifoMessageGroupIdFallback,
                $"{nameof(SqsAsyncResponseOptions)}.{nameof(SqsAsyncResponseOptions.FifoMessageGroupIdFallback)}"));
        }

        if (SubscriberOptions is { AckMode: SqsAckMode.AckAfterHandlerCompletes, VisibilityRenewalInterval: null, VisibilityTimeout: null })
        {
            // The transport cannot read the queue's own visibility timeout, so it advertises the
            // 12-hour SQS maximum as the in-flight ceiling the engine plans in-process waits
            // against — while SQS redelivers after the queue's visibility timeout (30 s unless
            // configured otherwise).
            SafeLog.Try(() => Logger.LogWarning(
                "The SQS worker subscriber for {Queue} sets neither {VisibilityTimeout} nor {RenewalInterval}, so the queue's own visibility timeout (30 seconds unless configured otherwise) decides when SQS redelivers an in-flight job — a value the transport cannot read, so it advertises the 12-hour SQS maximum to the durable-flow engine instead. A job that takes longer than the real visibility timeout then runs a second time on a peer, and the message of a flow that waits longer comes back again and again and is replaced each time. Set the visibility timeout option to the queue's value, and enable renewal.",
                Options.WorkerQueue,
                $"{nameof(SqsAsyncResponseOptions.WorkerSubscriber)}.{nameof(SqsSubscriberOptions.VisibilityTimeout)}",
                $"{nameof(SqsAsyncResponseOptions.WorkerSubscriber)}.{nameof(SqsSubscriberOptions.VisibilityRenewalInterval)}"));
        }
    }

    protected override string QueueName
        => SqsOptionsValidator.Required(Options.WorkerQueue, nameof(Options.WorkerQueue));

    protected override SqsSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override SqsSubscriberRole SubscriberRole => SqsSubscriberRole.Worker;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(SqsTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Body);
}

internal sealed class SqsResponseIngressSubscriber : SqsSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Creates a response subscriber for the configured SQS response queue.</summary>
    public SqsResponseIngressSubscriber(
        IOptions<SqsAsyncResponseOptions> options,
        ISqsClient client,
        IAsyncResponseIngress ingress,
        ILogger<SqsResponseIngressSubscriber> logger,
        SubscriberStates? states = null)
        : base(options, client, logger)
    {
        _ingress = ingress;
        States = states;
    }

    protected override string QueueName
        => SqsOptionsValidator.Required(Options.ResponseQueue, nameof(Options.ResponseQueue));

    protected override SqsSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override SqsSubscriberRole SubscriberRole => SqsSubscriberRole.ResponseIngress;

    /// <inheritdoc/>
    /// <remarks>Without a body, over the budget: an attribute may have the id all the same, and its waiter is told by it.</remarks>
    protected override string? ResponseIdOf(SqsTransportDelivery delivery)
        => SqsCorrelationIdExtractor.Extract(delivery, _ingress.IsOverInboundBudget(delivery.Body) ? string.Empty : delivery.Body, Options);

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(SqsTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Body, delivery.ResponseId ?? ResponseIdOf(delivery));
}
