using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Net;
using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;

namespace AsyncResponse.Transports.NATS;

/// <summary>
/// Base hosted service that consumes a JetStream subject through a durable consumer and routes each
/// message to the AsyncResponse ingress with the configured acknowledgement/redelivery/dead-letter
/// policy. A failed consume loop is retried with bounded backoff so a transient NATS outage does not
/// kill the subscriber.
/// </summary>
internal abstract class NatsSubscriberService : BackgroundService
{
    /// <summary>
    /// Re-arm period of the idle long-poll fetch (the NATS.Net default fetch period). Purely how
    /// often an empty wait returns to re-check cancellation — not a delivery deadline.
    /// </summary>
    private static readonly TimeSpan LongPollExpires = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Consecutive long polls that nobody has held after which the attempt is handed back to the supervisor,
    /// so the stream/consumer provisioning runs again.
    /// </summary>
    private const int MaxConsecutiveFastEmptyPolls = 5;

    private readonly INatsJetStreamTransport _jetStream;
    private readonly TimeProvider _timeProvider;

    // One line for all messages whose heartbeat fails at the moment: an outage meets every waiting flow.
    private readonly Throttle _failingHeartbeats = new(TimeSpan.FromMinutes(1));
    private bool _comparedPendingLimit;
    private bool _lookedForDeadLetterStream;

    /// <summary>Runs the NatsSubscriberService operation.</summary>
    protected NatsSubscriberService(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsConnection connection,
        ILogger logger)
        : this(options, new NatsJetStreamTransportAdapter(connection.CreateJetStreamContext(), logger, options.Value.StreamReplicas, new NatsPublishPermissions(connection)), logger)
    {
    }

    /// <summary>Runs the NatsSubscriberService operation.</summary>
    protected NatsSubscriberService(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsJetStreamTransport jetStream,
        ILogger logger,
        TimeProvider? timeProvider = null)
    {
        Options = options.Value;
        NatsTransportOptionsValidator.ValidateCommon(Options);
        _jetStream = jetStream;
        Logger = logger;
        Schema = new NatsTransportSubjectSchema(Options);

        // Times the idle long poll, paces its fast-empty backoff and the in-progress heartbeat, and
        // the dispatcher's drain. The system clock in production — what is measured is a real
        // server's answer; the seam exists for tests.
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public override void Dispose()
    {
        base.Dispose();
        (_jetStream as IDisposable)?.Dispose();
    }

    protected NatsAsyncResponseTransportOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }
    protected NatsTransportSubjectSchema Schema { get; }

    protected abstract string Subject { get; }
    protected abstract string Stream { get; }
    protected abstract string Consumer { get; }

    /// <summary>Subjects besides <see cref="Subject"/> that this role serves when they are on its stream.</summary>
    protected virtual IReadOnlyCollection<string> FurtherSubjects => [];

    protected abstract NatsSubscriberOptions SubscriberOptions { get; }
    protected abstract NatsSubscriberRole Role { get; }

    /// <summary>
    /// The host-stop signal this subscriber stops taking deliveries at — the worker role only; a
    /// response subscriber keeps serving the waiters host stop deliberately does not interrupt.
    /// </summary>
    protected virtual WorkerIntakeGate? IntakeGate => null;
    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(NatsJobDelivery delivery, CancellationToken cancellationToken);

    /// <summary>Messages with the same key are handled one after the other; <c>null</c> for no such order.</summary>
    protected virtual string? OrderKeyOf(NatsJobDelivery delivery) => null;

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>.
    /// <c>BackgroundService.StartAsync</c> does not run <c>ExecuteAsync</c> inline
    /// (Microsoft.Extensions.Hosting.Abstractions 10.0.0 and later), so a throw there would not
    /// fail host startup: it surfaces only through the host's background-exception handling — or
    /// never, when a fast stop discards the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        NatsTransportOptionsValidator.ValidateSubscriber(Options, SubscriberOptions, Role.ToString());
        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var state = States?.Add("nats", Role is NatsSubscriberRole.Worker ? "worker" : "response", Subject);
        if (IntakeGate is { } gate)
            await gate.WaitUntilOpenAsync(state, Logger, _timeProvider, stoppingToken).ConfigureAwait(false);

        // The dispatcher — and with it the ACK-after-enqueue queue and its workers — belongs to
        // the hosted service, not to one supervised attempt. Disposing it IS the stop-time drain
        // (wait BackgroundDrainTimeout, then cancel and dead-letter whatever is still queued). If
        // an attempt owned it, that drain would run on every fetch-loop failure of a host that is
        // NOT stopping: a NATS blip or a JetStream leader election would pause consumption for the
        // drain budget and then bury queued, already-ACKed work as "drain budget lapsed" — or lose
        // it outright when the dead-letter publish rides the same failing connection. Nothing in
        // it is per attempt (the JetStream adapter wraps the host's reconnecting connection, and
        // each delivery carries its own settlement handles), so every rebuilt attempt feeds this
        // one instance and only the host stop drains it.
        await using var dispatcher = new NatsMessageDispatcher(
            HandleMessageAsync,
            _jetStream,
            Options,
            SubscriberOptions,
            Schema,
            Logger,
            Role,
            Consumer,
            IntakeGate,
            _timeProvider,
            stoppingToken);

        using var news = SpeaksForTheConnection ? _jetStream.ReportConnection(_timeProvider) : null;
        using var connection = _jetStream.WatchConnection(open =>
        {
            if (!open)
                dispatcher.NoteOutage();
            if (state is not null)
                OnConnectionChanged(state, open);
        });

        // Like the dispatcher, the places outlive an attempt: flows go on waiting while the consumer is set up
        // again. In early ACK the dispatcher's own workers run the handlers.
        var places = SubscriberOptions.AckMode is NatsAckMode.AckAfterEnqueue ? null : CreatePlaces(state);
        using var intake = NewIntakeSignal(dispatcher, stoppingToken);
        try
        {
            await SubscriberSupervisor.RunAsync(
                attemptToken => RunSubscriberAsync(dispatcher, places, state, news, intake.Token, attemptToken),
                stoppingToken,
                failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                (level, ex, retryDelay) =>
                {
                    if (_jetStream.ReportGivenUpConnection())
                        state?.GaveUp();
                    Logger.Log(level, ex, "NATS subscriber failed for subject {Subject} ({Role}); retrying in {RetryDelay}.", Subject, Role, retryDelay);
                },
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                state: state).ConfigureAwait(false);
        }
        finally
        {
            state?.Paused();

            // Their messages are settled through the dispatcher.
            if (places is not null)
                await places.WhenAllEndedAsync().ConfigureAwait(false);
        }
    }

    // Whether this subscriber was receiving when the connection was lost. Only the client's events use it, one after another.
    private bool _wasReceiving;

    /// <summary>
    /// The connection is away, or back. A fetch neither fails nor returns meanwhile: the client looks for the server for
    /// as long as it takes, and repeats the request once it is back. So the client's own events have to say it.
    /// </summary>
    private void OnConnectionChanged(SubscriberState state, bool open)
    {
        if (open)
        {
            if (_wasReceiving && state.Condition is SubscriberCondition.Failing)
                state.Receiving();
            _wasReceiving = false;
        }
        else if (state.Condition is not SubscriberCondition.Paused)
        {
            _wasReceiving |= state.Condition is SubscriberCondition.Receiving;
            state.Failed();
        }
    }

    /// <summary>
    /// Trips when no message may be fetched or started any more: at this subscriber's stop, for the worker already
    /// when the host's stop begins, and when the flow engine has handed a message back.
    /// </summary>
    private CancellationTokenSource NewIntakeSignal(NatsMessageDispatcher dispatcher, CancellationToken stoppingToken, CancellationToken alsoWhen = default)
        => CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, IntakeGate?.HostStopping ?? CancellationToken.None, dispatcher.HandedBack, alsoWhen);

    private DeliverySlots CreatePlaces(SubscriberState? state)
    {
        var limit = SubscriberOptions.MaxWaitingJobs;
        var places = new DeliverySlots(SubscriberOptions.MaxConcurrency, limit, limit > 0 ? WarnThatManyWait : null);
        if (state is not null && Role is NatsSubscriberRole.Worker)
            (state.CountWaitingFlows, state.WaitingLimit) = (() => places.Waiting, limit);
        return places;
    }

    private void WarnThatManyWait(int waiting)
        => DeliverySlots.WarnThatManyWait(
            Logger,
            $"the NATS subject {Subject}",
            $"{(Role is NatsSubscriberRole.Worker ? nameof(Options.WorkerSubscriber) : nameof(Options.ResponseSubscriber))}.{nameof(NatsSubscriberOptions.MaxWaitingJobs)}",
            SubscriberOptions.MaxWaitingJobs,
            waiting);

    /// <summary>
    /// Says once when an existing consumer hands out so few unacknowledged messages that waiting flows can use
    /// them all up: each keeps its message, and no job is delivered then. The limit is for all hosts together, and
    /// how many there are is not known here, so it has to be enough for four.
    /// </summary>
    private void ComparePendingLimit()
    {
        if (_comparedPendingLimit || Role is not NatsSubscriberRole.Worker || SubscriberOptions.AckMode is NatsAckMode.AckAfterEnqueue)
            return;

        _comparedPendingLimit = true;
        var held = (long)SubscriberOptions.MaxWaitingJobs + SubscriberOptions.MaxConcurrency;
        var limit = _jetStream.MaxAckPending(Stream, Consumer);
        if (limit is null or <= 0 || limit / held >= 4)
            return;

        SafeLog.Try(() => Logger.LogWarning(
            "NATS consumer {Consumer} on stream {Stream} has max_ack_pending {MaxAckPending}, for all hosts together. A durable flow that waits keeps its message unacknowledged, up to {MaxWaitingJobs} on each host, " +
            "so this is enough for {Hosts} host(s): with more, waiting flows can keep every job from being delivered. An existing consumer is never modified by this transport. Raise the limit on it (-1 for none), or lower MaxWaitingJobs.",
            Consumer,
            Stream,
            limit,
            SubscriberOptions.MaxWaitingJobs,
            limit / held));
    }

    /// <summary>
    /// Says once, at the start, that there is no dead-letter stream where this host does not create the streams.
    /// Otherwise only the first message that is to be buried would tell. Asked once the consumer has been found, so
    /// JetStream answers.
    /// </summary>
    private async Task LookForDeadLetterStreamAsync(CancellationToken stoppingToken)
    {
        if (_lookedForDeadLetterStream || Options.CreateStreams || !Options.DeadLetterEnabled)
            return;

        _lookedForDeadLetterStream = true;
        if (!await _jetStream.IsStreamMissingAsync(Schema.DeadLetterStream, stoppingToken).ConfigureAwait(false))
            return;

        SafeLog.Try(() => Logger.LogWarning(
            "The NATS dead-letter stream {Stream} does not exist, and CreateStreams is off, so this host does not create it. Unless another stream captures {Subject}, no message can be dead-lettered: one that has used up its attempts comes back again and again, or is lost when it was acknowledged first. " +
            "Create the stream, or set DeadLetterEnabled to false.",
            Schema.DeadLetterStream,
            Schema.DeadLetterSubject));
    }

    /// <summary>Checks the streams and the consumer, or creates them, and returns the ack wait of the live consumer.</summary>
    private async Task<TimeSpan> ProvisionAsync(CancellationToken stoppingToken)
    {
        if (Options.CreateStreams)
        {
            await _jetStream.EnsureStreamAsync(Stream, Subject, Options.StreamMaxMessages, stoppingToken).ConfigureAwait(false);
            if (Options.DeadLetterEnabled)
                await _jetStream.EnsureDeadLetterStreamAsync(Schema.DeadLetterStream, Schema.DeadLetterSubject, Options.DeadLetterStreamMaxMessages, stoppingToken).ConfigureAwait(false);
        }

        var furtherSubjects = FurtherSubjects;
        return furtherSubjects.Count == 0
            ? await _jetStream.EnsureConsumerAsync(Stream, Subject, Consumer, Options.AckWait, SubscriberOptions.MaxDeliveryAttempts, stoppingToken).ConfigureAwait(false)
            : await _jetStream.EnsureConsumerAsync(Stream, Subject, furtherSubjects, Consumer, Options.AckWait, SubscriberOptions.MaxDeliveryAttempts, stoppingToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether this subscriber has it logged when the connection is away. One of the two is enough: they share it, and the
    /// response subscriber is the one that needs it from the start.
    /// </summary>
    protected virtual bool SpeaksForTheConnection => false;

    /// <summary>
    /// Waits for the first calls of an attempt, and has it said, once a minute, when they wait for a connection. The client
    /// tells nobody while it tries for its first one: it raises no event, and with <c>NatsOpts.RetryOnInitialConnect</c> it
    /// fails no call either.
    /// </summary>
    private async Task WaitForConnectionAsync(Task provisioning, NatsConnectionNews news)
    {
        // A little more than the pause between two warnings: timers can fire a moment early, and a look that comes too soon says
        // nothing.
        for (var wait = TimeSpan.FromSeconds(5); ; wait = NatsConnectionNews.Pause + TimeSpan.FromSeconds(1))
        {
            await provisioning.WaitAsync(wait, _timeProvider).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (provisioning.IsCompleted)
                return;

            news.NoteWaiting();
        }
    }

    private async Task RunSubscriberAsync(
        NatsMessageDispatcher dispatcher, DeliverySlots? places, SubscriberState? state, NatsConnectionNews? news, CancellationToken intakeStopping, CancellationToken stoppingToken)
    {
        var provisioning = ProvisionAsync(stoppingToken);
        if (news is not null)
            await WaitForConnectionAsync(provisioning, news).ConfigureAwait(false);
        var liveAckWait = await provisioning.ConfigureAwait(false);

        // The heartbeat must land inside the window the server actually enforces: the consumer is
        // never modified, so after AckWait is raised (or on an operator-provisioned durable) the
        // live consumer's ack wait can be the shorter one. Renewed by the options alone, it would
        // lapse between renewals and redeliver messages under live handlers.
        var renewalInterval = RenewalIntervalFor(liveAckWait < Options.AckWait ? liveAckWait : Options.AckWait);
        ComparePendingLimit();
        await LookForDeadLetterStreamAsync(stoppingToken).ConfigureAwait(false);
        var longPoll = _jetStream.MaxPollTime(Stream, Consumer) is { } limit && limit < LongPollExpires ? limit : LongPollExpires;

        SafeLog.Try(() => Logger.LogInformation(
            "NATS subscriber started. Subject: {Subject}. Stream: {Stream}. Consumer: {Consumer}. Role: {Role}. AckMode: {AckMode}.",
            Subject, Stream, Consumer, Role, SubscriberOptions.AckMode));

        var fastEmptyPolls = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            // The flow engine handed a delivery back, or host stop closed the worker's intake:
            // the host IS stopping — both fire on ApplicationStopping, before this subscriber's
            // token — so fetch nothing more; wait for the stop. If only the delivery ended, the
            // loop would go on fetching through the whole stop window, and every flow wake-up
            // fetched there would be handed back too: an attempt spent on a stopping host (a live
            // peer would take it at once) — or, in early ACK, a message already ACKed, which
            // becomes a dead-letter copy.
            if (dispatcher.IntakeClosed)
            {
                state?.Paused();
                await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(false);
                break;
            }

            // JetStream counts a delivery when it hands the message over, not when a handler starts, and a
            // handler that kills the process takes the count of all it was handed with it. So ACK-after-handler
            // asks for no more than can start at once and leaves the rest on the stream, where nothing is counted
            // and any host can take it. ACK-after-enqueue settles each message as it is accepted.
            var fetchSize = SubscriberOptions.BatchSize;
            if (places is not null)
            {
                await SubscriberState.WaitForRoomAsync(state, places.WaitForRoomAsync(intakeStopping)).ConfigureAwait(false);
                fetchSize = places.Room;
                if (fetchSize == 0 || intakeStopping.IsCancellationRequested)
                    continue; // a flow has come back from its wait and has taken the place, or the stop has begun
            }

            // A signal of its own for each fetch. What is registered last is told first: a fetch that began after a
            // flow had started to wait is ended before that flow hears of the host's stop, so the wake-up the flow
            // then publishes for another host is not delivered to this one.
            var unneeded = new CancellationTokenSource();
            Volatile.Write(ref _fetchUnneeded, unneeded);
            using var fetching = NewIntakeSignal(dispatcher, stoppingToken, unneeded.Token);

            // ACK-after-handler starts every message as it comes, if only to wait for its turn: its heartbeat begins
            // with it. (The client can keep a fetch open for half a minute, waiting for a full batch: after a
            // reconnect it repeats a no-wait fetch as one that waits.)
            //
            // ACK-after-enqueue works through its messages one after the other, so it takes them all out of the client's
            // buffer first, for its heartbeat to reach every one: the server starts each message's ack wait when it
            // hands it over.
            var batch = new List<NatsJobDelivery>();
            var started = new List<Task>();
            void Take(NatsJobDelivery delivery)
            {
                if (places is null)
                    batch.Add(delivery);
                else
                    started.Add(StartAsync(dispatcher, places, delivery, renewalInterval, intakeStopping, stoppingToken));
            }

            Exception? failure = null;
            try
            {
                // Whatever is there already, up to the fetch size. While nobody knows yet whether the consumer answers,
                // the client has to say so: a request that reaches nobody ends as empty as one that has found nothing.
                var unanswered = false;
                var asksForAnswer = state is { Condition: not SubscriberCondition.Receiving };
                await foreach (var delivery in (asksForAnswer
                    ? _jetStream.FetchNoWaitAsync(Stream, Consumer, fetchSize, () => unanswered = true, fetching.Token)
                    : _jetStream.FetchNoWaitAsync(Stream, Consumer, fetchSize, fetching.Token)).ConfigureAwait(false))
                {
                    Take(delivery);
                }

                if (asksForAnswer && !unanswered)
                    state?.Receiving();

                if (batch.Count + started.Count == 0)
                {
                    // Nothing waiting: long-poll for a single message so idle delivery latency
                    // stays push-like. Siblings arriving behind the long-polled message stay ON
                    // the stream — where AckWait has not started — until the next no-wait drain.
                    // Not when nobody has answered: this request would fare no better, and if it did,
                    // nobody would know for as long as it is held.
                    var pollStarted = _timeProvider.GetTimestamp();
                    if (!unanswered)
                    {
                        await foreach (var delivery in _jetStream.FetchAsync(Stream, Consumer, maxMessages: 1, longPoll, () => unanswered = true, fetching.Token).ConfigureAwait(false))
                            Take(delivery);
                    }

                    if (batch.Count + started.Count == 0)
                    {
                        fastEmptyPolls = await BackOffAfterEmptyLongPollAsync(_timeProvider.GetElapsedTime(pollStarted), longPoll, unanswered, fastEmptyPolls, fetching.Token).ConfigureAwait(false);
                        continue;
                    }

                    state?.Receiving();
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            // They have started, whatever became of the fetch. This throws what an earlier delivery ended with.
            await Task.WhenAll(started).ConfigureAwait(false);
            if (failure is not null)
            {
                // Hand back what early ACK had already been given. When the fetch was ended from here, the top of
                // the loop sees to the rest.
                await dispatcher.HandBackUnstartedAsync(batch, stoppingToken).ConfigureAwait(false);
                if (failure is OperationCanceledException && fetching.IsCancellationRequested)
                    continue;

                ExceptionDispatchInfo.Throw(failure);
            }

            fastEmptyPolls = 0;
            if (places is null)
                await DispatchBatchAsync(dispatcher, batch, renewalInterval, intakeStopping, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>A message that this process works on, in ACK-after-handler.</summary>
    private sealed class InHand
    {
        public DeliverySlot? Slot { get; set; }
    }

    // By the message's place in the stream, which is what the server knows it by.
    private readonly ConcurrentDictionary<(ulong Sequence, DateTimeOffset StoredAt), InHand> _inHand = new();

    // Ends the fetch under way because no place is left for what it would bring.
    private CancellationTokenSource? _fetchUnneeded;

    // For a start that is not to wait for the next free place.
    private static readonly CancellationToken DoNotWait = new(canceled: true);

    /// <summary>
    /// Starts one message, on the thread pool, so that a handler that works synchronously does not hold up the loop. The
    /// loop waits for room before it fetches again. One that this process has in hand already is not started a second time.
    /// </summary>
    private Task StartAsync(
        NatsMessageDispatcher dispatcher,
        DeliverySlots places,
        NatsJobDelivery delivery,
        TimeSpan renewalInterval,
        CancellationToken intakeStopping,
        CancellationToken stoppingToken)
    {
        var inHand = new InHand();
        if (delivery.StoredAs is { } message)
        {
            while (!_inHand.TryAdd(message, inHand))
            {
                if (_inHand.TryGetValue(message, out var other))
                    return LeaveToOneInHandAsync(dispatcher, delivery, other, stoppingToken);
            }

            // Once it has been given back it can come again, and sooner than the rest of this delivery is over.
            var giveBack = delivery.NakAsync;
            delivery = delivery with
            {
                NakAsync = delay =>
                {
                    LetGo();
                    return giveBack(delay);
                }
            };
        }

        return places.RunAsync(
            () => Task.Run(async () =>
            {
                try
                {
                    if (DeliverySlot.Current is { } slot)
                    {
                        inHand.Slot = slot;
                        slot.IsRedelivery = Role is NatsSubscriberRole.Worker && delivery.NumDelivered > 1;
                        slot.MessageEndsUtc = EndOf(delivery);
                        slot.BeforeGoingOn = () =>
                        {
                            _ = EndFetchWhenFullAsync(places);
                            return Task.CompletedTask;
                        };
                    }

                    await DispatchBatchAsync(dispatcher, [delivery], renewalInterval, intakeStopping, stoppingToken).ConfigureAwait(false);
                }
                finally
                {
                    LetGo();
                }
            }),
            OrderKeyOf(delivery),
            DoNotWait);

        void LetGo()
        {
            if (delivery.StoredAs is { } message)
                _inHand.TryRemove(KeyValuePair.Create(message, inHand));
        }
    }

    /// <summary>When the stream removes a worker's message, handled or not; <c>null</c> for never.</summary>
    private DateTime? EndOf(NatsJobDelivery delivery)
        => Role is NatsSubscriberRole.Worker && delivery.StoredAs is { } stored && _jetStream.MaxAge(Stream) is { } age ? stored.StoredAt.UtcDateTime + age : null;

    /// <summary>
    /// For a message that has come once more while this process still works on it: its ack wait had lapsed at the server,
    /// during an outage, say. The server knows a message by its sequence only, so the in-progress signals of the delivery
    /// in hand hold it again, and that delivery's settlement settles it. There is nothing to do, but for the count.
    /// </summary>
    private async Task LeaveToOneInHandAsync(NatsMessageDispatcher dispatcher, NatsJobDelivery again, InHand inHand, CancellationToken stoppingToken)
    {
        SafeLog.Try((Logger, Sequence: again.StoredAs?.Sequence, again.Subject, Role, again.NumDelivered), static state => state.Logger.LogDebug(
            "Message {Message} on subject {Subject} ({Role}) has come again (delivery {NumDelivered}) while this process still works on it. It is left to the delivery in hand.",
            state.Sequence,
            state.Subject,
            state.Role,
            state.NumDelivered));

        // Only a flow's wake-up. A second message for any other job would run beside the first.
        if (inHand.Slot is { ExecutesRun: true })
            await dispatcher.RenewBeforeCapAsync(again, stoppingToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A run that had only waited goes on, in a place of its own again. If that was the last one and it is still taken a
    /// second later, the fetch under way is ended: a job that it brought would be held here for as long as the run's own
    /// code takes, and another host may be idle. Not at once, because a fetch that is cut off can lose a message that is
    /// on its way, and that costs the message an ack wait and an attempt.
    /// </summary>
    private async Task EndFetchWhenFullAsync(DeliverySlots places)
    {
        if (places.Room > 0)
            return;

        await Task.Delay(TimeSpan.FromSeconds(1), _timeProvider).ConfigureAwait(false);
        if (places.Room == 0 && Volatile.Read(ref _fetchUnneeded) is { } unneeded)
            await unneeded.CancelAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Tells an expired long poll (re-arm at once) from one the server never held. A pull request
    /// that reaches no live consumer — the durable or its stream was deleted, or JetStream has no
    /// leader for it — is answered "503 no responders", which the client ends WITHOUT an
    /// exception: exactly what an expiry looks like, only in a millisecond. Re-armed on that, the
    /// loop would spin thousands of times a second against a cluster that is already in trouble.
    /// And since nothing ever throws, the supervisor would never rerun the provisioning that
    /// recreates the consumer: the subscriber would stay dead until the process restarts. (A poll
    /// in flight when the consumer is deleted does throw; the silent case is the replica that is
    /// inside a handler at that moment.) The client says so of a request that nobody answers
    /// (<paramref name="unanswered"/>). A poll that comes back empty in less than half its time was not
    /// held either: that leaves room for one cut short by a reconnect, and never takes a millisecond
    /// answer for an expiry. Returns the updated count of such polls in a row.
    /// </summary>
    private async Task<int> BackOffAfterEmptyLongPollAsync(TimeSpan pollDuration, TimeSpan longPoll, bool unanswered, int fastEmptyPolls, CancellationToken stoppingToken)
    {
        if ((!unanswered && pollDuration >= longPoll / 2) || stoppingToken.IsCancellationRequested)
            return 0; // the long poll expired empty; re-arm

        fastEmptyPolls++;
        if (fastEmptyPolls >= MaxConsecutiveFastEmptyPolls)
        {
            throw new InvalidOperationException(
                $"NATS consumer '{Consumer}' on stream '{Stream}' answered {fastEmptyPolls} consecutive long polls empty without holding them " +
                $"(the last one returned after {pollDuration.TotalMilliseconds:F0} ms of a {longPoll.TotalSeconds:F0} s wait): " +
                "the pull requests are not reaching a live consumer — it or its stream was deleted, or JetStream has no leader for it — or the connection has as many subscriptions as the server's max_subscriptions allows and cannot hear the answers. Rebuilding the subscriber.");
        }

        var delay = AsyncResponseRetry.Backoff(fastEmptyPolls, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay);
        SafeLog.Try(() => Logger.LogDebug(
            "NATS long poll for {Role} returned empty after {PollDuration} instead of being held; backing off {Delay} before polling again ({FastEmptyPolls}/{MaxFastEmptyPolls}).",
            Role,
            pollDuration,
            delay,
            fastEmptyPolls,
            MaxConsecutiveFastEmptyPolls));
        await Task.Delay(delay, _timeProvider, stoppingToken).ConfigureAwait(false);
        return fastEmptyPolls;
    }

    private async Task DispatchBatchAsync(
        NatsMessageDispatcher dispatcher,
        List<NatsJobDelivery> batch,
        TimeSpan renewalInterval,
        CancellationToken intakeStopping,
        CancellationToken stoppingToken)
    {
        // The batch is dispatched serially, so a slow handler lets the server-side AckWait of the
        // later (still unsettled) messages lapse into redelivery. While the batch is in flight, a
        // heartbeat signals in-progress for every unsettled message to reset its AckWait window.
        // The heartbeat is NOT tied to the stop token: a handler takes no token, so it outlives
        // the stop signal. With its renewal cancelled there, AckWait would lapse under the live
        // handler on every rolling deploy, and the job would be redelivered to a peer and run
        // twice. It ends only when this loop has let go of every message.
        var progress = new BatchProgress(batch.Count);
        using var renewalCancellation = new CancellationTokenSource();
        var renewalTask = RenewInProgressLoopAsync(batch, progress, renewalInterval, renewalCancellation.Token);
        var next = 0;
        try
        {
            for (; next < batch.Count; next++)
            {
                // Behind another response for the same waiter, or a flow that has come back from its wait. That
                // can take long, so a stop ends it.
                var turn = DeliverySlot.TakeTurnAsync();
                if (!turn.IsCompleted)
                    await turn.WaitAsync(intakeStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

                // Stopping: do not start what has not started. A hand-back from the flow engine (inline, or in
                // an early-ACK worker) and host stop closing the worker's intake are the same signal, arriving
                // before the token, and from them on nothing is settled first (early ACK) either.
                if (stoppingToken.IsCancellationRequested || dispatcher.IntakeClosed)
                    break;

                var settled = Task.CompletedTask;
                try
                {
                    settled = await dispatcher.TakeAsync(batch[next], stoppingToken).ConfigureAwait(false);
                }
                finally
                {
                    progress.LetGo(settled);
                }
            }
        }
        finally
        {
            // Hand back whatever never started (a stop, or a handler cancelled by it, cut the
            // batch short) while the heartbeat still covers it.
            await dispatcher.HandBackUnstartedAsync(batch.Skip(Math.Max(next, progress.Count)), stoppingToken).ConfigureAwait(false);

            // And so it does the messages that early ACK has queued, until the server has confirmed their ACKs.
            await progress.WhenSettledAsync().ConfigureAwait(false);

            renewalCancellation.Cancel();
            try
            {
                // Cancellation exits the sweep between messages and aborts the in-flight
                // heartbeat (the token reaches the SDK call), so this normally completes at once.
                // The bound is the hard backstop for a heartbeat the client cannot abort — a
                // write wedged on a dead socket: an unbounded join here would hold the loop after
                // every message in the batch has settled, so no further batch would be fetched
                // and a stop would never complete, with nothing for the supervisor to restart.
                // Past one heartbeat interval the loop is abandoned; the server's AckWait settles
                // whatever it left.
                await renewalTask.WaitAsync(renewalInterval, _timeProvider).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Logged through SafeLog: a throwing provider must not abort the batch's finally.
                SafeLog.Try(() => Logger.LogWarning(
                    "NATS in-progress heartbeat for {Role} did not stop within {RenewalInterval} after its batch settled; abandoning it — unsettled deliveries fall back to the server-side AckWait.",
                    Role,
                    renewalInterval));
                _ = renewalTask.ContinueWith(
                    static (task, state) => SafeLog.Try(() => ((ILogger)state!).LogWarning(task.Exception, "Abandoned NATS in-progress heartbeat faulted.")),
                    Logger,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
    }

    /// <summary>
    /// ~AckWait/3: two chances to land a renewal inside every AckWait window even when one sweep
    /// is delayed by a slow round trip. Also the bound on joining the renewal loop after a batch.
    /// </summary>
    private static TimeSpan RenewalIntervalFor(TimeSpan ackWait) => TimeSpan.FromMilliseconds(Math.Max(1, ackWait.TotalMilliseconds / 3));

    private async Task RenewInProgressLoopAsync(
        List<NatsJobDelivery> batch,
        BatchProgress progress,
        TimeSpan interval,
        CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                await Task.Delay(interval, _timeProvider, cancellationToken).ConfigureAwait(false);

                // Renew every message that is not settled: the one currently in the handler, those
                // whose ACK is on its way, and everything still waiting its turn. A settle
                // racing this sweep is harmless — Ack/Nak/Term has already consumed the delivery
                // server-side, and a late in-progress signal for it is ignored rather than
                // un-settling anything, so no suppression mark is needed (unlike the SQS twin,
                // whose failure path re-arms a visibility a late renewal could stretch).
                for (var i = 0; i < batch.Count; i++)
                {
                    // The batch finished or the subscriber is stopping: exit quietly between
                    // messages instead of spending a round trip on each remaining renewal.
                    if (cancellationToken.IsCancellationRequested)
                        return;

                    if (progress.IsSettled(i))
                        continue;

                    var delivery = batch[i];
                    try
                    {
                        await delivery.ProgressAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                    {
                        // Only THIS loop's token ends it. The SDK raises cancellations of its own
                        // — a publish waiting out a disconnect under PublishTimeoutOnDisconnected
                        // is cancelled by the connection's CommandTimeout. If one of them counted
                        // as the batch ending, it would stop every renewal for the rest of the
                        // batch, so AckWait would lapse under a live handler and redeliver to a
                        // peer.
                        if (!_failingHeartbeats.TryPass())
                            continue;

                        SafeLog.Try(() => Logger.LogWarning(
                            ex,
                            "Failed to signal in-progress for NATS message on subject {Subject} ({Role}); its AckWait may lapse and it may redeliver while still queued (at-least-once preserved). Reported once a minute, for all messages.",
                            delivery.Subject,
                            Role));
                    }
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The batch finished or the subscriber is stopping.
        }
    }

    /// <summary>How far a batch has come. Written by the loop only; the heartbeat reads along.</summary>
    private sealed class BatchProgress(int messages)
    {
        // What is left to be done for each message that the loop has let go: its ACK, in early ACK. A stale read only
        // renews a settled message once more, which the server ignores.
        private readonly Task?[] _settling = new Task?[messages];

        /// <summary>How many messages the loop has let go.</summary>
        public int Count { get; private set; }

        public bool IsSettled(int message) => Volatile.Read(ref _settling[message]) is { IsCompleted: true };

        public void LetGo(Task settled) => Volatile.Write(ref _settling[Count++], settled);

        public Task WhenSettledAsync() => Task.WhenAll(_settling.OfType<Task>());
    }
}

/// <summary>Consumes worker-job messages and executes them through the AsyncResponse ingress.</summary>
internal sealed class NatsWorkerSubscriber : NatsSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;
    private readonly WorkerIntakeGate _intakeGate;

    /// <summary>Runs the NatsWorkerSubscriber operation.</summary>
    public NatsWorkerSubscriber(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsConnection connection,
        IAsyncResponseIngress ingress,
        ILogger<NatsWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, connection, logger)
    {
        _ingress = ingress;
        States = states;
        _intakeGate = new WorkerIntakeGate(hostLifetime, states);
    }

    internal NatsWorkerSubscriber(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsJetStreamTransport jetStream,
        IAsyncResponseIngress ingress,
        ILogger<NatsWorkerSubscriber> logger,
        TimeProvider? timeProvider = null,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, jetStream, logger, timeProvider)
    {
        _ingress = ingress;
        States = states;
        _intakeGate = new WorkerIntakeGate(hostLifetime, states);
    }

    protected override WorkerIntakeGate? IntakeGate => _intakeGate;

    protected override string Subject => Schema.WorkerSubject;
    protected override string Stream => Schema.WorkerStream;
    protected override string Consumer => Options.WorkerConsumer;
    protected override NatsSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override NatsSubscriberRole Role => NatsSubscriberRole.Worker;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(NatsJobDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Payload);
}

/// <summary>Consumes response messages and feeds them into the AsyncResponse ingress, correlated by header or JSON body.</summary>
internal sealed class NatsResponseIngressSubscriber : NatsSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Runs the NatsResponseIngressSubscriber operation.</summary>
    public NatsResponseIngressSubscriber(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsConnection connection,
        IAsyncResponseIngress ingress,
        ILogger<NatsResponseIngressSubscriber> logger,
        SubscriberStates? states = null)
        : base(options, connection, logger)
        => (_ingress, States) = (ingress, states);

    internal NatsResponseIngressSubscriber(
        IOptions<NatsAsyncResponseTransportOptions> options,
        INatsJetStreamTransport jetStream,
        IAsyncResponseIngress ingress,
        ILogger<NatsResponseIngressSubscriber> logger,
        TimeProvider? timeProvider = null,
        SubscriberStates? states = null)
        : base(options, jetStream, logger, timeProvider)
        => (_ingress, States) = (ingress, states);

    protected override string Subject => Schema.ResponseSubject;
    protected override string Stream => Schema.ResponseStream;
    protected override string Consumer => Options.ResponseConsumer;

    protected override bool SpeaksForTheConnection => true;

    /// <summary>
    /// The named reply targets' subjects. An operator may add one to the response stream, and this
    /// subscriber then serves it. Nobody can publish to a pattern, and the server would refuse one
    /// that overlaps <see cref="Subject"/>.
    /// </summary>
    protected override IReadOnlyCollection<string> FurtherSubjects
        => Options.ReplyTargets.Values
            .Select(target => target.ResponseSubject)
            .OfType<string>()
            .Where(subject => !string.IsNullOrWhiteSpace(subject) && subject != Subject && subject.IndexOfAny(['*', '>', ' ']) < 0)
            .Distinct(StringComparer.Ordinal)
            .ToArray();

    protected override NatsSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override NatsSubscriberRole Role => NatsSubscriberRole.ResponseIngress;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(NatsJobDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Payload, CorrelationIdOf(delivery));

    /// <summary>The responses of one waiter keep their order.</summary>
    protected override string? OrderKeyOf(NatsJobDelivery delivery)
    {
        try
        {
            return delivery.DecodeError is null ? CorrelationIdOf(delivery) : null;
        }
        catch (Exception)
        {
            return null; // the handler meets the same error, and there it is this message's failure
        }
    }

    // Without a body, over the budget: the header may have the id all the same, and its waiter is told by it.
    private string? CorrelationIdOf(NatsJobDelivery delivery)
        => NatsCorrelationIdExtractor.Extract(delivery.Headers, _ingress.IsOverInboundBudget(delivery.Payload) ? string.Empty : delivery.Payload, Options);
}
