using AsyncResponse.Internal;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System.Collections.Concurrent;

namespace AsyncResponse.Transports.Redis;

internal abstract class RedisSubscriberService : BackgroundService
{
    /// <summary>
    /// Whether the payload is within the engine's inbound size budget. Overridden by the response
    /// ingress subscriber, which is the only role that parses the BODY to find a correlation id —
    /// the worker role reads a header and never touches payload size. True by default, for a role
    /// that has no budget to keep.
    /// </summary>
    protected virtual bool IsWithinInboundBudget(string payload) => true;

    private static readonly string GeneratedConsumerName = CreateGeneratedConsumerName();

    /// <summary>
    /// The most the stop-time consumer retirement may take — one script round trip, a fraction of
    /// this on a healthy server. It runs alongside the early-ACK drain, so an unreachable Redis
    /// holds a stop at most this long beyond the drain.
    /// </summary>
    private static readonly TimeSpan ConsumerRetirementBudget = TimeSpan.FromSeconds(5);

    private readonly IRedisStreamDatabase _database;

    // The entries that this process works on or that only wait here, by id. A claim must not take them: when the
    // heartbeat did not get through for a while, they look idle like any other.
    private readonly ConcurrentDictionary<string, RedisEntryInHand> _held = new(StringComparer.Ordinal);

    // Of the claim that sets the delivery count.
    private RedisRefusal? _countRefusal;

    // Whether the last heartbeat of anybody here failed, so that one outage is one warning.
    private int _heartbeatFailing;

    /// <summary>Runs the RedisSubscriberService operation.</summary>
    protected RedisSubscriberService(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IConnectionMultiplexer multiplexer,
        ILogger logger)
        : this(
            options,
            new RedisStreamDatabaseAdapter(multiplexer.GetDatabase(), options.Value.OperationTimeout),
            logger)
    {
    }

    /// <summary>Runs the RedisSubscriberService operation.</summary>
    protected RedisSubscriberService(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IRedisStreamDatabase database,
        ILogger logger)
    {
        Options = options.Value;
        RedisTransportOptionsValidator.ValidateCommon(Options);
        _database = database;
        Logger = logger;
    }

    protected RedisAsyncResponseTransportOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>
    /// Clocks the heartbeats, the settlements and the pending-claim schedule. All of them measure elapsed time
    /// on the monotonic timestamp, which a step of the wall clock (VM resume, an NTP correction) does not
    /// move. The system clock in production; the seam exists for tests (SQS parity).
    /// </summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    protected abstract RedisKey Stream { get; }
    protected abstract RedisValue ConsumerGroup { get; }
    protected abstract RedisSubscriberOptions SubscriberOptions { get; }
    protected abstract RedisSubscriberRole SubscriberRole { get; }

    /// <summary>
    /// Whether this subscriber takes no new delivery any more because host stop has begun — the
    /// worker role's <see cref="WorkerIntakeGate"/>. A response subscriber never closes: waiters
    /// keep being served through a stop.
    /// </summary>
    protected virtual bool IntakeClosed => false;

    /// <summary>Host stop, for a worker subscriber (see <see cref="WorkerIntakeGate.HostStopping"/>).</summary>
    protected virtual CancellationToken HostStopping => CancellationToken.None;

    /// <summary>
    /// The flow engine handed a delivery back (<see cref="RedisMessageDispatcher.HandBackSignalled"/>),
    /// or host stop has begun (<see cref="IntakeClosed"/>): either way the host IS stopping, so
    /// read, claim and start nothing more. The hand-back latch stays the fallback when no host
    /// lifetime is registered.
    /// </summary>
    private bool TakesNothingMore(RedisMessageDispatcher dispatcher) => dispatcher.HandBackSignalled || IntakeClosed;

    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(RedisStreamDelivery delivery, CancellationToken cancellationToken);

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>.
    /// <c>BackgroundService.StartAsync</c> does not run <c>ExecuteAsync</c> inline
    /// (Microsoft.Extensions.Hosting.Abstractions 10.0.0 and later), so a throw there would not
    /// fail host startup: it surfaces only through the host's background-exception handling — or
    /// never, when a fast stop discards the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        RedisMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        return base.StartAsync(cancellationToken);
    }

    /// <summary>Runs this background operation until cancellation is requested.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // The dispatcher — and with it the ACK-after-enqueue queue and its workers — belongs to
        // the hosted service, not to one supervised attempt. Disposing it IS the stop-time drain
        // (wait BackgroundDrainTimeout, then cancel and dead-letter whatever is still queued). If
        // an attempt owned it, that drain would run on every read-loop failure of a host that is
        // NOT stopping: an XREADGROUP that outlives OperationTimeout would pause consumption for
        // the drain budget and then bury queued, already-ACKed work as "drain budget lapsed" — or
        // lose it outright when the dead-letter XADD rides the same stalled Redis. Nothing in it
        // is per attempt (the stream adapter wraps the host's reconnecting multiplexer), so every
        // rebuilt attempt feeds this one instance and only the host stop drains it (NATS parity).
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, HostStopping);
        var dispatcher = RedisMessageDispatcher.Create(
            HandleMessageAsync,
            _database,
            Options,
            SubscriberOptions,
            Logger,
            Stream,
            ConsumerGroup,
            SubscriberRole,
            Clock,
            stopping.Token,
            stoppingToken);

        // Owned here for the same reason: a job that waits goes on while the loop is rebuilt. Early ACK has
        // workers of its own and one entry in hand at a time.
        var waitingLimit = SubscriberRole is RedisSubscriberRole.Worker ? SubscriberOptions.MaxWaitingJobs : 0;
        var slots = SettlesAfterHandler
            ? new DeliverySlots(SubscriberOptions.MaxConcurrency, waitingLimit, waitingLimit > 0 ? WarnThatWaitsHoldUpTheQueue : null)
            : null;

        try
        {
            await SubscriberSupervisor.RunAsync(
                attemptToken => RunSubscriberAsync(dispatcher, slots, attemptToken),
                stoppingToken,
                failures => AsyncResponseRetry.Backoff(
                    failures,
                    Options.SubscriberRetryBaseDelay,
                    Options.SubscriberRetryMaxDelay),
                (ex, retryDelay) => Logger.LogWarning(
                    ex,
                    "Redis subscriber failed for stream {Stream} ({Role}); retrying in {RetryDelay}.",
                    Stream.ToString(),
                    SubscriberRole,
                    retryDelay),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay)).ConfigureAwait(false);
        }
        finally
        {
            // What still runs or waits settles for itself, and refreshes its entry until then.
            if (slots is not null)
                await slots.WhenAllEndedAsync().ConfigureAwait(false);

            // The loop has stopped for good: retire this process's consumer alongside the drain
            // (early-ACK entries were ACKed at enqueue, so the drain never touches its pending list).
            var retirement = RetireGeneratedConsumerAsync();
            await dispatcher.DisposeAsync().ConfigureAwait(false);
            await retirement.ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Deletes the consumer that this process generated, once the loop has stopped for good. Every
    /// process start generates a fresh name and nothing else removes the old ones, so each group's
    /// consumer list would otherwise grow by one entry per start and deploy for as long as the stream
    /// lives. It is deleted only while it has no pending entries, checked atomically on the server,
    /// since deleting a consumer discards its pending list; after the loop only this process ever
    /// claimed into the name, so that list can only have shrunk. A configured
    /// <see cref="RedisAsyncResponseTransportOptions.ConsumerName"/> is stable across restarts and
    /// left alone. Best effort, bounded by <see cref="ConsumerRetirementBudget"/> (and the adapter's
    /// OperationTimeout) so an unreachable Redis cannot stretch the host's stop: a failure leaves the
    /// consumer behind, and so does a crash (there is no periodic idle sweep). Never throws.
    /// </summary>
    private async Task RetireGeneratedConsumerAsync()
    {
        if (!string.IsNullOrWhiteSpace(Options.ConsumerName))
            return;

        var consumerName = ResolveConsumerName(Options, SubscriberRole);
        try
        {
            using var budget = new CancellationTokenSource(ConsumerRetirementBudget);
            var deleted = await _database.TryDeleteIdleConsumerAsync(Stream, ConsumerGroup, consumerName, budget.Token).ConfigureAwait(false);
            // SafeLog: this method never throws, and a throwing logging provider would fault
            // the hosted service's ExecuteTask at stop.
            SafeLog.Try(() => Logger.LogDebug(
                deleted
                    ? "Deleted Redis consumer {ConsumerName} from group {ConsumerGroup} on {Stream} at subscriber stop."
                    : "Kept Redis consumer {ConsumerName} in group {ConsumerGroup} on {Stream} at subscriber stop: it still owns pending entries, which a peer reclaims.",
                consumerName.ToString(),
                ConsumerGroup.ToString(),
                Stream.ToString()));
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => Logger.LogDebug(
                ex,
                "Could not delete Redis consumer {ConsumerName} from group {ConsumerGroup} on {Stream} at subscriber stop; it stays in the group.",
                consumerName.ToString(),
                ConsumerGroup.ToString(),
                Stream.ToString()));
        }
    }

    private void WarnThatWaitsHoldUpTheQueue(int limit)
        => SafeLog.Try(
            (Logger, limit, Stream),
            static s => s.Logger.LogWarning(
                "{Count} jobs from {Stream} are waiting in this process without keeping the next one from running, as many as WorkerSubscriber.MaxWaitingJobs allows. From here on a waiting job holds up the queue until one of them goes on. Raise the option, or add replicas.",
                s.limit,
                s.Stream.ToString()));

    private async Task RunSubscriberAsync(RedisMessageDispatcher dispatcher, DeliverySlots? slots, CancellationToken stoppingToken)
    {
        if (Options.CreateConsumerGroups)
            await EnsureConsumerGroupAsync(stoppingToken).ConfigureAwait(false);

        var consumerName = ResolveConsumerName(Options, SubscriberRole);

        // SafeLog (NATS/SQS parity): a throwing logging provider here would fail every
        // supervised attempt before its first read, so the subscriber would retry forever and
        // consume nothing.
        SafeLog.Try(() => Logger.LogInformation(
            "Redis subscriber started. Stream: {Stream}. Group: {ConsumerGroup}. Consumer: {ConsumerName}. Role: {Role}. AckMode: {AckMode}.",
            Stream.ToString(),
            ConsumerGroup.ToString(),
            consumerName.ToString(),
            SubscriberRole,
            SubscriberOptions.AckMode));

        long? lastPendingClaim = null;
        while (!stoppingToken.IsCancellationRequested)
        {
            // An entry that is read or claimed is counted, and nobody else can take it: there has to be a place
            // for it first. Also throws what a delivery has failed with that nobody was waiting for.
            if (slots is not null)
            {
                await slots.WaitForRoomAsync(stoppingToken).ConfigureAwait(false);
                if (stoppingToken.IsCancellationRequested)
                    break;
            }

            // The flow engine handed a delivery back: the host IS stopping — the engine reacts to
            // ApplicationStopping, which fires before this subscriber's token — so read and claim
            // nothing more; wait for the stop. If only the batch ended, the loop would go on
            // through the whole stop window. Every flow wake-up read there would be handed back
            // too, pending on this stopping consumer with an attempt spent, where no live peer can
            // take it before PendingMessageMinIdleTime — and past that, this host would claim its
            // own hand-backs again every PendingClaimInterval, each claim another attempt. (Early
            // ACK: every one of them is already ACKed, so each would become a dead-letter copy.)
            // The worker's intake gate closes the same way at ApplicationStopping itself, before
            // any hand-back: the wake-ups this host's own hand-overs publish are then left to a
            // live replica instead of being taken here and handed back again.
            if (TakesNothingMore(dispatcher))
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(false);
                break;
            }

            var processed = 0;

            // When the dispatcher is saturated (ACK-after-enqueue queue full) stop pulling new entries:
            // reading them would only move the backlog into the pending-entry list and spin the loop.
            // The unread entries stay as new messages in the stream until capacity frees.
            if (dispatcher.CanAcceptMore)
            {
                if (lastPendingClaim is not { } last || Clock.GetElapsedTime(last) >= SubscriberOptions.PendingClaimInterval)
                {
                    var claimStarted = Clock.GetTimestamp();
                    processed += await ClaimPendingAsync(dispatcher, slots, consumerName, stoppingToken).ConfigureAwait(false);
                    lastPendingClaim = claimStarted;
                }

                // Clamp the read to what can be taken now (ASB/SQS parity), not merely to "is there
                // room": an entry that has to be put off stays in the PEL un-ACKed, every reclaim bumps its
                // delivery count, and the pre-execution cap buries a healthy job that never ran.
                // The claim above may have taken the last place.
                var readCount = TakesNothingMore(dispatcher) ? 0 : Math.Min(ReadBatchSize, slots?.Room ?? dispatcher.FreeCapacity);
                if (readCount > 0)
                {
                    // A stop that landed during the claim above ends the pass here. An entry read
                    // now would go into this stopping consumer's pending list and wait out
                    // PendingMessageMinIdleTime before a peer could take it — and the peer's claim
                    // would spend another attempt.
                    if (stoppingToken.IsCancellationRequested)
                        break;

                    var takenAt = Clock.GetTimestamp();
                    var entries = await _database.StreamReadGroupAsync(
                        Stream,
                        ConsumerGroup,
                        consumerName,
                        readCount,
                        stoppingToken).ConfigureAwait(false);

                    processed += await DispatchAsync(
                        dispatcher,
                        slots,
                        entries,
                        consumerName,
                        static _ => 1,
                        takenAt,
                        stoppingToken).ConfigureAwait(false);
                }
            }

            // Throttle when nothing advanced — an empty stream, or every entry deferred under backpressure.
            if (processed == 0 && !TakesNothingMore(dispatcher))
                await Task.Delay(SubscriberOptions.EmptyPollDelay, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Works on what a read or a claim has handed out, and completes when more may be taken. Returns how many
    /// entries that was progress on.
    /// </summary>
    private async Task<int> DispatchAsync(
        RedisMessageDispatcher dispatcher,
        DeliverySlots? slots,
        StreamEntry[] entries,
        RedisValue consumerName,
        Func<StreamEntry, int> attemptFor,
        long takenAt,
        CancellationToken stoppingToken)
    {
        if (slots is null)
            return await DispatchBatchAsync(dispatcher, entries, consumerName, attemptFor, takenAt, stoppingToken).ConfigureAwait(false);

        foreach (var entry in entries)
        {
            var attempt = attemptFor(entry);
            var parsed = Parse(entry, attempt);

            // Whoever had this entry before may have ended its process, and may do so again at once. Those that only wait
            // here do not pay for it: their deliveries are out of the count before it runs.
            if (attempt > 1)
                await CorrectCountsAsync().ConfigureAwait(false);

            // Known as taken before the next claim looks.
            var inHand = new RedisEntryInHand(
                attempt,
                (count, givenUp) => ClaimIdsOnlyAsync([entry.Id], consumerName, count, givenUp),
                Clock);
            _held[entry.Id.ToString()] = inHand;

            // Responses to one wait keep their order.
            var key = SubscriberRole is RedisSubscriberRole.ResponseIngress && !string.IsNullOrEmpty(parsed.Delivery?.CorrelationId)
                ? parsed.Delivery.CorrelationId
                : null;
            await slots.RunAsync(() => HoldAndHandleAsync(dispatcher, parsed, inHand, consumerName, takenAt, stoppingToken), key, stoppingToken).ConfigureAwait(false);
        }

        return entries.Length;
    }

    /// <summary>Takes the deliveries out of the count whose jobs have only just begun to wait.</summary>
    private Task CorrectCountsAsync()
        => Task.WhenAll(_held.Values.Where(static entry => entry.NeedsCorrection).Select(static entry => entry.CorrectAsync()));

    /// <summary>
    /// One delivery from the moment it was taken to its settlement: refreshes its entry throughout, waits for its
    /// turn, and runs it.
    /// </summary>
    private async Task HoldAndHandleAsync(
        RedisMessageDispatcher dispatcher,
        ParsedEntry parsed,
        RedisEntryInHand inHand,
        RedisValue consumerName,
        long takenAt,
        CancellationToken stoppingToken)
    {
        var id = parsed.Entry.Id;
        using var released = new CancellationTokenSource();
        var heartbeat = KeepFromOthersAsync(() => [id], consumerName, takenAt, released.Token, inHand);
        var outcome = default(RedisDispatchOutcome?);
        try
        {
            var turn = DeliverySlot.TakeTurnAsync();
            if (!turn.IsCompleted)
                inHand.WaitsForItsTurn();
            await turn.ConfigureAwait(false);

            // That wait can be long, and the host may have begun to stop meanwhile. What has not started stays
            // pending (Redis has no NAK), and once the heartbeat has ended it is free for a peer.
            if (!stoppingToken.IsCancellationRequested && !TakesNothingMore(dispatcher))
            {
                await inHand.StartsAsync(DeliverySlot.Current!).ConfigureAwait(false);
                outcome = await DispatchEntryAsync(dispatcher, parsed, stoppingToken).ConfigureAwait(false);
            }
        }
        finally
        {
            released.Cancel();
            await heartbeat.ConfigureAwait(false);

            // The entry stays pending. Its job may have ended in the middle of a wait, when its delivery is out of the count.
            if (outcome is RedisDispatchOutcome.Failed or RedisDispatchOutcome.NotYet)
                await inHand.EndsAsync(counts: outcome is RedisDispatchOutcome.Failed).ConfigureAwait(false);
            _held.TryRemove(id.ToString(), out _);
        }
    }

    /// <summary>
    /// Starts the idle clock of entries in hand afresh, and sets how many deliveries of them Redis counts where
    /// <paramref name="count"/> says so. A server that does not take the count still has to leave them here.
    /// </summary>
    private async Task ClaimIdsOnlyAsync(RedisValue[] ids, RedisValue consumerName, int? count, CancellationToken givenUp)
    {
        if (count is { } deliveries && _countRefusal is not { Holds: true })
        {
            try
            {
                await _database.StreamClaimIdsOnlyAsync(Stream, ConsumerGroup, consumerName, minIdleTimeInMilliseconds: 0, ids, deliveries, givenUp).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (RedisReplies.IsRefusal(ex))
            {
                if ((_countRefusal ??= new RedisRefusal(Clock)).Note())
                {
                    SafeLog.Try(
                        (Logger, ex, Stream),
                        static s => s.Logger.LogWarning(
                            s.ex,
                            "Redis refused XCLAIM with RETRYCOUNT on {Stream}. While a durable flow waits, every process that dies with it now costs it one of its MaxDeliveryAttempts. The command is tried again every {AskAgainAfter}.",
                            s.Stream.ToString(),
                            RedisRefusal.AskAgainAfter));
                }
            }
        }

        await _database.StreamClaimIdsOnlyAsync(Stream, ConsumerGroup, consumerName, minIdleTimeInMilliseconds: 0, ids, givenUp).ConfigureAwait(false);
    }

    /// <summary>An entry, and the delivery it makes or the reason why it makes none.</summary>
    private readonly record struct ParsedEntry(StreamEntry Entry, RedisStreamDelivery? Delivery, Exception? Failure);

    private ParsedEntry Parse(StreamEntry entry, int attempt)
    {
        try
        {
            return new ParsedEntry(entry, CreateDelivery(entry, attempt), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Deliberately every non-cancellation exception, not just InvalidDataException:
            // CreateDelivery also runs correlation-id extraction, and what escaped here would leave the entry
            // in the PEL to be reclaimed and re-thrown every PendingClaimInterval. MaxDeliveryAttempts cannot
            // help, because it is keyed on a delivery that was never constructed.
            return new ParsedEntry(entry, null, ex);
        }
    }

    /// <summary>
    /// Hands the delivery to the dispatcher. A foreign/malformed entry (or a trimmed tombstone) can never be
    /// handled: it is dead-lettered and ACKed, so that it drains.
    /// </summary>
    private async Task<RedisDispatchOutcome> DispatchEntryAsync(RedisMessageDispatcher dispatcher, ParsedEntry parsed, CancellationToken cancellationToken)
    {
        if (parsed.Delivery is { } delivery)
            return await dispatcher.HandleAsync(delivery, cancellationToken).ConfigureAwait(false);

        await dispatcher.DiscardUnprocessableAsync(Stream, ConsumerGroup, parsed.Entry, parsed.Failure!, cancellationToken).ConfigureAwait(false);
        return RedisDispatchOutcome.Processed;
    }

    private async Task EnsureConsumerGroupAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _database.StreamCreateConsumerGroupAsync(
                Stream,
                ConsumerGroup,
                StreamPosition.Beginning,
                createStream: true,
                cancellationToken).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (ex.Message.Contains("BUSYGROUP", StringComparison.OrdinalIgnoreCase))
        {
            // The group already exists; this is the expected path after the first app instance.
        }
    }

    /// <summary>
    /// Whether settlement waits for the handler. Redis counts a delivery when XREADGROUP or XCLAIM
    /// hands an entry over, not when a handler starts. An entry that is taken before there is a place for it
    /// would be counted without having run each time a handler kills the process, until the pre-execution cap
    /// buried it, and behind a handler that runs long no peer could take it. So this mode reads one entry at a
    /// time, once there is a place, and claims each reclaim candidate right before it runs (NATS parity).
    /// ACK-after-enqueue settles each entry as it is accepted, so it takes them in batches.
    /// </summary>
    private bool SettlesAfterHandler => SubscriberOptions.AckMode is not RedisAckMode.AckAfterEnqueue;

    private int ReadBatchSize => SettlesAfterHandler ? 1 : SubscriberOptions.BatchSize;

    private async Task<int> ClaimPendingAsync(
        RedisMessageDispatcher dispatcher,
        DeliverySlots? slots,
        RedisValue consumerName,
        CancellationToken cancellationToken)
    {
        // Same clamp as the read: reclaiming more than the dispatcher can take defers the rest
        // straight back into the PEL with a bumped delivery count.
        var claimCount = Math.Min(SubscriberOptions.PendingClaimBatchSize, dispatcher.FreeCapacity);
        if (claimCount <= 0)
            return 0;

        var minIdleMs = ToPositiveMilliseconds(SubscriberOptions.PendingMessageMinIdleTime);
        var pending = await _database.StreamPendingMessagesAsync(
            Stream,
            ConsumerGroup,
            claimCount,
            RedisValue.Null,
            minId: null,
            maxId: null,
            minIdleMs,
            cancellationToken).ConfigureAwait(false);

        if (pending.Length == 0 || cancellationToken.IsCancellationRequested || TakesNothingMore(dispatcher))
            return 0;

        if (slots is null)
            return await ClaimAndDispatchAsync(dispatcher, slots, consumerName, pending, minIdleMs, cancellationToken).ConfigureAwait(false);

        // XPENDING still lists up to PendingClaimBatchSize candidates, so reclaim throughput does
        // not collapse to one entry per PendingClaimInterval — but each is XCLAIMed only right
        // before it runs, so only the entry about to execute has its count bumped. XCLAIM's
        // min-idle re-check skips a candidate a peer took in the meantime.
        var processed = 0;
        foreach (var candidate in pending)
        {
            // Still in hand here. It is listed because its heartbeat did not get through for a while, and
            // claimed now it would run a second time beside itself.
            if (_held.ContainsKey(candidate.MessageId.ToString()))
                continue;

            // A run that has come back from a wait may have taken the place meanwhile.
            await slots.WaitForRoomAsync(cancellationToken).ConfigureAwait(false);

            // Stopping: claim nothing more — an unclaimed candidate keeps its count and stays
            // claimable by a peer.
            if (cancellationToken.IsCancellationRequested || TakesNothingMore(dispatcher))
                break;

            // The listing is as old as every earlier candidate's handler run — minutes, behind a
            // slow one — and a peer may have claimed, failed and released this entry since, so its
            // delivery count there is stale: the attempt number would come out one low per missed
            // claim, running a poison entry past MaxDeliveryAttempts and dead-lettering it with a
            // wrong attempt. Re-read just this id, which also re-checks that it is still idle
            // enough to claim; gone from the listing means a peer holds it (or it was settled).
            var current = await _database.StreamPendingMessagesAsync(
                Stream,
                ConsumerGroup,
                1,
                RedisValue.Null,
                minId: candidate.MessageId,
                maxId: candidate.MessageId,
                minIdleMs,
                cancellationToken).ConfigureAwait(false);
            if (current.Length == 0)
                continue;

            // The re-read took a round trip: a stop landing in it must not still claim. That
            // would bump the count of an entry that then sits in this stopping consumer's
            // pending list.
            if (cancellationToken.IsCancellationRequested || TakesNothingMore(dispatcher))
                break;

            processed += await ClaimAndDispatchAsync(dispatcher, slots, consumerName, current, minIdleMs, cancellationToken).ConfigureAwait(false);
        }

        return processed;
    }

    private async Task<int> ClaimAndDispatchAsync(
        RedisMessageDispatcher dispatcher,
        DeliverySlots? slots,
        RedisValue consumerName,
        StreamPendingMessageInfo[] pending,
        long minIdleMs,
        CancellationToken cancellationToken)
    {
        var pendingById = pending.ToDictionary(
            item => item.MessageId.ToString(),
            StringComparer.Ordinal);
        var takenAt = Clock.GetTimestamp();
        var claimed = await _database.StreamClaimAsync(
            Stream,
            ConsumerGroup,
            consumerName,
            minIdleMs,
            pending.Select(item => item.MessageId).ToArray(),
            cancellationToken).ConfigureAwait(false);

        // Redis 6.2 answers XCLAIM with a nil entry for an id whose message was trimmed while still
        // pending (7.x drops it from the PEL instead). A nil entry has no id, so neither the
        // dispatch path nor the JUSTID heartbeat can name it, and it would stay in the PEL and be
        // claimed again every cycle. When the reply is complete its order matches the request, so
        // the tombstones are ACKed by their pending ids here; a partial reply leaves them for the
        // next cycle. Either way only real entries are dispatched.
        if (Array.Exists(claimed, static entry => entry.Id.IsNull))
        {
            if (claimed.Length == pending.Length)
            {
                for (var index = 0; index < claimed.Length; index++)
                {
                    if (!claimed[index].Id.IsNull)
                        continue;

                    var tombstoneId = pending[index].MessageId;
                    try
                    {
                        await _database.StreamAcknowledgeAsync(Stream, ConsumerGroup, tombstoneId, CancellationToken.None).ConfigureAwait(false);
                        // SafeLog: a throwing logging provider would escape the claim (the catch
                        // below logs too), so the live entries of this claim would never be
                        // dispatched and the attempt would fail.
                        SafeLog.Try((Logger, TombstoneId: tombstoneId, Stream), static s => s.Logger.LogWarning(
                            "Redis pending entry {MessageId} on {Stream} was trimmed while still pending; ACKed the tombstone so it drains.",
                            s.TombstoneId.ToString(),
                            s.Stream.ToString()));
                    }
                    catch (Exception ex)
                    {
                        SafeLog.Try((Logger, Error: ex, TombstoneId: tombstoneId, Stream), static s => s.Logger.LogWarning(
                            s.Error,
                            "Failed to ACK trimmed pending entry {MessageId} on {Stream}; it is retried on the next pending-claim cycle.",
                            s.TombstoneId.ToString(),
                            s.Stream.ToString()));
                    }
                }
            }

            claimed = Array.FindAll(claimed, static entry => !entry.Id.IsNull);
        }

        return await DispatchAsync(
            dispatcher,
            slots,
            claimed,
            consumerName,
            entry =>
            {
                var priorDeliveries = pendingById.TryGetValue(entry.Id.ToString(), out var info)
                    ? info.DeliveryCount
                    : 1;
                return Math.Max(1, priorDeliveries + 1);
            },
            takenAt,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Puts a batch into the early-ACK queue, entry by entry, and returns how many entries counted as progress.
    /// Settling one can take a while when Redis is away, and until then the rest of the batch is refreshed too.
    /// </summary>
    private async Task<int> DispatchBatchAsync(
        RedisMessageDispatcher dispatcher,
        StreamEntry[] entries,
        RedisValue consumerName,
        Func<StreamEntry, int> attemptFor,
        long takenAt,
        CancellationToken stoppingToken)
    {
        if (entries.Length == 0)
            return 0;

        var progress = new BatchProgress();
        using var released = new CancellationTokenSource();
        var heartbeat = KeepFromOthersAsync(() => StillHeld(entries, progress, stoppingToken), consumerName, takenAt, released.Token);
        var processed = 0;
        var handedBack = false;
        try
        {
            foreach (var entry in entries)
            {
                // Stopping: do not start what has not started. Left unstarted it stays pending
                // (Redis has no NAK), its idle clock no longer reset, for a peer to reclaim. A
                // hand-back from the flow engine — here, or in an early-ACK worker — is the same
                // signal, arriving before the token, and so is the worker's intake gate closing at
                // ApplicationStopping: an early-ACK entry is never enqueued and ACKed after it.
                if (stoppingToken.IsCancellationRequested || handedBack || TakesNothingMore(dispatcher))
                    break;

                try
                {
                    switch (await DispatchEntryAsync(dispatcher, Parse(entry, attemptFor(entry)), stoppingToken).ConfigureAwait(false))
                    {
                        case RedisDispatchOutcome.Processed:
                            processed++;
                            break;
                        case RedisDispatchOutcome.HandedBack:
                            handedBack = true;
                            break;
                    }
                }
                finally
                {
                    // Also counts Deferred and handed-back entries: they were left pending ON
                    // PURPOSE, so the heartbeat must stop touching them and let their idle accrue
                    // toward reclaim.
                    progress.MarkSettled();
                }
            }
        }
        finally
        {
            released.Cancel();
            await heartbeat.ConfigureAwait(false);
        }

        return processed;
    }

    /// <summary>
    /// The entries of a batch from the first unsettled one on: the one the loop is inside plus everything still
    /// waiting its turn. Once stopping, by the token or by the worker's intake gate, only the first of them: the
    /// rest will not start here, so its idle clock is left to run for a peer's reclaim.
    /// </summary>
    private RedisValue[] StillHeld(StreamEntry[] entries, BatchProgress progress, CancellationToken stoppingToken)
    {
        var settled = progress.SettledCount;
        var end = stoppingToken.IsCancellationRequested || IntakeClosed ? Math.Min(settled + 1, entries.Length) : entries.Length;
        var held = new RedisValue[Math.Max(0, end - settled)];
        for (var i = 0; i < held.Length; i++)
            held[i] = entries[settled + i].Id;

        return held;
    }

    /// <summary>
    /// Keeps the entries that <paramref name="held"/> names from being taken by others for as long as they are in
    /// hand here: a pending entry that has been idle for PendingMessageMinIdleTime is anybody's, and would be run
    /// a second time beside itself and counted as another attempt. XCLAIM JUSTID with no minimum idle time starts
    /// the idle clock afresh and counts nothing. The races are harmless: an entry ACKed meanwhile has left the
    /// PEL, and the claim skips it.
    /// <para>
    /// A beat every third of that time leaves room for two that fail. A failed one is repeated soon, and neither
    /// an attempt nor the pause after it may use up what is left (<see cref="HoldRenewalPace"/>). The heartbeat
    /// is not tied to the stop: a handler outlives the stop signal, and so must the hold on its entry. It ends with
    /// <paramref name="released"/> or once nothing is held any more, and never throws.
    /// </para>
    /// <para>
    /// For a single entry <paramref name="inHand"/> says when a beat is due ahead of time, and what its count is.
    /// </para>
    /// </summary>
    private async Task KeepFromOthersAsync(
        Func<RedisValue[]> held,
        RedisValue consumerName,
        long takenAt,
        CancellationToken released,
        RedisEntryInHand? inHand = null)
    {
        var freeForOthersAfter = SubscriberOptions.PendingMessageMinIdleTime;
        var interval = TimeSpan.FromMilliseconds(Math.Max(1, freeForOthersAfter.TotalMilliseconds / 3));

        // Before the command that started the idle clock: its reply may have been long on its way.
        var idleSince = takenAt;
        var wait = interval - Clock.GetElapsedTime(takenAt);
        var failures = 0;
        try
        {
            while (true)
            {
                wait = wait > TimeSpan.Zero ? wait : TimeSpan.Zero;
                await (inHand is null ? Task.Delay(wait, Clock, released) : inHand.UntilDueAsync(wait, released)).ConfigureAwait(false);
                var ids = held();
                if (ids.Length == 0)
                    return;

                var beatAt = Clock.GetTimestamp();
                try
                {
                    await BoundedCall.RunAsync(
                        givenUp => inHand is null ? ClaimIdsOnlyAsync(ids, consumerName, count: null, givenUp) : inHand.RefreshAsync(givenUp),
                        HoldRenewalPace.AttemptLimit(interval, Left()),
                        "Refreshing the idle time of a Redis entry",
                        released,
                        Clock).ConfigureAwait(false);
                    idleSince = beatAt;
                    failures = 0;
                    wait = interval;
                    Volatile.Write(ref _heartbeatFailing, 0);
                }
                catch (Exception ex) when (!released.IsCancellationRequested)
                {
                    failures++;

                    // Once the hold is over by this clock, the entry belongs to whoever is first after the outage.
                    var left = Left();
                    wait = left > TimeSpan.Zero
                        ? HoldRenewalPace.RetryDelay(failures, interval, left)
                        : HoldRenewalPace.RetryDelay(1, interval, left: null);
                    var level = failures == 1 && Interlocked.Exchange(ref _heartbeatFailing, 1) == 0 ? LogLevel.Warning : LogLevel.Debug;
                    SafeLog.Try((Logger, Level: level, Error: ex, Count: ids.Length, Stream, Wait: wait), static s => s.Logger.Log(
                        s.Level,
                        s.Error,
                        "Failed to refresh the pending idle time of {EntryCount} Redis entries on {Stream}; trying again in {RetryDelay}. If it does not get through in time, a sibling may reclaim them while they are still in hand here (at-least-once preserved).",
                        s.Count,
                        s.Stream.ToString(),
                        s.Wait));
                }
            }
        }
        catch (Exception) when (released.IsCancellationRequested)
        {
            // Settled, or left for others.
        }

        TimeSpan Left() => freeForOthersAfter - Clock.GetElapsedTime(idleSince);
    }

    private sealed class BatchProgress
    {
        // Settled only ever increments, so a monotonic volatile read is enough — no lock, and a
        // stale read only claims an already-settled entry once more (an ACKed id is simply
        // absent from the PEL, and a failed one gets its reclaim delayed by one sweep).
        private int _settledCount;

        public int SettledCount => Volatile.Read(ref _settledCount);

        public void MarkSettled() => Interlocked.Increment(ref _settledCount);
    }

    private RedisStreamDelivery CreateDelivery(StreamEntry entry, int attempt)
    {
        var payload = RedisCorrelationIdExtractor.TryReadField(entry, Options.PayloadField);
        if (string.IsNullOrWhiteSpace(payload))
        {
            throw new InvalidDataException(
                $"Redis stream entry {entry.Id} on {Stream.ToString()} does not contain payload field '{Options.PayloadField}'.");
        }

        // Body-path extraction parses the whole payload, so it is gated on the inbound budget;
        // the field/header path reads metadata only and is unaffected by payload size.
        var correlationId = SubscriberRole is RedisSubscriberRole.ResponseIngress
            ? IsWithinInboundBudget(payload)
                ? RedisCorrelationIdExtractor.Extract(entry, payload, Options)
                : null
            : RedisCorrelationIdExtractor.TryReadField(entry, Options.CorrelationIdField);

        return new RedisStreamDelivery(
            Stream,
            ConsumerGroup,
            entry.Id,
            payload,
            correlationId,
            attempt,
            entry);
    }

    private static long ToPositiveMilliseconds(TimeSpan value)
        => Math.Max(1, (long)Math.Ceiling(value.TotalMilliseconds));

    private static RedisValue ResolveConsumerName(
        RedisAsyncResponseTransportOptions options,
        RedisSubscriberRole role)
    {
        // Append the role even to an explicitly configured name so the worker and response subscribers
        // never share a consumer identity (and therefore a pending-entry list) within their groups.
        var baseName = !string.IsNullOrWhiteSpace(options.ConsumerName)
            ? options.ConsumerName
            : GeneratedConsumerName;

        return $"{baseName}-{role.ToString().ToLowerInvariant()}";
    }

    private static string CreateGeneratedConsumerName()
        => ComposeGeneratedConsumerName(Environment.MachineName, Environment.ProcessId, Guid.NewGuid());

    /// <summary>Length budget of the generated consumer name, before the role suffix.</summary>
    internal const int MaxGeneratedConsumerNameLength = 64;

    /// <summary>
    /// <c>{machine}-{pid}-{guid}</c> within <see cref="MaxGeneratedConsumerNameLength"/>, with the
    /// MACHINE NAME giving up the characters. The process id and the GUID are the only parts that
    /// make the name unique, and they sit at the end. A cut that keeps the head
    /// (<c>name[..64]</c>) would remove them first: with a 63-character host name — a Kubernetes
    /// pod name, or any host at Linux's HOST_NAME_MAX — every process on that host would have the
    /// SAME consumer identity. Consumers that share a name share one pending-entry list inside the
    /// group: each could claim and acknowledge entries the other is still handling. The suffix is
    /// at most 44 characters, so the machine name always keeps at least 20.
    /// </summary>
    internal static string ComposeGeneratedConsumerName(string machineName, int processId, Guid instance)
    {
        var suffix = $"-{processId.ToString(System.Globalization.CultureInfo.InvariantCulture)}-{instance:N}";
        return PortableText.TruncateWellFormed(machineName, MaxGeneratedConsumerNameLength - suffix.Length) + suffix;
    }
}

internal sealed class RedisWorkerSubscriber : RedisSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;
    private readonly RedisTransportKeySchema _keys;
    private readonly WorkerIntakeGate _intake;

    /// <summary>Runs the RedisWorkerSubscriber operation.</summary>
    public RedisWorkerSubscriber(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IConnectionMultiplexer multiplexer,
        IAsyncResponseIngress ingress,
        ILogger<RedisWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, multiplexer, logger)
    {
        _ingress = ingress;
        _keys = new RedisTransportKeySchema(options.Value);
        _intake = new WorkerIntakeGate(hostLifetime);
    }

    internal RedisWorkerSubscriber(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IRedisStreamDatabase database,
        IAsyncResponseIngress ingress,
        ILogger<RedisWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, database, logger)
    {
        _ingress = ingress;
        _keys = new RedisTransportKeySchema(options.Value);
        _intake = new WorkerIntakeGate(hostLifetime);
    }

    protected override RedisKey Stream => _keys.WorkerStream;
    protected override RedisValue ConsumerGroup => Options.WorkerConsumerGroup;
    protected override RedisSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override RedisSubscriberRole SubscriberRole => RedisSubscriberRole.Worker;

    /// <inheritdoc />
    protected override bool IntakeClosed => _intake.IsClosed;

    /// <inheritdoc />
    protected override CancellationToken HostStopping => _intake.HostStopping;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(RedisStreamDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Payload);
}

internal sealed class RedisResponseIngressSubscriber : RedisSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;
    private readonly RedisTransportKeySchema _keys;

    /// <summary>Runs the RedisResponseIngressSubscriber operation.</summary>
    public RedisResponseIngressSubscriber(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IConnectionMultiplexer multiplexer,
        IAsyncResponseIngress ingress,
        ILogger<RedisResponseIngressSubscriber> logger)
        : base(options, multiplexer, logger)
    {
        _ingress = ingress;
        _keys = new RedisTransportKeySchema(options.Value);
    }

    internal RedisResponseIngressSubscriber(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IRedisStreamDatabase database,
        IAsyncResponseIngress ingress,
        ILogger<RedisResponseIngressSubscriber> logger)
        : base(options, database, logger)
    {
        _ingress = ingress;
        _keys = new RedisTransportKeySchema(options.Value);
    }

    protected override RedisKey Stream => _keys.ResponseStream;
    protected override RedisValue ConsumerGroup => Options.ResponseConsumerGroup;
    protected override RedisSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override RedisSubscriberRole SubscriberRole => RedisSubscriberRole.ResponseIngress;

    /// <inheritdoc />
    protected override bool IsWithinInboundBudget(string payload) => !_ingress.IsOverInboundBudget(payload);

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(RedisStreamDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Payload, delivery.CorrelationId);
}
