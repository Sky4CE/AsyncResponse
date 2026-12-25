using AsyncResponse.Internal;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.Redis;

internal enum RedisSubscriberRole
{
    Worker,
    ResponseIngress
}

internal enum RedisDispatchOutcome
{
    /// <summary>The entry was handled, ACKed, or dead-lettered. Counts as progress for the poll loop.</summary>
    Processed,

    /// <summary>The entry could not be accepted right now (background queue full) and was left pending for retry.</summary>
    Deferred,

    /// <summary>
    /// The flow engine handed the delivery back because the host is stopping
    /// (<see cref="DurableFlowInterruptedException"/>): it is unsettled, and the subscriber gives it back for
    /// redelivery — not progress, and nothing further in the batch should start.
    /// </summary>
    HandedBack,

    /// <summary>The handler failed, and the entry was left pending for its next attempt.</summary>
    Failed,

    /// <summary>
    /// The entry is a second delivery of a job whose run is alive in another process
    /// (<see cref="DurableFlowLeaseContendedException.IsHeldByOwnJob"/>). It was left pending, to be looked at again
    /// later: it is all that wakes the run up if that process dies. Not a failed attempt.
    /// </summary>
    NotYet
}

internal sealed record RedisStreamDelivery(
    RedisKey Stream,
    RedisValue ConsumerGroup,
    RedisValue MessageId,
    string Payload,
    string? CorrelationId,
    int Attempt,
    StreamEntry Entry);

internal abstract class RedisMessageDispatcher : IAsyncDisposable
{
    private readonly Func<RedisStreamDelivery, CancellationToken, Task> _handler;
    private readonly RedisSubscriberOptions _subscriberOptions;
    private readonly IRedisStreamDatabase _database;
    private readonly RedisTransportKeySchema _keys;
    private readonly string _stream;
    private readonly string _consumerGroup;
    private readonly RedisSubscriberRole _role;

    // Of the script that settles a worker entry, and of the XDEL that a refused script leaves to do.
    private readonly RedisRefusal _scriptRefusal;
    private readonly RedisRefusal _deleteRefusal;

    /// <summary>Runs the RedisMessageDispatcher operation.</summary>
    protected RedisMessageDispatcher(
        Func<RedisStreamDelivery, CancellationToken, Task> handler,
        IRedisStreamDatabase database,
        RedisAsyncResponseTransportOptions transportOptions,
        RedisSubscriberOptions subscriberOptions,
        ILogger logger,
        RedisKey stream,
        RedisValue consumerGroup,
        RedisSubscriberRole role,
        TimeProvider clock,
        CancellationToken stopping)
    {
        Clock = clock;
        Stopping = stopping;
        _scriptRefusal = new RedisRefusal(clock);
        _deleteRefusal = new RedisRefusal(clock);
        _handler = handler;
        _database = database;
        TransportOptions = transportOptions;
        _subscriberOptions = subscriberOptions;
        _keys = new RedisTransportKeySchema(transportOptions);
        Logger = logger;
        _stream = stream.ToString();
        _consumerGroup = consumerGroup.ToString();
        _role = role;
    }

    protected RedisAsyncResponseTransportOptions TransportOptions { get; }
    protected ILogger Logger { get; }
    protected TimeProvider Clock { get; }

    /// <summary>The stop of the host or of the subscriber, whichever comes first.</summary>
    protected CancellationToken Stopping { get; }

    protected int MaxDeliveryAttempts => _subscriberOptions.MaxDeliveryAttempts;

    /// <summary>For the counter of dead-lettered messages.</summary>
    private void CountDeadLetter()
        => AsyncResponseDiagnostics.RecordDeadLettered("redis", _role is RedisSubscriberRole.Worker ? "worker" : "response");

    /// <summary>Creates the configured dispatcher.</summary>
    /// <param name="handler">Handles a delivery.</param>
    /// <param name="database">The stream commands.</param>
    /// <param name="transportOptions">The transport's options.</param>
    /// <param name="subscriberOptions">The options of this subscriber.</param>
    /// <param name="logger">The subscriber's logger.</param>
    /// <param name="stream">The stream that is consumed.</param>
    /// <param name="consumerGroup">Its consumer group.</param>
    /// <param name="role">The subscriber's role.</param>
    /// <param name="clock">The clock of the retries and of the stop; the system's by default.</param>
    /// <param name="stopping">The stop of the host or of the subscriber, whichever comes first.</param>
    /// <param name="subscriberStopping">The stop of the subscriber, which is where its drain budget begins.</param>
    public static RedisMessageDispatcher Create(
        Func<RedisStreamDelivery, CancellationToken, Task> handler,
        IRedisStreamDatabase database,
        RedisAsyncResponseTransportOptions transportOptions,
        RedisSubscriberOptions subscriberOptions,
        ILogger logger,
        RedisKey stream,
        RedisValue consumerGroup,
        RedisSubscriberRole role,
        TimeProvider? clock = null,
        CancellationToken stopping = default,
        CancellationToken subscriberStopping = default)
    {
        ValidateOptions(transportOptions, subscriberOptions, role);

        if (subscriberOptions.AckMode is RedisAckMode.AckAfterEnqueue)
        {
            return new QueuedRedisMessageDispatcher(
                handler,
                database,
                transportOptions,
                subscriberOptions,
                logger,
                stream,
                consumerGroup,
                role,
                clock ?? TimeProvider.System,
                stopping,
                subscriberStopping);
        }

        return new AwaitingRedisMessageDispatcher(
            handler,
            database,
            transportOptions,
            subscriberOptions,
            logger,
            stream,
            consumerGroup,
            role,
            clock ?? TimeProvider.System,
            stopping);
    }

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateOptions(
        RedisAsyncResponseTransportOptions transportOptions,
        RedisSubscriberOptions subscriberOptions,
        RedisSubscriberRole role)
    {
        RedisTransportOptionsValidator.ValidateCommon(transportOptions);

        var optionPath = OptionPath(role);

        if (subscriberOptions.BatchSize <= 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RedisSubscriberOptions.BatchSize)} must be positive.");
        // EmptyPollDelay arms the idle Task.Delay (timer ceiling). PendingMessageMinIdleTime is
        // the server-side minimum idle time of XPENDING and XCLAIM in milliseconds, but it ALSO
        // arms the in-process idle-reset heartbeat's Task.Delay at one third of its value, so its
        // real sink is the timer ceiling too. Under the persistence bound a legal 200-day value
        // would pass validation and then kill every batch with ArgumentOutOfRangeException from
        // the heartbeat's delay.
        // PendingClaimInterval is only compared with elapsed monotonic time and keeps the
        // persistence bound.
        AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.EmptyPollDelay, optionPath, nameof(RedisSubscriberOptions.EmptyPollDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.PendingMessageMinIdleTime, optionPath, nameof(RedisSubscriberOptions.PendingMessageMinIdleTime));
        AsyncResponseChannelOptions.EnsurePersistedTtl(subscriberOptions.PendingClaimInterval, optionPath, nameof(RedisSubscriberOptions.PendingClaimInterval));
        if (subscriberOptions.PendingClaimBatchSize <= 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RedisSubscriberOptions.PendingClaimBatchSize)} must be positive.");
        if (subscriberOptions.MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RedisSubscriberOptions.MaxDeliveryAttempts)} cannot be negative.");
        if (subscriberOptions.MaxConcurrency < 1)
            throw new InvalidOperationException($"{optionPath}.{nameof(RedisSubscriberOptions.MaxConcurrency)} must be at least 1.");
        if (subscriberOptions.MaxWaitingJobs < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RedisSubscriberOptions.MaxWaitingJobs)} cannot be negative.");

        switch (subscriberOptions.AckMode)
        {
            case RedisAckMode.AckAfterHandlerCompletes:
                return;

            case RedisAckMode.AckAfterEnqueue:
                if (subscriberOptions.BackgroundWorkerCount <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(RedisSubscriberOptions.BackgroundWorkerCount)} must be explicitly configured " +
                        $"when {nameof(RedisSubscriberOptions.AckMode)} is {nameof(RedisAckMode.AckAfterEnqueue)}.");
                }

                if (subscriberOptions.BackgroundQueueCapacity <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(RedisSubscriberOptions.BackgroundQueueCapacity)} must be explicitly configured " +
                        $"when {nameof(RedisSubscriberOptions.AckMode)} is {nameof(RedisAckMode.AckAfterEnqueue)}.");
                }

                AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.BackgroundDrainTimeout, optionPath, nameof(RedisSubscriberOptions.BackgroundDrainTimeout));

                // Redis subscribers spend only the background drain at shutdown; the read loop
                // stops with the host token and the multiplexer teardown is not separately bounded.
                // The worker and response subscribers are two hosted services, and the host stops
                // them ONE AFTER THE OTHER (HostOptions.ServicesStopConcurrently defaults to false)
                // inside one shutdown budget, so with both roles in early ACK their drains are
                // summed (NATS/PostgreSQL/SQL Server/MongoDB parity). Validated alone, two 20 s
                // drains would pass against 30 s, and the second would be cut off with its
                // already-ACKed entries still queued: no dead-letter copy, no OnBackgroundFailure,
                // no log.
                var drain = ($"{optionPath}.{nameof(RedisSubscriberOptions.BackgroundDrainTimeout)}", subscriberOptions.BackgroundDrainTimeout);
                var (other, otherRole) = role is RedisSubscriberRole.Worker
                    ? (transportOptions.ResponseSubscriber, RedisSubscriberRole.ResponseIngress)
                    : (transportOptions.WorkerSubscriber, RedisSubscriberRole.Worker);
                (string, TimeSpan)[] components;
                if (other is { AckMode: RedisAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriberOptions))
                {
                    // Checked first, so the sum below only ever adds timer-backed values.
                    AsyncResponseChannelOptions.EnsureTimerBacked(other.BackgroundDrainTimeout, OptionPath(otherRole), nameof(RedisSubscriberOptions.BackgroundDrainTimeout));
                    components = [drain, ($"{OptionPath(otherRole)}.{nameof(RedisSubscriberOptions.BackgroundDrainTimeout)}", other.BackgroundDrainTimeout)];
                }
                else
                {
                    components = [drain];
                }

                ShutdownBudgetValidator.Validate(
                    "Redis",
                    $"{nameof(RedisAsyncResponseTransportOptions)}.{nameof(RedisAsyncResponseTransportOptions.HostShutdownTimeout)}",
                    transportOptions.HostShutdownTimeout,
                    components);

                return;

            default:
                throw new InvalidOperationException(
                    $"{optionPath}.{nameof(RedisSubscriberOptions.AckMode)} has unsupported value '{subscriberOptions.AckMode}'.");
        }
    }

    private static string OptionPath(RedisSubscriberRole role)
        => role is RedisSubscriberRole.Worker
            ? $"{nameof(RedisAsyncResponseTransportOptions)}.{nameof(RedisAsyncResponseTransportOptions.WorkerSubscriber)}"
            : $"{nameof(RedisAsyncResponseTransportOptions)}.{nameof(RedisAsyncResponseTransportOptions.ResponseSubscriber)}";

    /// <summary>Handles the delivered message.</summary>
    public abstract Task<RedisDispatchOutcome> HandleAsync(
        RedisStreamDelivery delivery,
        CancellationToken subscriberCancellationToken);

    /// <summary>
    /// Whether the dispatcher can accept more deliveries right now. Awaiting dispatchers always can
    /// (handlers run inline); the queued dispatcher returns <c>false</c> while its bounded queue is
    /// saturated so the subscriber stops pulling new entries into the pending-entry list instead of
    /// busy-reading and rejecting them.
    /// </summary>
    public virtual bool CanAcceptMore => true;

    /// <summary>
    /// How many entries the dispatcher can take right now without deferring any (ASB/SQS parity);
    /// unbounded for the awaiting dispatcher. The subscriber clamps every read and claim to it.
    /// </summary>
    public virtual int FreeCapacity => int.MaxValue;

    /// <summary>Releases resources held by this instance.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private int _handBackSignalled;

    /// <summary>
    /// Whether the flow engine has handed a delivery back (<see cref="DurableFlowInterruptedException"/>)
    /// — inline, or in an early-ACK worker. That only happens because the host is stopping, and
    /// it arrives before this subscriber's token (the engine reacts to ApplicationStopping, which
    /// fires first), so the subscriber stops reading and claiming from here on. Latched: the host
    /// does not come back from a stop.
    /// </summary>
    public bool HandBackSignalled => Volatile.Read(ref _handBackSignalled) != 0;

    /// <summary>Latches <see cref="HandBackSignalled"/>.</summary>
    protected void SignalHandBack() => Volatile.Write(ref _handBackSignalled, 1);

    /// <summary>Runs the ExecuteHandlerAsync operation.</summary>
    protected async Task ExecuteHandlerAsync(
        RedisStreamDelivery delivery,
        CancellationToken cancellationToken,
        bool logFailures = true)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.redis.receive",
            ActivityKind.Consumer,
            delivery.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "redis");
        activity?.SetTag("asyncresponse.redis.role", _role.ToString());
        activity?.SetTag("asyncresponse.redis.ack_mode", _subscriberOptions.AckMode.ToString());
        activity?.SetTag("asyncresponse.redis.delivery_attempt", delivery.Attempt);
        activity?.SetTag("messaging.system", "redis");
        activity?.SetTag("messaging.destination.name", _stream);
        activity?.SetTag("messaging.message.id", delivery.MessageId.ToString());

        try
        {
            await _handler(delivery, cancellationToken).ConfigureAwait(false);
        }
        catch (DurableFlowInterruptedException)
        {
            // Not a failure: the flow engine hands the delivery back because the host is stopping.
            // The caller settles it as a hand-back, with no failure log and no error span.
            throw;
        }
        catch (DurableFlowLeaseContendedException ex) when (logFailures && ex.IsHeldByOwnJob)
        {
            // Nor is this one, which the caller keeps for later. (An entry that was ACKed at enqueue cannot be kept, so
            // there it is a failure.)
            throw;
        }
        catch (Exception ex)
        {
            if (logFailures)
                LogFailedAttempt(delivery, ex);

            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// One line for each failed attempt, at the level that alerts go by: a Warning when the job is tried again and its last
    /// attempt will be an Error, and else an Error. So each one is an Error without a limit. Guarded: a provider that throws
    /// here would replace the handler's failure with its own.
    /// </summary>
    private void LogFailedAttempt(RedisStreamDelivery delivery, Exception failure)
    {
        var wasLast = ReachedDeliveryAttempts(delivery);

        // With dead-lettering disabled the burial itself logs the drop, with this failure attached.
        if (wasLast && !TransportOptions.DeadLetterEnabled)
            return;

        SafeLog.Try(
            (Logger, failure, Id: delivery.MessageId.ToString(), _stream, delivery.Attempt, wasLast, HasLimit: MaxDeliveryAttempts > 0),
            static s =>
            {
                if (s.wasLast)
                {
                    s.Logger.LogError(
                        s.failure,
                        "Redis message {MessageId} on {Stream} failed on attempt {Attempt}, the last one that MaxDeliveryAttempts allows. It goes to the dead-letter stream.",
                        s.Id,
                        s._stream,
                        s.Attempt);
                }
                else
                {
                    s.Logger.Log(
                        s.HasLimit ? LogLevel.Warning : LogLevel.Error,
                        s.failure,
                        "Redis message {MessageId} on {Stream} failed on attempt {Attempt}. It stays pending and is tried again.",
                        s.Id,
                        s._stream,
                        s.Attempt);
                }
            });
    }

    /// <summary>
    /// What a settlement gets in all, counted from its first try, once the host or the subscriber is stopping:
    /// what the stop still has to do needs the rest of the time.
    /// </summary>
    protected virtual TimeSpan SettlementStopBudget
    {
        get
        {
            var third = _subscriberOptions.PendingMessageMinIdleTime / 3;
            return third < LongestSettlementAtStop ? third : LongestSettlementAtStop;
        }
    }

    private static readonly TimeSpan LongestSettlementAtStop = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Settles a delivery whose outcome is decided (<see cref="AckAsync"/>), and repeats that while Redis does
    /// not take it. Given up at once, the entry is claimed again when it has been idle for long enough, and a
    /// finished job runs a second time or is buried as poison. It goes on for as long as an entry is safe from
    /// others after its last refresh, and the caller's heartbeat goes on refreshing it meanwhile. An ACK may be
    /// repeated after one whose reply was lost. The caller's cancellation is ignored on purpose, as on every
    /// other transport: the work is done, and an entry left pending would only have it done again.
    /// </summary>
    protected Task SettleAsync(RedisStreamDelivery delivery)
        => SettlementRetry.RunAsync(
            () => AckAsync(delivery, CancellationToken.None),
            RedisTransportRetry.IsTransient,
            _subscriberOptions.PendingMessageMinIdleTime,
            SettlementStopBudget,
            "The acknowledgement of a Redis message",
            Stopping,
            Clock,
            (failure, failing) => SafeLog.Try(
                (Logger, failure, Id: delivery.MessageId.ToString(), _stream, failing, Budget: _subscriberOptions.PendingMessageMinIdleTime),
                static s => s.Logger.LogWarning(
                    s.failure,
                    "Acknowledging Redis message {MessageId} on {Stream} has been failing for {Elapsed}. It is repeated for up to {Budget} in all.",
                    s.Id,
                    s._stream,
                    s.failing,
                    s.Budget)));

    /// <summary>
    /// One try to acknowledge the delivered message. With a capacity (StreamMaxLength) a worker entry is ACKed
    /// and deleted in one step: the capacity counts entries, so a settled job must not keep
    /// holding room — the publisher refuses a full stream rather than evict unprocessed work.
    /// Without one nothing needs the room, and another consumer group on the worker stream (an
    /// audit or fan-out reader) must keep the entries it has not read yet, so it is only ACKed.
    /// The response stream is written by remote producers and may be read by groups of theirs, so
    /// its entries are only ACKed.
    /// <para>
    /// The one step is a script. Where Redis runs none for this connection, two commands do the same, the ACK
    /// first: an entry that is deleted while it is pending comes back as an empty one. If the delete is refused
    /// as well, the job is settled all the same, but its entry holds its room until a publish trims it, and that
    /// goes no further than the oldest pending entry. So a consumer of a stream with a capacity needs one of the two.
    /// </para>
    /// </summary>
    protected async Task AckAsync(RedisStreamDelivery delivery, CancellationToken cancellationToken)
    {
        var deletes = _role is RedisSubscriberRole.Worker && TransportOptions.StreamMaxLength is not null;
        if (deletes && !_scriptRefusal.Holds)
        {
            try
            {
                await _database.StreamAcknowledgeAndDeleteAsync(
                    delivery.Stream,
                    delivery.ConsumerGroup,
                    delivery.MessageId,
                    cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (RedisReplies.IsRefusal(ex))
            {
                if (_scriptRefusal.Note())
                {
                    SafeLog.Try(
                        (Logger, ex, _stream),
                        static s => s.Logger.LogInformation(
                            s.ex,
                            "Redis refused the script that settles a job on {Stream}. Jobs are settled with XACK and XDEL instead, and the script is tried again every {AskAgainAfter}. If this process also publishes jobs, allow EVALSHA and SCRIPT LOAD for its connection: a publish does not work without them.",
                            s._stream,
                            RedisRefusal.AskAgainAfter));
                }
            }
        }

        await _database.StreamAcknowledgeAsync(
            delivery.Stream,
            delivery.ConsumerGroup,
            delivery.MessageId,
            cancellationToken).ConfigureAwait(false);
        if (!deletes || _deleteRefusal.Holds)
            return;

        try
        {
            await _database.StreamDeleteAsync(delivery.Stream, delivery.MessageId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisReplies.IsRefusal(ex))
        {
            // Settled by the ACK.
            if (_deleteRefusal.Note())
            {
                SafeLog.Try(
                    (Logger, ex, _stream),
                    static s => s.Logger.LogWarning(
                        s.ex,
                        "Redis refused to delete a settled job from {Stream}. Settled jobs now keep their room there until a publish trims the stream, which goes no further than the oldest job that is still open: one long wait is enough to fill the stream up to StreamMaxLength, and then every publish is refused. Allow XDEL for this connection.",
                        s._stream));
            }
        }
    }

    /// <summary>Runs the AlreadyExceededDeliveryAttempts operation.</summary>
    protected bool AlreadyExceededDeliveryAttempts(RedisStreamDelivery delivery)
        => MaxDeliveryAttempts > 0 && delivery.Attempt > MaxDeliveryAttempts;

    /// <summary>Runs the ReachedDeliveryAttempts operation.</summary>
    protected bool ReachedDeliveryAttempts(RedisStreamDelivery delivery)
        => MaxDeliveryAttempts > 0 && delivery.Attempt >= MaxDeliveryAttempts;

    /// <summary>
    /// Writes the dead-letter copy of <paramref name="delivery"/>. Returns <c>false</c> without
    /// writing anything when dead-lettering is disabled; a failed write throws.
    /// </summary>
    private async Task<bool> WriteDeadLetterAsync(
        RedisStreamDelivery delivery,
        Exception exception,
        string reason,
        CancellationToken cancellationToken)
    {
        if (!TransportOptions.DeadLetterEnabled)
            return false;

        await _database.StreamAddAsync(
            _keys.DeadLetterStream,
            DeadLetterFields(delivery, exception, reason),
            TransportOptions.DeadLetterStreamMaxLength,
            TransportOptions.UseApproximateStreamTrimming,
            cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// <see cref="WriteDeadLetterAsync"/> for a job that Redis will not deliver again. The copy is all that
    /// is left of it, and the outage that failed the job often refuses the copy as well. So it is repeated for as
    /// long as the acknowledgement of a finished job is, or until <paramref name="limit"/> trips, and always under one
    /// identity: an attempt that timed out may have been applied all the same. Whoever waits for it starts no other
    /// job meanwhile, which would most likely fail like this one.
    /// </summary>
    private async Task<bool> WriteOnlyCopyAsync(
        RedisStreamDelivery delivery,
        Exception exception,
        string reason,
        CancellationToken limit)
    {
        if (!TransportOptions.DeadLetterEnabled)
            return false;

        var fields = DeadLetterFields(delivery, exception, reason);
        var identity = _keys.DeadLetterDedupKey(Guid.NewGuid().ToString("N"));
        var budget = _subscriberOptions.PendingMessageMinIdleTime;
        Exception? lastFailure = null;
        try
        {
            // Bounded from outside, because a stop does not wait for the end of a pause between two tries.
            await BoundedCall.RunAsync(
                givenUp => SettlementRetry.RunAsync(
                    () => AppendCopyAsync(identity, budget, fields, givenUp),
                    failure =>
                    {
                        if (!limit.IsCancellationRequested)
                            lastFailure = failure;
                        return RedisTransportRetry.IsTransientForTheOnlyCopy(failure);
                    },
                    budget,
                    stopBudget: TimeSpan.Zero,
                    TheOnlyCopy,
                    givenUp,
                    Clock,
                    (failure, failing) => SafeLog.Try(
                        (Logger, failure, Id: delivery.MessageId.ToString(), _stream, failing, budget),
                        static s => s.Logger.LogWarning(
                            s.failure,
                            "The dead-letter copy of already-ACKed Redis message {MessageId} on {Stream} has been failing for {Elapsed}. It is repeated for up to {Budget} in all, and its background worker starts no other job meanwhile.",
                            s.Id,
                            s._stream,
                            s.failing,
                            s.budget))),
                Timeout.InfiniteTimeSpan,
                TheOnlyCopy,
                limit,
                Clock).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException ex) when (limit.IsCancellationRequested)
        {
            throw new TimeoutException($"{TheOnlyCopy} was given up, because the time that a stop has for it is over.", lastFailure ?? ex);
        }
    }

    private const string TheOnlyCopy = "The write of a dead-letter copy";

    private async Task<RedisValue> AppendCopyAsync(RedisKey? identity, TimeSpan repeatedFor, NameValueEntry[] fields, CancellationToken cancellationToken)
    {
        if (identity is { } dedupKey)
        {
            try
            {
                return await _database.StreamAddTrimmedOnceAsync(
                    _keys.DeadLetterStream,
                    dedupKey,
                    repeatedFor + RedisTransportRetry.DedupTtl(TransportOptions),
                    fields,
                    TransportOptions.DeadLetterStreamMaxLength,
                    TransportOptions.UseApproximateStreamTrimming,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (RedisReplies.IsRefusal(ex))
            {
                // A host that only consumes may have an ACL for the streams, and none for scripts or for the
                // marker's key. A copy that could be there twice is better than none.
            }
        }

        return await _database.StreamAddAsync(
            _keys.DeadLetterStream,
            fields,
            TransportOptions.DeadLetterStreamMaxLength,
            TransportOptions.UseApproximateStreamTrimming,
            cancellationToken).ConfigureAwait(false);
    }

    private NameValueEntry[] DeadLetterFields(RedisStreamDelivery delivery, Exception exception, string reason)
        =>
        [
            new NameValueEntry("sourceStream", delivery.Stream.ToString()),
            new NameValueEntry("consumerGroup", delivery.ConsumerGroup.ToString()),
            new NameValueEntry("subscriberRole", _role.ToString()),
            new NameValueEntry("messageId", delivery.MessageId.ToString()),
            new NameValueEntry("correlationId", delivery.CorrelationId ?? string.Empty),
            new NameValueEntry("attempt", delivery.Attempt),
            new NameValueEntry("reason", reason),
            new NameValueEntry("exceptionType", exception.GetType().FullName!),
            new NameValueEntry("exceptionMessage", SafeMessage(exception)),
            new NameValueEntry("payload", delivery.Payload),
            new NameValueEntry("occurredAtUtc", DateTimeOffset.UtcNow.ToString("O"))
        ];

    /// <summary>Longest <c>exceptionMessage</c> a dead-letter entry records, in UTF-16 code units.</summary>
    internal const int MaxDeadLetterExceptionMessageLength = 4096;

    /// <summary>
    /// The handler exception's message for the dead-letter entry. The Message getter is user code
    /// (a custom exception can throw or return null), and a burial must not depend on it: a
    /// throwing getter would fail the dead-letter write, and on the early-ACK path — where the
    /// entry is already ACKed and Redis never redelivers it — the copy is the job's only durable
    /// record (NATS parity). Capped surrogate-aware (see PortableText.TruncateWellFormed), so a
    /// message quoting a payload cannot double the entry.
    /// </summary>
    private static string SafeMessage(Exception exception)
    {
        string message;
        try
        {
            message = exception.Message ?? exception.GetType().Name;
        }
        catch (Exception)
        {
            message = exception.GetType().Name;
        }

        return PortableText.TruncateWellFormed(message, MaxDeadLetterExceptionMessageLength);
    }

    /// <summary>
    /// Moves a still-pending delivery to dead-letter storage and acknowledges it. With
    /// dead-lettering disabled the XACK discards the entry for good with no copy anywhere: that
    /// drop is logged at Error (NATS parity), once the XACK has settled it, or a poison entry
    /// past the attempt cap would vanish without a trace.
    /// </summary>
    protected async Task DeadLetterAndAckAsync(
        RedisStreamDelivery delivery,
        Exception exception,
        string reason,
        CancellationToken cancellationToken)
    {
        var copied = await WriteDeadLetterAsync(delivery, exception, reason, cancellationToken).ConfigureAwait(false);
        await SettleAsync(delivery).ConfigureAwait(false);

        // Not before: an entry that stays pending is buried once more.
        if (copied)
        {
            CountDeadLetter();
        }
        else
        {
            SafeLog.Try(
                (Logger, exception, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString(), reason),
                static s => s.Logger.LogError(
                    s.exception,
                    "Redis message {MessageId} on {Stream} was dropped ({Reason}): dead-lettering is disabled, so it was ACKed with no dead-letter copy.",
                    s.Id,
                    s.Stream,
                    s.reason));
        }
    }

    /// <summary>
    /// Dead-letters an entry the early ACK already settled — Redis will never redeliver it, so the
    /// copy is its only durable record and is written with retries — then XACKs it again, which only
    /// matters when the enqueue-time XACK failed. Never throws. Returns whether a copy was written: <c>false</c>
    /// when dead-lettering is disabled or the write failed (a failed write skips the XACK, so an
    /// entry whose enqueue-time XACK also failed stays pending and is redelivered).
    /// </summary>
    protected async Task<bool> TryDeadLetterAfterAckAsync(
        RedisStreamDelivery delivery,
        Exception exception,
        string reason,
        CancellationToken cancellationToken)
    {
        bool copied;
        try
        {
            copied = await WriteOnlyCopyAsync(delivery, exception, reason, cancellationToken).ConfigureAwait(false);
            if (copied)
                CountDeadLetter();
        }
        catch (Exception deadLetterException)
        {
            SafeLog.Try(
                (Logger, deadLetterException, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString(), reason),
                static s => s.Logger.LogError(
                    s.deadLetterException,
                    "Failed to dead-letter already-ACKed Redis message {MessageId} on {Stream} ({Reason}).",
                    s.Id,
                    s.Stream,
                    s.reason));
            return false;
        }

        try
        {
            await AckAsync(delivery, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ackException)
        {
            SafeLog.Try(
                (Logger, ackException, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString()),
                static s => s.Logger.LogWarning(
                    s.ackException,
                    "Failed to re-ACK already-ACKed Redis message {MessageId} on {Stream} after dead-lettering it; if its enqueue-time ACK failed too, it is redelivered.",
                    s.Id,
                    s.Stream));
        }

        return copied;
    }

    /// <summary>
    /// Dead-letters (when enabled) and ACKs a stream entry that could not be turned into a delivery —
    /// for example a foreign or malformed entry with no payload field, or a tombstone left behind when
    /// trimming evicts a still-pending entry. Without this, such an entry throws before
    /// <see cref="HandleAsync"/> runs, so it is never ACKed: the pending-claim loop re-claims it every
    /// cycle and the subscriber faults and restarts indefinitely while the entry never drains.
    /// </summary>
    public async Task DiscardUnprocessableAsync(
        RedisKey stream,
        RedisValue consumerGroup,
        StreamEntry entry,
        Exception failure,
        CancellationToken cancellationToken)
    {
        if (entry.Id.IsNull)
        {
            // A trimmed-while-pending tombstone (Redis 6.2 answers XCLAIM with a nil entry) carries
            // no id to ACK and no payload to record. The client rejects an XACK with its null id,
            // so buried here it would get another dead-letter copy every claim cycle. The claim
            // loop drains it by its pending id instead; nothing to settle here.
            SafeLog.Try(
                (Logger, failure, _stream),
                static s => s.Logger.LogDebug(s.failure, "Redis claim on {Stream} returned a trimmed tombstone; skipping it.", s._stream));
            return;
        }

        // With dead-lettering disabled the burial itself logs the drop, with this failure attached.
        if (TransportOptions.DeadLetterEnabled)
        {
            SafeLog.Try(
                (Logger, failure, Id: entry.Id.ToString(), _stream),
                static s => s.Logger.LogError(
                    s.failure,
                    "Redis entry {MessageId} on {Stream} could not be parsed into a delivery; dead-lettering and ACKing it to avoid a poison-message loop.",
                    s.Id,
                    s._stream));
        }

        var delivery = new RedisStreamDelivery(
            stream,
            consumerGroup,
            entry.Id,
            DescribeRawEntry(entry),
            RedisCorrelationIdExtractor.TryReadField(entry, TransportOptions.CorrelationIdField),
            Attempt: 0,
            entry);

        await TryDeadLetterAndAckAsync(delivery, failure, "unparsable_entry").ConfigureAwait(false);
    }

    /// <summary>
    /// Buries an entry that has been handed out more often than <see cref="MaxDeliveryAttempts"/> allows, without running
    /// its job again. A job that ends its process each time leaves no failure in any log, so this line is what names it.
    /// </summary>
    protected Task BuryUnrunAsync(RedisStreamDelivery delivery)
    {
        // With dead-lettering disabled the burial itself logs the drop, with this failure attached.
        if (TransportOptions.DeadLetterEnabled)
        {
            SafeLog.Try(
                (Logger, Id: delivery.MessageId.ToString(), _stream, delivery.Attempt, MaxDeliveryAttempts),
                static s => s.Logger.LogError(
                    "Redis message {MessageId} on {Stream} arrived on attempt {Attempt} with a cap of {MaxDeliveryAttempts}; dead-lettering it without running it.",
                    s.Id,
                    s._stream,
                    s.Attempt,
                    s.MaxDeliveryAttempts));
        }

        return TryDeadLetterAndAckAsync(
            delivery,
            new InvalidOperationException($"Redis message exceeded {MaxDeliveryAttempts} delivery attempts: this was attempt {delivery.Attempt}, and it was not run."),
            "max_delivery_attempts_exceeded");
    }

    /// <summary>
    /// Burial that never throws ("a burial that throws is a burial that failed" — DB-transport
    /// parity). Unguarded, a dead-letter XADD that fails — MISCONF/OOM, the adapter's timeout, a
    /// WRONGTYPE on the dead-letter key — would escape past the XACK to the supervisor, which
    /// restarts the subscriber; the pending-claim loop would then claim the same entry again every
    /// cycle, and every restart would abandon the rest of the claimed batch with bumped counts.
    /// Every burial of an entry that is still pending goes through here (the early-ACK workers
    /// guard their own post-ACK burials). Settlement deliberately ignores cancellation: a shutdown
    /// landing between the XADD and the XACK would leave the entry in the PEL to be reclaimed and
    /// dead-lettered a SECOND time.
    /// </summary>
    protected async Task TryDeadLetterAndAckAsync(RedisStreamDelivery delivery, Exception exception, string reason)
    {
        try
        {
            await DeadLetterAndAckAsync(delivery, exception, reason, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception deadLetterException)
        {
            SafeLog.Try(
                (Logger, deadLetterException, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString(), reason),
                static s => s.Logger.LogError(
                    s.deadLetterException,
                    "Failed to dead-letter Redis message {MessageId} on {Stream} ({Reason}); the entry stays pending and is reclaimed on the next pending-claim cycle.",
                    s.Id,
                    s.Stream,
                    s.reason));
        }
    }

    private static string DescribeRawEntry(StreamEntry entry)
        => entry.Values is { Length: > 0 }
            ? string.Join("; ", entry.Values.Select(value => $"{value.Name}={value.Value}"))
            : string.Empty;

    /// <summary>Reports an already-ACKed entry to <see cref="RedisSubscriberOptions.OnBackgroundFailure"/>. Never throws.</summary>
    protected ValueTask NotifyBackgroundFailureAsync(RedisStreamDelivery delivery, Exception exception)
        => NotifyBackgroundFailureWithinAsync(delivery, exception, CancellationToken.None);

    /// <summary>
    /// <see cref="NotifyBackgroundFailureAsync"/>, waiting for the callback only until
    /// <paramref name="cancellationToken"/> — the stop-time reserve passes its own, so a slow
    /// callback cannot hold the stop past it; the callback itself runs on, and a late fault is
    /// still logged. Never throws.
    /// </summary>
    protected async ValueTask NotifyBackgroundFailureWithinAsync(
        RedisStreamDelivery delivery,
        Exception exception,
        CancellationToken cancellationToken)
    {
        var callback = _subscriberOptions.OnBackgroundFailure;
        if (callback is null)
            return;

        Task? pending = null;
        try
        {
            var notification = callback(new RedisBackgroundFailureContext(
                _stream,
                _consumerGroup,
                _role.ToString(),
                delivery.MessageId.ToString(),
                delivery.CorrelationId,
                delivery.Payload,
                exception));
            if (!cancellationToken.CanBeCanceled || notification.IsCompleted)
            {
                await notification.ConfigureAwait(false);
                return;
            }

            pending = notification.AsTask();
            await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (pending is not null && cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(
                (Logger, Id: delivery.MessageId.ToString(), _stream),
                static s => s.Logger.LogWarning(
                    "Redis OnBackgroundFailure callback for already-ACKed message {MessageId} on {Stream} did not finish within the stop-time reserve; no longer waiting for it.",
                    s.Id,
                    s._stream));
            _ = pending.ContinueWith(
                static (abandoned, state) =>
                {
                    var (logger, id, stream) = ((ILogger, string, string))state!;
                    SafeLog.Try(
                        (logger, abandoned.Exception, id, stream),
                        static s => s.logger.LogError(
                            s.Exception,
                            "Redis background failure callback failed for already-ACKed message {MessageId} on {Stream}.",
                            s.id,
                            s.stream));
                },
                (Logger, delivery.MessageId.ToString(), _stream),
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
        catch (Exception callbackException)
        {
            SafeLog.Try(
                (Logger, callbackException, Id: delivery.MessageId.ToString(), _stream),
                static s => s.Logger.LogError(
                    s.callbackException,
                    "Redis background failure callback failed for already-ACKed message {MessageId} on {Stream}.",
                    s.Id,
                    s._stream));
        }
    }
}

internal sealed class AwaitingRedisMessageDispatcher(
    Func<RedisStreamDelivery, CancellationToken, Task> handler,
    IRedisStreamDatabase database,
    RedisAsyncResponseTransportOptions transportOptions,
    RedisSubscriberOptions subscriberOptions,
    ILogger logger,
    RedisKey stream,
    RedisValue consumerGroup,
    RedisSubscriberRole role,
    TimeProvider clock,
    CancellationToken stopping)
    : RedisMessageDispatcher(handler, database, transportOptions, subscriberOptions, logger, stream, consumerGroup, role, clock, stopping)
{
    /// <summary>Handles the delivered message.</summary>
    public override async Task<RedisDispatchOutcome> HandleAsync(
        RedisStreamDelivery delivery,
        CancellationToken subscriberCancellationToken)
    {
        if (AlreadyExceededDeliveryAttempts(delivery))
        {
            await BuryUnrunAsync(delivery).ConfigureAwait(false);
            return RedisDispatchOutcome.Processed;
        }

        try
        {
            await ExecuteHandlerAsync(delivery, subscriberCancellationToken).ConfigureAwait(false);
        }
        catch (DurableFlowInterruptedException)
        {
            // Host stop, recognised by type rather than by token: ApplicationStopping fires before
            // hosted services stop, so the flow engine interrupts the run while this subscriber's
            // token is still live. Read as a handler failure it would be logged as one and — at
            // MaxDeliveryAttempts — dead-lettered and ACKed: a flow's only wake-up buried because
            // of a deploy. The caller gives the entry back, unsettled, for redelivery.
            // Comes before the catch for a cancelled token, whose exceptions include this one: a step
            // that is at work when the host stops may end after this subscriber's own stop.
            SignalHandBack();
            SafeLog.Try(
                (Logger, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString()),
                static s => s.Logger.LogInformation(
                    "Redis message {MessageId} on {Stream} was handed back by the flow engine because the host is stopping; it goes back to the queue.",
                    s.Id,
                    s.Stream));
            return RedisDispatchOutcome.HandedBack;
        }
        catch (OperationCanceledException) when (subscriberCancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (DurableFlowLeaseContendedException ex) when (ex.IsHeldByOwnJob)
        {
            SafeLog.Try(
                (Logger, ex.FlowId, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString()),
                static s => s.Logger.LogInformation(
                    "Redis message {MessageId} on {Stream} is a second delivery of a job whose flow {FlowId} is alive in another process. It stays pending and is looked at again; this costs it no attempt.",
                    s.Id,
                    s.Stream,
                    s.FlowId));
            return RedisDispatchOutcome.NotYet;
        }
        catch (Exception ex) when (ReachedDeliveryAttempts(delivery))
        {
            await TryDeadLetterAndAckAsync(delivery, ex, "handler_failed_max_attempts").ConfigureAwait(false);
            return RedisDispatchOutcome.Processed;
        }
        catch
        {
            // Leave the entry pending. The subscriber's pending-claim loop reclaims it after
            // PendingMessageMinIdleTime, giving Redis-backed retry without a hot loop.
            return RedisDispatchOutcome.Failed;
        }

        // Outside the handler's try/catch: an ACK that fails after a successful handler is not a
        // handler failure, and must not bury work that is done. What still fails after the retries is
        // logged; the entry stays pending and at-least-once redelivery applies.
        try
        {
            await SettleAsync(delivery).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, ex, Id: delivery.MessageId.ToString(), Stream: delivery.Stream.ToString()),
                static s => s.Logger.LogWarning(
                    s.ex,
                    "Failed to ACK Redis message {MessageId} on {Stream} after a successful handler; the entry stays pending and may be redelivered.",
                    s.Id,
                    s.Stream));
        }

        return RedisDispatchOutcome.Processed;
    }
}

internal sealed class QueuedRedisMessageDispatcher : RedisMessageDispatcher
{
    private readonly Channel<RedisStreamDelivery> _queue;
    private readonly Task[] _workers;
    private readonly CancellationTokenSource _drainCancellation = new();
    private readonly TimeSpan _drainTimeout;

    // BackgroundDrainTimeout is the whole of what a stop may take here, and startup validation counts it as
    // that. It runs from the subscriber's stop on: a settlement that is still being repeated then draws on it too.
    private readonly StopBudget _stopBudget;
    private readonly CancellationTokenRegistration _stopRegistration;

    // What a stop keeps for the copies and reports of the jobs it leaves behind. Neither runs before the drain
    // has lapsed. The first is half as long, for a Redis that takes no copy: then the reports are the only
    // record of those jobs, and need a share of the time.
    private readonly CancellationTokenSource _firstCopyLimit;
    private readonly CancellationTokenSource _reserve;
    private volatile bool _copiesAreTaken;
    private readonly int _capacity;
    private readonly string _stream;
    private int _pendingCount;
    private int _runningCount;
    private int _disposeStarted;

    /// <summary>Runs the QueuedRedisMessageDispatcher operation.</summary>
    public QueuedRedisMessageDispatcher(
        Func<RedisStreamDelivery, CancellationToken, Task> handler,
        IRedisStreamDatabase database,
        RedisAsyncResponseTransportOptions transportOptions,
        RedisSubscriberOptions subscriberOptions,
        ILogger logger,
        RedisKey stream,
        RedisValue consumerGroup,
        RedisSubscriberRole role,
        TimeProvider clock,
        CancellationToken stopping,
        CancellationToken subscriberStopping)
        : base(handler, database, transportOptions, subscriberOptions, logger, stream, consumerGroup, role, clock, stopping)
    {
        _stream = stream.ToString();
        _drainTimeout = subscriberOptions.BackgroundDrainTimeout;
        _firstCopyLimit = new CancellationTokenSource(Timeout.InfiniteTimeSpan, clock);
        _reserve = new CancellationTokenSource(Timeout.InfiniteTimeSpan, clock);
        _stopBudget = new StopBudget(_drainTimeout, clock);
        _stopRegistration = subscriberStopping.UnsafeRegister(static budget => ((StopBudget)budget!).Remaining(), _stopBudget);
        _capacity = subscriberOptions.BackgroundQueueCapacity;
        _queue = Channel.CreateBounded<RedisStreamDelivery>(new BoundedChannelOptions(subscriberOptions.BackgroundQueueCapacity)
        {
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = subscriberOptions.BackgroundWorkerCount == 1,
            SingleWriter = false
        });

        _workers = Enumerable.Range(0, subscriberOptions.BackgroundWorkerCount)
            .Select(workerIndex => Task.Run(() => RunWorkerAsync(workerIndex)))
            .ToArray();

        // Guarded (SQS/RabbitMQ parity): the workers are running by now, and a logging provider that throws
        // here would fail the subscriber for good, with nobody left to complete the queue they read.
        SafeLog.Try(
            (Logger, _stream, subscriberOptions, _drainTimeout),
            static s => s.Logger.LogInformation(
                "Created Redis ACK-after-enqueue dispatcher for {Stream} with {WorkerCount} worker(s), queue capacity {QueueCapacity}, drain timeout {DrainTimeout}.",
                s._stream,
                s.subscriberOptions.BackgroundWorkerCount,
                s.subscriberOptions.BackgroundQueueCapacity,
                s._drainTimeout));
    }

    internal int PendingCount => Volatile.Read(ref _pendingCount);
    internal int RunningCount => Volatile.Read(ref _runningCount);

    public override bool CanAcceptMore => Volatile.Read(ref _pendingCount) < _capacity;

    public override int FreeCapacity => Math.Max(0, _capacity - Volatile.Read(ref _pendingCount));

    /// <summary>At most a quarter of the drain's time, which it comes out of.</summary>
    protected override TimeSpan SettlementStopBudget
    {
        get
        {
            var quarter = _drainTimeout / 4;
            return quarter < base.SettlementStopBudget ? quarter : base.SettlementStopBudget;
        }
    }

    /// <summary>Handles the delivered message.</summary>
    public override async Task<RedisDispatchOutcome> HandleAsync(
        RedisStreamDelivery delivery,
        CancellationToken subscriberCancellationToken)
    {
        // Pre-execution cap, BEFORE the enqueue-and-ACK (awaiting-dispatcher parity): the
        // pending-claim loop feeds this dispatcher real XPENDING delivery counts too. Without the
        // check an over-cap entry — deferred under backpressure and reclaimed each cycle, or
        // re-claimed after a swallowed post-enqueue ACK failure — would be re-enqueued and
        // re-executed forever, with nothing ever consulting MaxDeliveryAttempts to bury it.
        if (AlreadyExceededDeliveryAttempts(delivery))
        {
            await BuryUnrunAsync(delivery).ConfigureAwait(false);
            return RedisDispatchOutcome.Processed;
        }

        Interlocked.Increment(ref _pendingCount);
        if (!_queue.Writer.TryWrite(delivery))
        {
            Interlocked.Decrement(ref _pendingCount);
            SafeLog.Try(
                (Logger, Id: delivery.MessageId.ToString(), _stream, PendingCount, RunningCount),
                static s => s.Logger.LogWarning(
                    "Redis background queue rejected message {MessageId} for {Stream}; leaving it pending for retry. Pending={PendingCount}, Running={RunningCount}.",
                    s.Id,
                    s._stream,
                    s.PendingCount,
                    s.RunningCount));
            return RedisDispatchOutcome.Deferred;
        }

        // The entry now belongs to a background worker, which decrements _pendingCount when it dequeues.
        // Do not touch the counter again here, even if the ACK below fails — otherwise it double-counts.
        // The job is running or about to, so an entry that stays pending is run a second time beside it.
        try
        {
            await SettleAsync(delivery).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, ex, Id: delivery.MessageId.ToString(), _stream),
                static s => s.Logger.LogError(
                    s.ex,
                    "Failed to ACK Redis message {MessageId} for {Stream} after enqueue; it is being processed but Redis will redeliver it after the pending idle window.",
                    s.Id,
                    s._stream));
        }

        return RedisDispatchOutcome.Processed;
    }

    /// <summary>The dead-letter reason of an early-ACK entry the flow engine handed back at host stop.</summary>
    internal const string HandedBackAfterCommitReason = "handed_back_after_commit";

    /// <summary>The dead-letter reason of an early-ACK entry the drain budget left unstarted.</summary>
    internal const string DrainBudgetLapsedReason = "drain_budget_lapsed_after_ack";

    /// <summary>
    /// Drains the workers, then buries and reports whatever is still queued.
    /// <see cref="RedisSubscriberOptions.BackgroundDrainTimeout"/> is the whole spend the
    /// shutdown-budget validator sums for this dispatcher, so it is split rather than exceeded
    /// (NATS/DB parity): three quarters let queued and running handlers finish, and the last
    /// quarter is RESERVED for dead-lettering and reporting what is still queued once that lapses.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStarted, 1) != 0)
            return;

        SafeLog.Try(
            (Logger, _stream, PendingCount, RunningCount),
            static s => s.Logger.LogInformation(
                "Draining Redis ACK-after-enqueue dispatcher for {Stream}. Pending={PendingCount}, Running={RunningCount}.",
                s._stream,
                s.PendingCount,
                s.RunningCount));
        _queue.Writer.TryComplete();

        // What the subscriber's loop took to end has come out of it. The copies and reports need a rest of it
        // in any case.
        await _stopRegistration.DisposeAsync().ConfigureAwait(false);
        var budget = _stopBudget.Remaining();
        if (budget < _drainTimeout / 4)
            budget = _drainTimeout / 4;
        var routingReserve = budget / 4;
        var drainBudget = budget - routingReserve;
        var workers = Task.WhenAll(_workers);
        try
        {
            await workers.WaitAsync(drainBudget, Clock).ConfigureAwait(false);
            DisposeTokenSources();
            return;
        }
        catch (TimeoutException ex)
        {
            _firstCopyLimit.CancelAfter(routingReserve / 2);
            _reserve.CancelAfter(routingReserve);
            _drainCancellation.Cancel();
            SafeLog.Try(
                (Logger, ex, _stream, drainBudget, PendingCount, RunningCount),
                static s => s.Logger.LogWarning(
                    s.ex,
                    "Timed out after {DrainBudget} while draining Redis ACK-after-enqueue dispatcher for {Stream}. Pending={PendingCount}, Running={RunningCount}. Dead-lettering the entries still queued; already-ACKed work still running may be interrupted by host shutdown.",
                    s.drainBudget,
                    s._stream,
                    s.PendingCount,
                    s.RunningCount));
        }
        catch (Exception ex)
        {
            // A worker faulted outside its own handler guard (DB/NATS dispatcher parity). WhenAll
            // only completes once every worker has finished, so the sources are safe to dispose here
            // — and the fault must not escape DisposeAsync and mask the real shutdown path.
            SafeLog.Try(
                (Logger, ex, _stream),
                static s => s.Logger.LogDebug(s.ex, "Redis ACK-after-enqueue dispatcher drain for {Stream} ended with an error.", s._stream));
            DisposeTokenSources();
            return;
        }

        // Bury the queued entries HERE, not in the worker loop: an entry still queued when the
        // drain lapses means every worker is inside a handler (an idle one would have dequeued
        // it), and the handler takes no token, so a worker may come free only after the process has
        // gone. The entries were ACKed at enqueue, and Redis never delivers them again. A worker that
        // does come free routes entries too; each is read exactly once.
        //
        // EVERY entry is buried before ANY is reported (NATS/Kafka/RabbitMQ parity): the report
        // awaits the user's OnBackgroundFailure, and awaited between burials, one slow callback (an
        // alert stuck on HTTP) would spend the whole reserve on the first entry.
        //
        // Every entry is read, however little time is left: that takes none, and an entry that nobody names is
        // lost without a trace.
        var routed = new List<(RedisStreamDelivery Delivery, OperationCanceledException Lapsed)>();
        while (_queue.Reader.TryRead(out var undrained))
        {
            Interlocked.Decrement(ref _pendingCount);
            var lapsed = DrainLapsed();
            routed.Add((undrained, lapsed));
            await BuryUndrainedAsync(undrained, lapsed).ConfigureAwait(false);
        }

        // Each callback is awaited only within what is left of the reserve; one that outlives it
        // runs on unawaited (NotifyBackgroundFailureWithinAsync logs that, and a late fault). Off the
        // stop path (StopTimeReports): a callback that holds its thread would hold the stop with it.
        var reserveToken = _reserve.Token;
        if (routed.Count > 0)
        {
            var invoked = 0;
            await StopTimeReports.RunAsync(
                async () =>
                {
                    foreach (var (delivery, lapsed) in routed)
                    {
                        Interlocked.Increment(ref invoked);
                        await NotifyBackgroundFailureWithinAsync(delivery, lapsed, reserveToken).ConfigureAwait(false);
                    }
                },
                reserveToken).ConfigureAwait(false);

            // The reports behind a callback that still holds the thread. They are not cancelled: one
            // that starts before the process exits may yet be the only record of its job.
            var left = routed.Count - Volatile.Read(ref invoked);
            if (left > 0)
            {
                SafeLog.Try(
                    (Logger, left, _stream, routingReserve),
                    static s => s.Logger.LogWarning(
                        "OnBackgroundFailure was not invoked for {Count} lapsed already-ACKed Redis message(s) on {Stream} before the stop went on: a callback held its thread past the {Reserve} reserved after the drain budget lapsed. They are reported only if it returns before the process exits; their dead-letter outcome is logged per message above.",
                        s.left,
                        s._stream,
                        s.routingReserve));
            }
        }

        try
        {
            // What remains of the reserve lets a handler that honors the cancellation report it.
            await workers.WaitAsync(reserveToken).ConfigureAwait(false);
            DisposeTokenSources();
            return;
        }
        catch (OperationCanceledException) when (reserveToken.IsCancellationRequested)
        {
            // What still runs goes on for as long as the process does.
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, ex, _stream),
                static s => s.Logger.LogDebug(s.ex, "Redis ACK-after-enqueue dispatcher drain for {Stream} ended with an error.", s._stream));
            DisposeTokenSources();
            return;
        }

        // The workers are still running and observe the tokens, so disposing the sources now
        // would throw ObjectDisposedException inside them. Dispose once they actually finish, off
        // the shutdown path, so the sources are not leaked either.
        _ = workers.ContinueWith(
            _ => DisposeTokenSources(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private void DisposeTokenSources()
    {
        _drainCancellation.Dispose();
        _firstCopyLimit.Dispose();
        _reserve.Dispose();
    }

    /// <summary>
    /// Buries an already-ACKed entry the drain budget left unstarted: Redis will never redeliver
    /// it, so the dead-letter copy and the OnBackgroundFailure report are its only record. The
    /// copy is written first and the report made second, so a slow callback cannot cost the copy;
    /// the log says which of them exist. For a worker that comes free during the stop; the stop itself
    /// runs the two halves as separate passes, every burial before any report.
    /// </summary>
    private async Task RouteUndrainedAsync(RedisStreamDelivery delivery)
    {
        var lapsed = DrainLapsed();
        await BuryUndrainedAsync(delivery, lapsed).ConfigureAwait(false);
        await NotifyBackgroundFailureAsync(delivery, lapsed).ConfigureAwait(false);
    }

    /// <summary>The failure an entry the drain budget left unstarted is dead-lettered and reported with.</summary>
    private static OperationCanceledException DrainLapsed() => new(
        "The ACK-after-enqueue drain budget lapsed before this already-ACKed message was handled.");

    /// <summary>
    /// The burial half of <see cref="RouteUndrainedAsync"/>: writes the dead-letter copy within the stop's
    /// reserve, and logs which record exists. Until Redis has taken one, the copies get half of the reserve, all of
    /// them together, and from then on what is left of it. Past that no further one is tried. Never throws.
    /// </summary>
    private async Task BuryUndrainedAsync(RedisStreamDelivery delivery, OperationCanceledException lapsed)
    {
        var limit = _copiesAreTaken ? _reserve.Token : _firstCopyLimit.Token;
        if (!limit.IsCancellationRequested && await TryDeadLetterAfterAckAsync(delivery, lapsed, DrainBudgetLapsedReason, limit).ConfigureAwait(false))
        {
            _copiesAreTaken = true;
            SafeLog.Try(
                (Logger, Id: delivery.MessageId.ToString(), _stream),
                static s => s.Logger.LogWarning(
                    "Redis background handler for already-ACKed message {MessageId} on {Stream} was not started: the dispatcher's drain budget had lapsed. Dead-lettered a copy (drain_budget_lapsed_after_ack) and surfacing via OnBackgroundFailure.",
                    s.Id,
                    s._stream));
        }
        else
        {
            SafeLog.Try(
                (Logger, Id: delivery.MessageId.ToString(), _stream, Why: NoCopyReason),
                static s => s.Logger.LogError(
                    "Redis background handler for already-ACKed message {MessageId} on {Stream} was not started: the dispatcher's drain budget had lapsed, Redis will not redeliver it, and {Why}, so the job is lost unless OnBackgroundFailure records it.",
                    s.Id,
                    s._stream,
                    s.Why));
        }
    }

    /// <summary>
    /// What ends the attempts to write the copy of a job that has run, if Redis does not take it during a stop.
    /// The log and the callback then have to do, and they need a share of the reserve too. Nobody waits for a job
    /// that ends after the reserve.
    /// </summary>
    private CancellationToken CopyLimit
        => !_copiesAreTaken && !_firstCopyLimit.IsCancellationRequested ? _firstCopyLimit.Token
            : !_reserve.IsCancellationRequested ? _reserve.Token
            : CancellationToken.None;

    /// <summary>Why an early-ACK burial wrote no copy, for its Error log.</summary>
    private string NoCopyReason => TransportOptions.DeadLetterEnabled
        ? "the dead-letter write failed"
        : "no dead-letter destination is configured";

    private async Task RunWorkerAsync(int workerIndex)
    {
        await foreach (var delivery in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            Interlocked.Decrement(ref _pendingCount);
            Interlocked.Increment(ref _runningCount);

            // Once the drain budget has lapsed, STOP executing. The token below cannot stop the
            // real handler — it is `_ingress.HandleWorkerMessageAsync(payload)`, whose target takes
            // no CancellationToken — so without this check the loop would keep starting fresh work
            // past the budget, and every entry still queued at process exit would vanish with no
            // record (they were ACKed at enqueue, so Redis will not redeliver them). Route them
            // through the same dead-letter/OnBackgroundFailure path the stop-time reserve uses.
            if (_drainCancellation.IsCancellationRequested)
            {
                try
                {
                    await RouteUndrainedAsync(delivery).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref _runningCount);
                }

                continue;
            }

            try
            {
                await ExecuteHandlerAsync(
                    delivery,
                    _drainCancellation.Token,
                    logFailures: false).ConfigureAwait(false);
            }
            catch (DurableFlowInterruptedException ex)
            {
                // Host stop — even when the drain has not started (ApplicationStopping fires
                // first): not a handler failure, so no Error log. But the entry was ACKed at
                // enqueue and Redis will never redeliver it, so beyond the OnBackgroundFailure
                // report a dead-letter copy under its own reason is its only durable record: a
                // replay is safe, the run resuming from its last checkpoint. Checked before the
                // drain's own cancellation below, so a hand-back is recorded as one whenever it
                // lands. The copy is written BEFORE the user's callback is awaited: behind a slow
                // callback (an alert over HTTP) the stop could tear the multiplexer down before the
                // only durable record was ever written. A Redis that does not answer is not waited
                // for past the stop's reserve: the log and the callback then have to do.
                SignalHandBack();
                if (await TryDeadLetterAfterAckAsync(delivery, ex, HandedBackAfterCommitReason, CopyLimit).ConfigureAwait(false))
                {
                    SafeLog.Try(
                        (Logger, Id: delivery.MessageId.ToString(), _stream),
                        static s => s.Logger.LogWarning(
                            "Redis background handler for already-ACKed message {MessageId} on {Stream} was handed back by the flow engine because the host is stopping; Redis will not redeliver it. Dead-lettered a copy (handed_back_after_commit) and surfacing via OnBackgroundFailure.",
                            s.Id,
                            s._stream));
                }
                else
                {
                    // No copy exists: the wake-up is lost unless the report records it.
                    SafeLog.Try(
                        (Logger, Id: delivery.MessageId.ToString(), _stream, Why: NoCopyReason),
                        static s => s.Logger.LogError(
                            "Redis background handler for already-ACKed message {MessageId} on {Stream} was handed back by the flow engine because the host is stopping; Redis will not redeliver it, and {Why}, so the wake-up is lost unless OnBackgroundFailure records it (resume the flow explicitly).",
                            s.Id,
                            s._stream,
                            s.Why));
                }

                await NotifyBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (_drainCancellation.IsCancellationRequested)
            {
                // The drain budget lapsed with this already-ACKed entry still unprocessed: Redis
                // will not redeliver it, so surface the drop through OnBackgroundFailure instead of
                // losing it silently.
                SafeLog.Try(
                    (Logger, Id: delivery.MessageId.ToString(), _stream),
                    static s => s.Logger.LogWarning(
                        "Redis background handler for already-ACKed message {MessageId} on {Stream} was canceled during dispatcher shutdown; surfacing via OnBackgroundFailure.",
                        s.Id,
                        s._stream));
                await NotifyBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                SafeLog.Try(
                    (Logger, ex, Id: delivery.MessageId.ToString(), _stream),
                    static s => s.Logger.LogError(
                        s.ex,
                        "Redis background handler failed for already-ACKed message {MessageId} on {Stream}.",
                        s.Id,
                        s._stream));

                // Copy first, report second (see the hand-back arm above).
                if (!await TryDeadLetterAfterAckAsync(delivery, ex, "background_handler_failed_after_ack", CopyLimit).ConfigureAwait(false))
                {
                    SafeLog.Try(
                        (Logger, Id: delivery.MessageId.ToString(), _stream, Why: NoCopyReason),
                        static s => s.Logger.LogError(
                            "No dead-letter copy of already-ACKed Redis message {MessageId} on {Stream} was written ({Why}); the failure is only observable via logs and OnBackgroundFailure.",
                            s.Id,
                            s._stream,
                            s.Why));
                }

                await NotifyBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _runningCount);
            }
        }
    }
}
