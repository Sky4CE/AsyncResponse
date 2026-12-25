namespace AsyncResponse.Channels.PostgreSQL;

/// <summary>
/// Options for the PostgreSQL-backed async-response channel.
/// <para>
/// Active waiters are woken with PostgreSQL <c>LISTEN/NOTIFY</c>. Response envelopes are stored in a
/// table and notifications carry only the correlation id, avoiding PostgreSQL's small NOTIFY payload
/// limit. Durable <see cref="RecoveryState"/> entries live in a separate table so late responses can
/// resume or fail flows after the original waiter process dies.
/// </para>
/// </summary>
public sealed class PostgreSqlAsyncResponseChannelOptions : DurableAsyncResponseChannelOptions
{
    /// <summary>The channel name reported to the startup validator.</summary>
    public const string ChannelName = "PostgreSQL";

    private string _schemaName = "public";
    private string _defaultNotificationChannel = PostgreSqlChannelSql.DefaultNotificationChannel("public");
    private string? _notificationChannel;

    /// <summary>Database schema that contains the channel tables. Default: <c>public</c>.</summary>
    public string SchemaName
    {
        get => _schemaName;
        set
        {
            _schemaName = value;
            _defaultNotificationChannel = PostgreSqlChannelSql.DefaultNotificationChannel(value);
        }
    }

    /// <summary>
    /// Table storing durable recovery registrations. Each waiter registration is one row keyed by
    /// correlation id and registration id.
    /// </summary>
    public string RecoveryStateTable { get; set; } = "asyncresponse_recovery_state";

    /// <summary>
    /// Table storing response envelopes until they expire. Notifications carry correlation ids;
    /// waiters load the envelopes from this table.
    /// </summary>
    public string MessageTable { get; set; } = "asyncresponse_channel_messages";

    /// <summary>
    /// Table storing short-lived live-subscriber heartbeats for watchdog liveness and the publish
    /// fast path.
    /// </summary>
    public string SubscriberTable { get; set; } = "asyncresponse_channel_subscribers";

    /// <summary>
    /// PostgreSQL notification channel used to wake local listener loops. Must be a simple
    /// PostgreSQL identifier. Default: <c>asyncresponse_channel_notify</c> in the schema <c>public</c>, and that
    /// name with the schema's behind it in any other (<c>asyncresponse_channel_notify_orders</c>).
    /// <para>
    /// All hosts of one schema need the same name: those with another one find each other's responses only when
    /// they next look into the table. Every role that may connect to the database can listen to it, whatever its
    /// rights on the schema, and a notification carries a correlation id.
    /// </para>
    /// </summary>
    public string NotificationChannel
    {
        get => _notificationChannel ?? _defaultNotificationChannel;
        // A configuration binder writes back what it has read. That names no channel, and SchemaName may still change.
        set => _notificationChannel = ReferenceEquals(value, _defaultNotificationChannel) ? null : value;
    }

    /// <summary>
    /// Creates the schema, tables, and indexes on first use. Disable when migrations provision them
    /// out of band.
    /// </summary>
    public bool AutoCreateSchema { get; set; } = true;

    /// <summary>
    /// How long response-envelope rows are retained for active waiter delivery and missed-notify
    /// recovery. Expired rows are pruned opportunistically during channel operations.
    /// </summary>
    public TimeSpan MessageRetention { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// How long a publisher waits for a live waiter to acknowledge loading a response envelope
    /// before it hands the response to the wait's recovery callback instead. A response that no
    /// callback of the wait takes is stored for the waiter until <see cref="MessageRetention"/> ends.
    /// If the database goes away meanwhile, the waiter gets this time again once it is back, so the
    /// publisher then waits up to three times as long. A waiter in the publisher's own process that has
    /// older responses to get first has this time from when they have been read. Default: 5 seconds.
    /// </summary>
    public TimeSpan DeliveryConfirmationTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Poll interval used while a publisher waits for delivery acknowledgement. Default: 50 ms.
    /// </summary>
    public TimeSpan DeliveryConfirmationPollInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Fallback poll interval used by the listener loop to catch messages if a notification is
    /// missed during reconnect. Default: 250 ms.
    /// </summary>
    public TimeSpan ListenerPollInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Minimum interval between full safety-net sweeps. A full sweep asks the store for every in-flight
    /// waiter: with one query per waiter up to eight of them, and one per 1,000 from there on, plus one for
    /// each waiter that has something new. On this provider the sweep only covers wake notifications
    /// lost in failure windows (NOTIFY carries normal delivery), so this bounds idle
    /// database load without touching normal delivery latency — it stretches only the worst-case
    /// recovery of a LOST wake. It applies only while a <c>LISTEN</c> is established: before the
    /// first one and from a listen-connection failure until the next successful <c>LISTEN</c> the
    /// sweep is the only cross-process wake and runs every
    /// <c>min(FullSweepInterval, DeliveryConfirmationTimeout / 4)</c> (1.25 s on defaults), and
    /// each (re)established <c>LISTEN</c> triggers one immediate full sweep. Default: 5 seconds. Set
    /// null to sweep on every poll tick, which costs those queries per tick even when nothing happens.
    /// </summary>
    public TimeSpan? FullSweepInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Rows one query reads when the channel looks for a correlation id's responses. A dispatch
    /// pass reads up to 16 such pages of new rows and one page of retained history for each
    /// subscribed correlation id; what is left waits for the id's next pass. Default: 64.
    /// </summary>
    public int PendingMessageBatchSize { get; set; } = 64;

    /// <summary>
    /// Minimum interval between incremental reconciliation passes over retained message history.
    /// Normal scans keep their forward cursor; reconciliation catches late commits behind it,
    /// including rows already acknowledged by another process. One history page is read per
    /// dispatch pass so a long history cannot monopolize delivery to other correlations.
    /// Default: 5 seconds; large histories take additional poll intervals to reconcile.
    /// </summary>
    public TimeSpan HistoryReconciliationInterval { get; set; } = TimeSpan.FromSeconds(5);


    /// <summary>
    /// How often a live waiter refreshes its subscriber heartbeat row. Default: 10 seconds.
    /// </summary>
    public TimeSpan SubscriberHeartbeatInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a subscriber heartbeat remains live without refresh. Keep this above
    /// <see cref="SubscriberHeartbeatInterval"/>. After a database outage, a publish that finds no
    /// live waiter gives one the time to refresh its heartbeat before it runs a recovery callback:
    /// two intervals, or 20 seconds if that is longer, and never more than the difference between
    /// the two options. Default: 30 seconds.
    /// </summary>
    public TimeSpan SubscriberHeartbeatTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Minimum interval between opportunistic prunes of expired channel rows. Pruning is housekeeping
    /// only (read queries filter on expiry), so throttling it keeps publishes off a full-table delete
    /// on every call. Set to <see cref="TimeSpan.Zero"/> to prune on every operation. Default: 30 seconds.
    /// </summary>
    public TimeSpan PruneInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Maximum attempts for a response-row insert. Set to 1 to disable publish retries. Default: 3.</summary>
    public int PublishMaxAttempts { get; set; } = 3;

    /// <summary>Initial delay before retrying a failed response-row insert. Default: 50 ms.</summary>
    public TimeSpan PublishRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Maximum delay between response-row insert retries. Default: 1 second.</summary>
    public TimeSpan PublishRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Validates the option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        // Shared channel knobs (RecoveryStateExpiry, DefaultTimeout, DisposalDrainTimeout) go through
        // the ONE base guard set: a copy of it here would silently miss every knob the base gets later.
        ValidateShared(nameof(PostgreSqlAsyncResponseChannelOptions));

        PostgreSqlChannelSql.ValidateIdentifier(SchemaName, nameof(SchemaName));
        PostgreSqlChannelSql.ValidateIdentifier(RecoveryStateTable, nameof(RecoveryStateTable));
        PostgreSqlChannelSql.ValidateIdentifier(MessageTable, nameof(MessageTable));
        PostgreSqlChannelSql.ValidateIdentifier(SubscriberTable, nameof(SubscriberTable));
        PostgreSqlChannelSql.ValidateIdentifier(NotificationChannel, nameof(NotificationChannel));
        PostgreSqlChannelSql.ValidateNamePlan(this);

        EnsurePersistedTtl(MessageRetention, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(MessageRetention));
        EnsurePersistedTtl(DeliveryConfirmationTimeout, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(DeliveryConfirmationTimeout));
        if (MessageRetention <= DeliveryConfirmationTimeout)
            throw new InvalidOperationException(
                $"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(MessageRetention)} must exceed " +
                $"{nameof(DeliveryConfirmationTimeout)}: a message row pruned inside the confirmation window is " +
                "indistinguishable from an acknowledged one, so the response would be reported delivered and " +
                "lost-response recovery silently skipped.");
        EnsureTimerBacked(DeliveryConfirmationPollInterval, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(DeliveryConfirmationPollInterval));
        EnsureTimerBacked(ListenerPollInterval, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(ListenerPollInterval));
        EnsureTimerBacked(HistoryReconciliationInterval, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(HistoryReconciliationInterval));
        if (FullSweepInterval is { } fullSweepInterval)
            EnsureTimerBacked(fullSweepInterval, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(FullSweepInterval));
        EnsureTimerBacked(SubscriberHeartbeatInterval, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(SubscriberHeartbeatInterval));
        EnsurePersistedTtl(SubscriberHeartbeatTimeout, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(SubscriberHeartbeatTimeout));

        if (MaxRemoteStackTraceLength < 0)
            throw new InvalidOperationException($"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(MaxRemoteStackTraceLength)} must not be negative.");

        if (PendingMessageBatchSize <= 0)
            throw new InvalidOperationException($"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(PendingMessageBatchSize)} must be positive.");

        if (SubscriberHeartbeatInterval >= SubscriberHeartbeatTimeout)
            throw new InvalidOperationException(
                $"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(SubscriberHeartbeatInterval)} must be less than " +
                $"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(SubscriberHeartbeatTimeout)}.");

        if (PruneInterval < TimeSpan.Zero)
            throw new InvalidOperationException($"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(PruneInterval)} must not be negative.");

        if (PublishMaxAttempts <= 0)
            throw new InvalidOperationException($"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(PublishMaxAttempts)} must be positive.");

        EnsureTimerBacked(PublishRetryBaseDelay, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(PublishRetryBaseDelay));
        EnsureTimerBacked(PublishRetryMaxDelay, nameof(PostgreSqlAsyncResponseChannelOptions), nameof(PublishRetryMaxDelay));
        if (PublishRetryBaseDelay > PublishRetryMaxDelay)
            throw new InvalidOperationException(
                $"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{nameof(PublishRetryBaseDelay)} cannot exceed {nameof(PublishRetryMaxDelay)}.");
    }

}
