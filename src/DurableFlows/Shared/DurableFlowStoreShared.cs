using System.Data.Common;
using System.Diagnostics;
using System.Text;
using System.Transactions;
using Microsoft.Extensions.Logging;

namespace AsyncResponse.DurableFlows.Internal;

internal static class DurableFlowStoreShared
{
    /// <summary>
    /// Rows one prune statement deletes. Every relational store deletes in batches of this size:
    /// an unbatched DELETE over a large expired backlog holds row locks and bloats one transaction
    /// for the unlucky create that triggered the prune.
    /// </summary>
    public const int PruneBatchSize = 1000;

    /// <summary>
    /// The default <c>PruneBudget</c>. In two seconds a prune deletes tens of thousands of
    /// expired rows on an ordinary database. A single batch per five-minute interval would be
    /// about 3 rows per second, and the table of an instance that creates flows faster than that
    /// would grow without end.
    /// </summary>
    public static readonly TimeSpan DefaultPruneBudget = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Deletes expired rows, <see cref="PruneBatchSize"/> at a time, until a batch comes back
    /// short (none are left) or <paramref name="budget"/> is spent. The first batch always runs,
    /// so a zero budget means one batch.
    /// <para>
    /// A failed prune must not fail the create it rides on. It competes with the checkpoints of
    /// running flows and can end as the deadlock victim (SQL Server's 1205) or in a lock-wait
    /// timeout, which would fail <c>StartAsync</c> for a flow whose own row nothing stands in the
    /// way of. Nothing is lost by it but disk space until the next interval: loads filter on
    /// expiry.
    /// </para>
    /// <para>
    /// The outcome is never silent: deleted rows, a spent budget with rows remaining, and failures
    /// are counted on the <c>AsyncResponse</c> meter and logged when the store has a logger.
    /// </para>
    /// <para>
    /// A cancellation does propagate, as an <see cref="OperationCanceledException"/>. Some drivers
    /// report it as an exception of their own (SqlClient's "Operation cancelled by user"
    /// <c>SqlException</c>, ODP.NET's ORA-01013), so <paramref name="cancellationToken"/> decides.
    /// Taken for a failed prune, it would be logged as "the flow creation it rode on is
    /// unaffected" while that create is being cancelled.
    /// </para>
    /// </summary>
    /// <param name="pruneBatch">
    /// Deletes one batch and returns the rows it deleted. -2 - n says that it has deleted n and had to leave others behind a lock
    /// that covers more than them, a page's or the table's. It is worth another try then: SQL Server takes such locks itself,
    /// for a moment, where it clears deleted rows away. (-1 is what a driver answers that was given no count.)
    /// </param>
    /// <param name="budget">Wall-clock budget for batches after the first.</param>
    /// <param name="providerName">Metric/log tag for the store ("PostgreSQL", "SQL Server", …).</param>
    /// <param name="logger">The store's logger when DI supplied one.</param>
    /// <param name="cancellationToken">The token the batches run under — the create's own.</param>
    public static async Task PruneQuietlyAsync(Func<Task<int>> pruneBatch, TimeSpan budget, string providerName, ILogger? logger, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var deleted = 0L;
        var batches = 0;
        try
        {
            while (true)
            {
                var answer = await pruneBatch().ConfigureAwait(false);
                var metALock = answer < -1;
                var batchDeleted = metALock ? -2 - answer : answer;
                batches++;
                deleted += Math.Max(batchDeleted, 0);
                if (batchDeleted < PruneBatchSize && !metALock)
                    break;

                if (Stopwatch.GetElapsedTime(started) >= budget)
                {
                    AsyncResponseDiagnostics.RecordFlowStatePruneBudgetExhausted(providerName);

                    // SafeLog, here and in the catch below, because MEL passes on what a logging
                    // provider throws. From the catch it would fail the create that the prune rides
                    // on. From here, inside the try, it would count as a failed prune.
                    var advice = metALock
                        ? "another session holds a lock on their page or on the whole table. The next PruneInterval tries again; if this goes on, look for a long transaction or a report on the flow table."
                        : "the backlog is outgrowing the prune — raise PruneBudget or shorten PruneInterval.";
                    SafeLog.Try((Logger: logger, Provider: providerName, Deleted: deleted, Batches: batches, Budget: budget, Advice: advice), static state => state.Logger?.LogWarning(
                        "{Provider} durable-flow prune deleted {Deleted} expired rows in {Batches} batches and stopped at its {Budget} PruneBudget with expired rows remaining; {Advice}",
                        state.Provider, state.Deleted, state.Batches, state.Budget, state.Advice));
                    break;
                }
            }

            AsyncResponseDiagnostics.RecordFlowStatePruned(providerName, deleted);
        }
        catch (OperationCanceledException)
        {
            AsyncResponseDiagnostics.RecordFlowStatePruned(providerName, deleted);
            throw;
        }
        catch (Exception ex) when (cancellationToken.IsCancellationRequested)
        {
            AsyncResponseDiagnostics.RecordFlowStatePruned(providerName, deleted);
            throw new OperationCanceledException($"The {providerName} durable-flow prune was cancelled.", ex, cancellationToken);
        }
        catch (Exception ex)
        {
            // Opportunistic maintenance; the next interval retries — but never silently.
            AsyncResponseDiagnostics.RecordFlowStatePruned(providerName, deleted);
            AsyncResponseDiagnostics.RecordFlowStatePruneFailure(providerName);
            SafeLog.Try((Logger: logger, Error: ex, Provider: providerName, Deleted: deleted, Batches: batches), static state => state.Logger?.LogWarning(
                state.Error,
                "{Provider} durable-flow prune failed after deleting {Deleted} expired rows in {Batches} batches; the flow creation it rode on is unaffected and the next PruneInterval retries.",
                state.Provider, state.Deleted, state.Batches));
        }
    }

    /// <summary>A <c>PruneBudget</c> is a non-negative duration; zero means a single batch per interval.</summary>
    public static void ValidatePruneBudget(TimeSpan budget, string optionsName)
    {
        if (budget < TimeSpan.Zero)
            throw new InvalidOperationException($"{optionsName}.PruneBudget cannot be negative (zero limits each prune to one batch).");
    }

    /// <summary>
    /// Upper bound for TTL values handed to server-clock date arithmetic (~68 years). SQL Server's
    /// <c>DATEADD</c> takes <c>int</c> seconds, and MySQL/Oracle datetime types stop at year 9999,
    /// so an absurd <see cref="DurableFlowOptions.StateExpiry"/> (for example
    /// <see cref="TimeSpan.MaxValue"/>) would overflow inside the database. Clamping mirrors
    /// <see cref="AddSaturating(DateTime, TimeSpan)"/> on the client side: huge expiries saturate
    /// to "effectively never" instead of failing every write.
    /// </summary>
    private static readonly TimeSpan MaxServerClockTtl = TimeSpan.FromSeconds(int.MaxValue);

    public static void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        ValidateWrite(flowId, state, ttl);
        if (state.Revision != 0)
            throw new ArgumentException("A new flow ledger must start at revision zero.", nameof(state));
    }

    public static void ValidateUpdate(string flowId, FlowState state, long expectedRevision, TimeSpan ttl)
    {
        ValidateWrite(flowId, state, ttl);
        if (expectedRevision < 0)
            throw new ArgumentOutOfRangeException(nameof(expectedRevision), "The expected revision cannot be negative.");
        if (state.Revision != checked(expectedRevision + 1))
            throw new ArgumentException("The new flow-state revision must increment the expected revision by one.", nameof(state));
    }

    /// <summary>
    /// Argument preamble shared by every store's lease acquire/renew path. The stores pass their
    /// own parameters straight through, so the thrown <c>ParamName</c>s ("flowId", "leaseId",
    /// "leaseDuration") match the public <c>IFlowStateStore</c> signatures exactly.
    /// </summary>
    public static void ValidateLeaseArgs(string flowId, string leaseId, TimeSpan leaseDuration)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentException.ThrowIfNullOrWhiteSpace(leaseId);
        if (leaseDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(leaseDuration));
    }

    /// <summary>
    /// Shapes one persisted lease pair into the <see cref="IFlowStateStore.ObserveLeaseAsync"/>
    /// answer, identically in all nine stores. The pair is reported RAW: nothing here (or in the
    /// reads that feed it) compares the expiry with a clock, because the engine's liveness proof
    /// is that two observations differ, and an expired lease that nobody took over must keep
    /// reading as the same lease until someone acquires or releases it.
    /// <para>
    /// A <c>null</c> <paramref name="leaseId"/> — never leased, released, or no row at all — is
    /// <see cref="FlowLeaseObservation.Unheld"/>, never <c>null</c>: <c>null</c> is reserved for
    /// "this store cannot report leases".
    /// </para>
    /// <para>
    /// Every store persists the lease expiry as a UTC instant, but the drivers disagree about the
    /// <see cref="DateTimeKind"/> they hand back (zone-less SQL columns read as
    /// <see cref="DateTimeKind.Unspecified"/>; a legacy-timestamp Npgsql or a custom Cosmos
    /// serializer can produce <see cref="DateTimeKind.Local"/>). The observation always carries
    /// <see cref="DateTimeKind.Utc"/> with the ticks the store kept, so two renewals compare
    /// strictly increasing whichever driver read them.
    /// </para>
    /// </summary>
    public static FlowLeaseObservation LeaseObservation(string? leaseId, DateTime? leaseExpiresAt)
    {
        if (leaseId is null)
            return FlowLeaseObservation.Unheld;

        return new FlowLeaseObservation(leaseId, AsUtc(leaseExpiresAt));
    }

    /// <summary>
    /// A persisted UTC instant as the driver or serializer handed it back, stamped
    /// <see cref="DateTimeKind.Utc"/>: a <see cref="DateTimeKind.Local"/> value (local ticks) is
    /// converted, anything else keeps its ticks. <see cref="DateTime"/> comparison ignores the
    /// kind, so a value compared with <see cref="DateTime.UtcNow"/> must be normalized first.
    /// </summary>
    public static DateTime AsUtc(DateTime instant)
        => instant.Kind == DateTimeKind.Local ? instant.ToUniversalTime() : DateTime.SpecifyKind(instant, DateTimeKind.Utc);

    /// <inheritdoc cref="AsUtc(DateTime)"/>
    public static DateTime? AsUtc(DateTime? instant)
        => instant is { } value ? AsUtc(value) : null;

    /// <summary>
    /// The ledger has exactly ONE wire format: Core's <c>FlowStateJson</c> (source-generated
    /// metadata, nulls omitted on write, resolved through the <c>AsyncResponseJson</c> chain so
    /// <c>AsyncResponseJsonSerialization.RegisterResolver</c> — the documented trim/AOT seam —
    /// reaches every store). Serialize and Deserialize both delegate there, so a ledger written
    /// through any provider store always loads through any other, byte for byte.
    /// </summary>
    public static string Serialize(FlowState state) => FlowStateJson.Serialize(state);

    /// <summary>
    /// Serializes a ledger for a full-state write and enforces the store's <c>MaxStateBytes</c>
    /// budget. Without the guard an oversized ledger surfaces as the provider's opaque payload
    /// error (DynamoDB 400 KB item cap, Cosmos 2 MB, MongoDB 16 MB) which the executor retries
    /// into the dead-letter queue with no hint at the real cause. Throwing here keeps the same
    /// at-least-once semantics (run fails → retries → DLQ = operator alarm) but names the cause.
    /// </summary>
    /// <remarks>
    /// Also where the write's size is measured (<c>asyncresponse.flow_state.checkpoint.size</c>):
    /// this is the one place every store serializes a ledger it is about to write, and the whole
    /// ledger is what each write serializes. <see cref="PreflightBounded"/> is the same check for
    /// a caller that writes nothing.
    /// </remarks>
    /// <exception cref="FlowStateTooLargeException">The serialized state exceeds <paramref name="maxStateBytes"/>.</exception>
    public static string SerializeBounded(string flowId, FlowState state, long? maxStateBytes, string providerName)
        => SerializeBoundedCore(flowId, state, maxStateBytes, providerName, write: true);

    /// <summary>
    /// <see cref="SerializeBounded(string, FlowState, long?, string)"/> for
    /// <see cref="IFlowStateStore.ValidateCreate"/>: the same serialization and the same budget,
    /// but no write follows, so nothing is recorded as one.
    /// </summary>
    /// <exception cref="FlowStateTooLargeException">The serialized state exceeds <paramref name="maxStateBytes"/>.</exception>
    public static string PreflightBounded(string flowId, FlowState state, long? maxStateBytes, string providerName)
        => SerializeBoundedCore(flowId, state, maxStateBytes, providerName, write: false);

    private static string SerializeBoundedCore(string flowId, FlowState state, long? maxStateBytes, string providerName, bool write)
    {
        var json = Serialize(state);
        long size = Encoding.UTF8.GetByteCount(json);
        if (maxStateBytes is { } limit && size > limit)
            throw new FlowStateTooLargeException(flowId, size, limit, providerName);

        if (write)
        {
            // The ledger-growth warning judges the size the write really has, not an estimate of
            // it (see FlowStateSize): measured against the same cap, so it can fire before the cap.
            FlowStateSize.Record(state, size);
            if (AsyncResponseDiagnostics.FlowStateCheckpointsMeasured)
                AsyncResponseDiagnostics.RecordFlowStateCheckpoint(providerName, size);
        }

        return json;
    }

    /// <summary>
    /// Materializes a loaded ledger row.
    /// <para>
    /// The row is never executed as anything but what it consistently says it is: a revision
    /// inside the JSON that disagrees with the row's own revision column, or a ledger whose
    /// <c>FlowId</c> is not the key it was loaded under (a row copied or restored under the
    /// wrong key), is refused — the read-side mirror of the write-side key/identity validation
    /// in <see cref="ValidateCreate"/>.
    /// </para>
    /// <para>
    /// Refused means <see cref="FlowStateUnreadableException"/>, never <c>null</c>. On <c>null</c>
    /// the executor acknowledges the wake-up as that of a deleted flow, and the run behind the row
    /// would lose its only wake-up. Every built-in store reads the JSON and the revision from ONE
    /// row or document, so a disagreement between them is a ledger that is there but corrupt,
    /// hand-edited or restored wrongly. Unreadable JSON and an unknown schema version throw for
    /// the same reason (see the exception's remarks). The delivery then takes the transport's
    /// retry and dead-letter path, which is the operator's alarm.
    /// </para>
    /// </summary>
    /// <exception cref="FlowStateUnreadableException">The row is present but uninterpretable or inconsistent.</exception>
    public static FlowState? ReadState(string flowId, string stateJson, long revision)
    {
        var state = Deserialize(stateJson, flowId);
        if (state.Revision != revision)
        {
            throw new FlowStateUnreadableException(
                flowId,
                $"its stored revision is {revision} but the revision inside its JSON is {state.Revision}");
        }

        if (!string.Equals(state.FlowId, flowId, StringComparison.Ordinal))
            throw new FlowStateUnreadableException(flowId, "the flow id inside its JSON is not the id it is stored under");

        FlowStateSize.Record(state, stateJson);
        return state;
    }

    /// <summary>
    /// <paramref name="instant"/> + <paramref name="ttl"/>, saturating at
    /// <see cref="DateTime.MaxValue"/> instead of throwing: an absurd
    /// <see cref="DurableFlowOptions.StateExpiry"/> then means "effectively never expires" rather
    /// than failing every write with an <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    public static DateTime AddSaturating(DateTime instant, TimeSpan ttl)
        => ttl > DateTime.MaxValue - instant ? DateTime.MaxValue : instant + ttl;

    /// <inheritdoc cref="AddSaturating(DateTime, TimeSpan)"/>
    public static DateTimeOffset AddSaturating(DateTimeOffset instant, TimeSpan ttl)
        => ttl > DateTimeOffset.MaxValue - instant ? DateTimeOffset.MaxValue : instant + ttl;

    /// <summary>TTL clamped for server-clock date arithmetic; see <see cref="MaxServerClockTtl"/>.</summary>
    public static TimeSpan ServerClockTtl(TimeSpan ttl)
        => ttl > MaxServerClockTtl ? MaxServerClockTtl : ttl;

    /// <summary>Whole milliseconds of <see cref="ServerClockTtl"/>, for stores that bind the TTL as a number.</summary>
    public static long ServerClockTtlMilliseconds(TimeSpan ttl)
        => (long)ServerClockTtl(ttl).TotalMilliseconds;

    /// <inheritdoc cref="FlowStateJson.Deserialize"/>
    public static FlowState Deserialize(string json, string flowId) => FlowStateJson.Deserialize(json, flowId);

    /// <summary>
    /// Throttles opportunistic expired-state pruning: returns <c>true</c> at most once per
    /// <paramref name="interval"/> (a non-positive interval prunes on every operation, matching the
    /// channel packages). Loads already filter on expiry, so throttling never affects correctness.
    /// <para>
    /// <paramref name="lastStamp"/> holds a <see cref="Stopwatch.GetTimestamp"/> value. 0 means
    /// "never pruned", so the first call always prunes, however recently the machine booted (this
    /// clock counts from boot). It must not be wall-clock time: a backward step (a VM snapshot
    /// restore, an NTP correction) would leave the stamp ahead of the clock and suspend every
    /// prune of the process for the size of the step. A stamp that is ahead all the same counts as
    /// elapsed and is not waited out.
    /// </para>
    /// </summary>
    public static bool ShouldPrune(ref long lastStamp, TimeSpan interval)
    {
        if (interval <= TimeSpan.Zero)
            return true;

        // The stamp is read BEFORE the clock: a peer's stamp was taken before it was published,
        // so the clock read afterwards is never behind it, and a negative elapsed time can only
        // be a stamp this clock never produced.
        var last = Interlocked.Read(ref lastStamp);
        var now = Stopwatch.GetTimestamp();
        if (last != 0)
        {
            var elapsed = Stopwatch.GetElapsedTime(last, now);
            if (elapsed >= TimeSpan.Zero && elapsed < interval)
                return false;
        }

        return Interlocked.CompareExchange(ref lastStamp, now == 0 ? 1 : now, last) == last;
    }

    /// <summary>
    /// Advisory-lock key for schema DDL, derived exactly like the channel/transport packages
    /// (FNV-1a over <c>asyncresponse:ddl:{schemaName}</c>) so flow-store DDL serializes with any
    /// channel/transport DDL running against the same schema.
    /// </summary>
    public static long SchemaLockKey(string schemaName)
    {
        const ulong offset = 14695981039346656037UL;
        const ulong prime = 1099511628211UL;
        var hash = offset;
        foreach (var b in Encoding.UTF8.GetBytes(SchemaLockResource(schemaName)))
        {
            hash ^= b;
            hash *= prime;
        }

        return unchecked((long)hash);
    }

    /// <summary>SQL Server <c>sp_getapplock</c> resource name for schema DDL (shared with the channel/transport packages).</summary>
    public static string SchemaLockResource(string schemaName)
        => $"asyncresponse:ddl:{schemaName}";

    /// <summary>Connection-string guard shared by the stores that own their connections.</summary>
    public static void ValidateConnectionString(string? connectionString, string optionsTypeName)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException($"{optionsTypeName}.ConnectionString must be configured.");
    }

    /// <summary>
    /// Parses a connection string the way its client will. One that the client cannot parse fails every
    /// operation; found by the first of them, the job of the first start has been published by then.
    /// </summary>
    /// <remarks>The message carries what the client objects to, never the string itself, which holds the password.</remarks>
    public static T ParseConnectionString<T>(string connectionString, string optionsTypeName, string clientName, Func<string, T> parse)
    {
        try
        {
            return parse(connectionString);
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"{optionsTypeName}.ConnectionString is not a valid {clientName} connection string: {ex.Message}", ex);
        }
    }

    /// <summary><c>MaxStateBytes</c> guard shared by all nine stores (null disables the budget).</summary>
    public static void ValidateMaxStateBytes(long? maxStateBytes, string optionsTypeName)
    {
        if (maxStateBytes is <= 0)
            throw new InvalidOperationException($"{optionsTypeName}.MaxStateBytes must be positive when configured.");
    }

    /// <summary>
    /// The same for a provider with a limit of its own: a budget above that never refuses a ledger, and the one that
    /// counts would be named nowhere.
    /// </summary>
    /// <param name="maxStateBytes">The budget; <c>null</c> leaves the limit to the provider.</param>
    /// <param name="optionsTypeName">The options, for the message.</param>
    /// <param name="providerLimit">How much the provider takes, in bytes.</param>
    /// <param name="providerTakes">Ends the sentence "above the N bytes that …".</param>
    public static void ValidateMaxStateBytes(long? maxStateBytes, string optionsTypeName, long providerLimit, string providerTakes)
    {
        ValidateMaxStateBytes(maxStateBytes, optionsTypeName);
        if (maxStateBytes > providerLimit)
        {
            throw new InvalidOperationException(
                $"{optionsTypeName}.MaxStateBytes ({maxStateBytes}) is above the {providerLimit} bytes that {providerTakes}. " +
                "Lower it, or set it to null, which leaves the limit to the service.");
        }
    }

    /// <summary>
    /// Says that an option has no effect because the application has registered a client of its own. The ledgers are in
    /// another place than the option names then, and nothing else would tell.
    /// </summary>
    public static void WarnOptionIgnored(ILogger? logger, string option, string service)
        => SafeLog.Try((Logger: logger, Option: option, Service: service), static state => state.Logger?.LogWarning(
            "{Option} is set, but the application has registered its own {Service}, which is used instead.",
            state.Option, state.Service));

    /// <summary>
    /// A <c>LedgerSizeWarningBytes</c> the application set must sit below <c>MaxStateBytes</c> when
    /// both are set. The warning is the early signal of a growing ledger and the cap refuses the
    /// write: a threshold at or above the cap can never fire before the checkpoint that fails. A
    /// threshold left at its default is not refused — it is fitted under the cap instead (see
    /// <c>DurableFlowOptions.EffectiveLedgerSizeWarningBytes</c>).
    /// </summary>
    public static void ValidateLedgerWarningBelowCap(DurableFlowOptions options, long? maxStateBytes, string optionsTypeName)
    {
        if (options.LedgerSizeWarningBytesConfigured && options.LedgerSizeWarningBytes is { } warning && maxStateBytes is { } cap && warning >= cap)
        {
            throw new InvalidOperationException(
                $"{optionsTypeName}.LedgerSizeWarningBytes ({warning}) must be below {optionsTypeName}.MaxStateBytes ({cap}): " +
                "the ledger-growth warning could never fire before the cap refuses a checkpoint. Lower LedgerSizeWarningBytes, " +
                "leave it unset (its default is fitted under the cap), or set it to null to disable the warning.");
        }
    }

    /// <summary>
    /// Hides the caller's ambient <see cref="Transaction"/> from the rest of the calling method, its
    /// asynchronous calls included, until the result is disposed; <c>null</c> when there is none.
    /// <para>
    /// A ledger is the engine's own record, never part of a transaction the application has open around
    /// a flow call. Database clients enlist a connection in the ambient transaction when it OPENS, and
    /// from then on each side decides about the other's work. A statement of the store that fails there
    /// (a lost create race, a prune whose failure is swallowed) aborts the caller's transaction on
    /// PostgreSQL, which answers the COMMIT with a rollback that Npgsql reports to nobody. A caller that
    /// rolls back takes away the table the store has just created and latched. Oracle's DDL commits the
    /// caller's open work. And the locks of a mere load stay until the scope ends, in front of the run's
    /// own checkpoints.
    /// </para>
    /// <para>
    /// Hold it in a <c>using</c> of the method that opens the connection: what is hidden is tied to that
    /// method's execution context. The caller's own view never changes, not even that of a scope without
    /// async flow, which is current on the caller's thread only.
    /// </para>
    /// </summary>
    public static TransactionScope? LeaveAmbientTransaction()
    {
        bool ambient;
        try
        {
            ambient = Transaction.Current is not null;
        }
        catch (InvalidOperationException)
        {
            // The caller's scope is complete but not disposed yet, a state in which reading Current
            // throws. It is still the caller's scope.
            ambient = true;
        }

        return ambient
            ? new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled)
            : null;
    }

    /// <summary>
    /// Opens a fresh provider connection outside the caller's transaction (see
    /// <see cref="LeaveAmbientTransaction"/>), disposing it when open fails — an ADO.NET connection
    /// that failed to open still holds its allocation until disposed, and the caller never
    /// receives it.
    /// </summary>
    public static async Task<TConnection> OpenConnectionAsync<TConnection>(
        string? connectionString,
        CancellationToken cancellationToken)
        where TConnection : DbConnection, new()
    {
        using var outside = LeaveAmbientTransaction();
        var connection = new TConnection { ConnectionString = connectionString };
        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Whether a stored ledger is the very checkpoint a call has sent, for a call that cannot tell from its
    /// own answer: a retrying client sent it twice and the second copy matched no row, or no answer came.
    /// The JSON carries the revision and the time stamp of its own write, so an equal one is that write. The
    /// lease has to be the caller's still: once another worker holds it, that worker runs the flow on from
    /// this checkpoint.
    /// </summary>
    public static bool IsThisCheckpoint(string storedJson, long storedRevision, string? storedLeaseId, string stateJson, long revision, string? leaseId)
        => storedRevision == revision
            && (leaseId is null || string.Equals(storedLeaseId, leaseId, StringComparison.Ordinal))
            && string.Equals(storedJson, stateJson, StringComparison.Ordinal);

    /// <summary>
    /// Runs <paramref name="operation"/>, and runs it again when the server says that it has rolled it back: a
    /// serialization failure, a deadlock. Nothing of it was applied, so it may simply be repeated, a few times.
    /// Reported as failed, a checkpoint ends its execution, and the step it was to record runs again.
    /// </summary>
    /// <param name="operation">One operation, its connection included. Whatever it sends has to be repeatable once the last statement was rolled back.</param>
    /// <param name="wasRolledBack">Whether an exception is the server's word that nothing was applied. A connection that broke is not (but see <see cref="CallProgress"/>).</param>
    /// <param name="cancellationToken">The caller's token.</param>
    public static Task<T> RepeatRolledBackAsync<T>(Func<CancellationToken, Task<T>> operation, Func<Exception, bool> wasRolledBack, CancellationToken cancellationToken)
        => AsyncResponseRetry.ExecuteAsync(
            operation,
            wasRolledBack,
            maxAttempts: 5,
            baseDelay: TimeSpan.FromMilliseconds(10),
            maxDelay: TimeSpan.FromMilliseconds(200),
            cancellationToken);

    /// <summary>
    /// How far a call has come whose connection fails, for the decision whether it may start over. It may as long as the
    /// connection was not open yet, because nothing has been sent by then; a call that <paramref name="mayRunTwice"/> also
    /// after that.
    /// <para>
    /// Only for a moment. A proxy or a load balancer that accepts a connection and closes it again does so at once, and so
    /// does a server that is just starting. What has taken longer has run into a time limit, and an outage is for the
    /// caller to wait out.
    /// </para>
    /// </summary>
    public sealed class CallProgress(bool mayRunTwice, TimeProvider clock)
    {
        /// <summary>How long after its beginning a call may start over.</summary>
        internal static readonly TimeSpan Moment = TimeSpan.FromSeconds(5);

        private readonly long _startedAt = clock.GetTimestamp();

        /// <summary>Whether the connection of the current attempt is open.</summary>
        public bool IsOpen { private get; set; }

        /// <summary>Whether the call may start over when its connection has failed now.</summary>
        public bool MayStartOver => (mayRunTwice || !IsOpen) && clock.GetElapsedTime(_startedAt) < Moment;
    }

    /// <summary>
    /// Whether <paramref name="flowId"/> ends in a space, for the servers that do not see one there: SQL Server and
    /// MySQL compare "run " and "run" as equal, under a binary collation as well. No ledger can exist under such an
    /// id, since the engine starts none. Asked for it, the server would answer with the other run, or delete it.
    /// </summary>
    public static bool EndsInIgnoredSpace(string flowId) => flowId is [.., ' '];

    /// <summary>Refuses a ledger under an id that <see cref="EndsInIgnoredSpace"/>: it could never be found again.</summary>
    public static void RefuseIgnoredSpace(string flowId, string providerName)
    {
        if (EndsInIgnoredSpace(flowId))
            throw new ArgumentException($"A flow id cannot end in a space on {providerName}, which does not see one there: the id would be that of the run without it.", nameof(flowId));
    }

    /// <summary>A flow id as it may appear in a message: whoever starts or looks up a run chooses it.</summary>
    public static string Quoted(string flowId) => $"'{DiagnosticText.EscapedExcerpt(flowId, DurableFlowOptions.MaxFlowIdLength)}'";

    /// <summary>
    /// The host-start half of a relational store's table check (see
    /// <see cref="IFlowStateStoreStartupProbe"/>): runs <paramref name="check"/>, which reads the
    /// catalog and runs no DDL, and lets only the store's own refusal of what it found through. If
    /// only the first operation refused a wrong table, every flow start would return an id for a job
    /// that can only end in the dead-letter queue.
    /// <para>
    /// A server that cannot be asked keeps no host from starting. <paramref name="limit"/> bounds the
    /// WAIT, and the check runs on a thread of its own: some clients resolve a name, connect or wait
    /// for a locked file synchronously, and one that ignores its token is left behind at the limit.
    /// </para>
    /// </summary>
    public static async Task CheckTableAtHostStartAsync(
        Func<CancellationToken, Task> check,
        TimeSpan limit,
        string providerName,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            await BoundedCall.RunAsync(
                token => Task.Run(() => check(token), CancellationToken.None),
                limit,
                $"The {providerName} durable-flow store's table check at host start",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!IsTableRefusal(ex, providerName))
        {
            // A cancelled start is a cancellation, whatever the client made of the token.
            cancellationToken.ThrowIfCancellationRequested();
            SafeLog.Try((Logger: logger, Error: ex, Provider: providerName), static state => state.Logger?.LogWarning(
                state.Error,
                "The {Provider} durable-flow store could not check its table while the host started; the table is checked by the store's first operation instead.",
                state.Provider));
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is a store's refusal of the table it found, not a failure to
    /// look at it. The type does not tell: SqlClient throws an <see cref="InvalidOperationException"/>
    /// for an exhausted pool, and every client for a connection that broke between two commands. The
    /// refusals, the source-linked verifiers' included, all name the component they speak for first.
    /// </summary>
    internal static bool IsTableRefusal(Exception exception, string providerName)
        => exception is InvalidOperationException
            && exception.Message.StartsWith($"The {providerName} durable-flow ", StringComparison.Ordinal);

    public static void ValidateIdentifier(string? value, string optionName, string providerName, int identifierCap = 0)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new InvalidOperationException($"{optionName} must be configured.");

        if (!(char.IsAsciiLetter(value[0]) || value[0] == '_'))
            throw new InvalidOperationException($"{optionName} '{value}' must be a simple {providerName} identifier (letters, digits, and underscores; not starting with a digit).");

        foreach (var c in value)
        {
            if (!(char.IsAsciiLetterOrDigit(c) || c == '_'))
                throw new InvalidOperationException($"{optionName} '{value}' must be a simple {providerName} identifier (letters, digits, and underscores; not starting with a digit).");
        }

        if (identifierCap > 0 && value.Length > identifierCap)
            throw new InvalidOperationException(
                $"{optionName} '{value}' is {value.Length} characters; {providerName} identifiers are limited to {identifierCap}.");
    }

    /// <summary>
    /// Derived object name with suffix space RESERVED before the provider's identifier cap:
    /// truncating the whole "{table}{suffix}" lets a maximum-length table name derive its own
    /// name — on providers where indexes share the table namespace the DDL is then silently
    /// skipped, on the rest it fails outright.
    /// <para>
    /// Kept in step with <c>AsyncResponse.Internal.RelationalNamePlan.DerivedName</c>, which is
    /// the same rule for the channel and transport packages. The two cannot be one method: this
    /// file is source-linked into all nine flow stores, and RelationalNamePlan is linked only
    /// into the four relational channel/transport packages that need a name plan.
    /// </para>
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="suffix"/> leaves no room for a stem inside <paramref name="identifierCap"/>.
    /// Guarded explicitly: the slice below would otherwise take a negative length and fail schema
    /// creation with a bare index-out-of-range naming neither the suffix nor the cap.
    /// </exception>
    public static string DerivedName(string tableName, string suffix, int identifierCap)
    {
        if (identifierCap <= 0 || tableName.Length + suffix.Length <= identifierCap)
            return tableName + suffix;

        if (suffix.Length >= identifierCap)
        {
            throw new ArgumentOutOfRangeException(
                nameof(suffix),
                $"The derived-name suffix '{suffix}' is {suffix.Length} characters, which leaves no room for a table stem inside " +
                $"the {identifierCap}-character identifier limit. Shorten the suffix.");
        }

        return tableName[..(identifierCap - suffix.Length)] + suffix;
    }

    private static void ValidateWrite(string flowId, FlowState state, TimeSpan ttl)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentNullException.ThrowIfNull(state);
        if (!string.Equals(state.FlowId, flowId, StringComparison.Ordinal))
            throw new ArgumentException("The flow state id must match the store key.", nameof(state));
        if (state.SchemaVersion != FlowStateSchema.Current)
            throw new ArgumentException("The flow state must use the current schema version.", nameof(state));
        if (ttl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(ttl), "TTL must be greater than zero.");
    }
}
