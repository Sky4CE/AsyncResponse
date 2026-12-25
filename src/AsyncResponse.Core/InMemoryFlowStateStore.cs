using System.Collections.Concurrent;

namespace AsyncResponse;

/// <summary>Atomic process-local flow-state store for development, tests, and single-process apps.</summary>
internal sealed class InMemoryFlowStateStore : IFlowStateStore
{
    // Saturating expiry and lease stamps: the ttl and lease duration arrive from callers as well as
    // options, and the external stores deliberately saturate the same arithmetic — a raw Add would
    // throw ArgumentOutOfRangeException on large values where every other store clamps.
    private static DateTime Expiry(DateTime now, TimeSpan ttl) => FlowStateRetention.AddSaturating(now, ttl);

    /// <summary>
    /// How often <see cref="TryCreateAsync"/> sweeps expired entries whose ids are never touched
    /// again. An expired entry is otherwise dropped only on access to the SAME id (a load or a
    /// replacement), which a completed run normally never gets: a long-lived process minting unique
    /// flow ids would retain every expired ledger (inputs, memoized results, value bags) for its
    /// lifetime, hidden from reads but never freed. On the engine's clock, like every other stamp
    /// here: a virtual clock that never advances never sweeps, and nothing has expired under it
    /// either.
    /// </summary>
    internal static readonly TimeSpan SweepInterval = TimeSpan.FromMinutes(1);

    private readonly ConcurrentDictionary<string, Entry> _entries = new(StringComparer.Ordinal);

    // The leases that ExpireAllLeases has broken. Their holders count as crashed, and must not take them again.
    private readonly ConcurrentDictionary<string, bool> _broken = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;
    private long _nextSweepTicks;

    /// <summary>Creates the store; expiry and lease stamps come from the engine's clock.</summary>
    public InMemoryFlowStateStore(TimeProvider? timeProvider = null)
        => _timeProvider = timeProvider ?? TimeProvider.System;

    /// <summary>
    /// Serialized-ledger budget in UTF-8 bytes, enforced like the provider stores' <c>MaxStateBytes</c>
    /// (<see cref="FlowStateTooLargeException"/> from <see cref="ValidateCreate"/> and every write);
    /// <c>null</c> (the default) is unlimited. Set by the test harness
    /// (<c>AsyncResponseTestHarnessOptions.MaxStateBytes</c>) so a ledger that DynamoDB, Cosmos DB
    /// or MongoDB would refuse fails the test that grows it instead of passing it.
    /// </summary>
    internal long? MaxStateBytes { get; init; }

    /// <summary>The provider name <see cref="FlowStateTooLargeException"/> and the checkpoint-size metric carry.</summary>
    private const string ProviderName = "InMemory";

    /// <summary>
    /// Refuses an initial state over <see cref="MaxStateBytes"/> before the start publishes its job,
    /// as the provider stores do; a no-op while the budget is unlimited.
    /// </summary>
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        if (MaxStateBytes is not { } limit)
            return;

        ValidateWrite(flowId, state, ttl);
        var size = System.Text.Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(state));
        if (size > limit)
            throw new FlowStateTooLargeException(flowId, size, limit, ProviderName);
    }

    public Task<bool> TryCreateAsync(
        string flowId,
        FlowState state,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        ValidateWrite(flowId, state, ttl);
        cancellationToken.ThrowIfCancellationRequested();
        if (state.Revision != 0)
            throw new ArgumentException("A new flow ledger must start at revision zero.", nameof(state));

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        SweepExpired(now);
        var created = CreateEntry(flowId, state, Expiry(now, ttl));
        while (true)
        {
            if (_entries.TryAdd(flowId, created))
                return Task.FromResult(true);

            if (!_entries.TryGetValue(flowId, out var existing))
                continue;

            if (existing.ExpiresAtUtc > now)
                return Task.FromResult(false);

            if (_entries.TryUpdate(flowId, created, existing))
                return Task.FromResult(true);
        }
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        cancellationToken.ThrowIfCancellationRequested();

        while (_entries.TryGetValue(flowId, out var entry))
        {
            if (entry.ExpiresAtUtc <= _timeProvider.GetUtcNow().UtcDateTime)
            {
                _entries.TryRemove(KeyValuePair.Create(flowId, entry));
                continue;
            }

            // Unreadable JSON, an unknown schema version, and an entry whose JSON disagrees with
            // its own revision or key all throw out of here rather than masquerading as a deleted
            // flow: the entry is present, so acknowledging its wake-up as "gone" would strand the
            // run. Same contract as the durable stores — see DurableFlowStoreShared.ReadState.
            var state = FlowStateJson.Deserialize(entry.StateJson, flowId);
            if (state.Revision != entry.Revision)
            {
                throw new FlowStateUnreadableException(
                    flowId,
                    $"its stored revision is {entry.Revision} but the revision inside its JSON is {state.Revision}");
            }

            if (!string.Equals(state.FlowId, flowId, StringComparison.Ordinal))
                throw new FlowStateUnreadableException(flowId, "the flow id inside its JSON is not the id it is stored under");

            FlowStateSize.Record(state, entry.StateJson);
            return Task.FromResult<FlowState?>(state);
        }

        return Task.FromResult<FlowState?>(null);
    }

    public Task<bool> TryUpdateAsync(
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default)
    {
        ValidateWrite(flowId, state, ttl);
        cancellationToken.ThrowIfCancellationRequested();
        if (expectedRevision < 0)
            throw new ArgumentOutOfRangeException(nameof(expectedRevision), "Expected revision cannot be negative.");
        if (state.Revision != checked(expectedRevision + 1))
            throw new ArgumentException("The new flow-state revision must increment the expected revision by one.", nameof(state));

        while (_entries.TryGetValue(flowId, out var current))
        {
            var now = _timeProvider.GetUtcNow().UtcDateTime;
            if (current.ExpiresAtUtc <= now || current.Revision != expectedRevision)
                return Task.FromResult(false);
            if (leaseId is not null
                && (!string.Equals(current.LeaseId, leaseId, StringComparison.Ordinal)
                    || current.LeaseExpiresAtUtc <= now))
                return Task.FromResult(false);

            var updated = CreateEntry(
                flowId,
                state,
                Expiry(now, ttl),
                current.LeaseId,
                current.LeaseExpiresAtUtc);
            if (_entries.TryUpdate(flowId, updated, current))
                return Task.FromResult(true);
        }

        return Task.FromResult(false);
    }

    public Task<bool> TryAcquireLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
        => TryChangeLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
        => TryChangeLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public Task ReleaseLeaseAsync(
        string flowId,
        string leaseId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentException.ThrowIfNullOrWhiteSpace(leaseId);
        cancellationToken.ThrowIfCancellationRequested();

        while (_entries.TryGetValue(flowId, out var current))
        {
            if (!string.Equals(current.LeaseId, leaseId, StringComparison.Ordinal))
                break;

            if (_entries.TryUpdate(flowId, current with { LeaseId = null, LeaseExpiresAtUtc = null }, current))
                break;
        }

        return Task.CompletedTask;
    }

    public Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        cancellationToken.ThrowIfCancellationRequested();

        // Raw, like every other store: an expired lease is reported as persisted. Whether it has
        // lapsed is TryAcquireLeaseAsync's call, on this store's clock.
        return Task.FromResult<FlowLeaseObservation?>(
            _entries.TryGetValue(flowId, out var current) && current.LeaseId is not null
                ? new FlowLeaseObservation(current.LeaseId, current.LeaseExpiresAtUtc)
                : FlowLeaseObservation.Unheld);
    }

    /// <summary>
    /// Breaks every held execution lease — the test harness's crash semantics for a simulated
    /// restart. A crashed process goes silent and its leases expire; a simulated restart shares
    /// the virtual clock with the "crashed" incarnation, whose parked executions would otherwise
    /// keep renewing against this shared store forever and the new incarnation could never take
    /// their flows over. Breaking the lease makes the zombie's next renewal fail (its lease loop
    /// marks itself lost and stops) and lets the new incarnation acquire immediately. One that only waits would ask for its
    /// lease again, under the same id; that is refused as well.
    /// </summary>
    internal void ExpireAllLeases()
    {
        foreach (var flowId in _entries.Keys)
        {
            // CAS loop: a zombie renewal can swap the entry between the read and the update, and
            // TryUpdate compares against the snapshot — a silently lost break would recreate the
            // exact "executing on another live worker" hang this method exists to eliminate.
            // Retry until no lease is observed; once cleared, the zombie's next renewal fails
            // (its lease id no longer matches) and its loop stops, so this converges.
            while (_entries.TryGetValue(flowId, out var entry) && entry.LeaseId is { } leaseId)
            {
                _broken[leaseId] = true;
                if (_entries.TryUpdate(flowId, entry with { LeaseId = null, LeaseExpiresAtUtc = null }, entry))
                    break;
            }
        }
    }

    public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_entries.TryRemove(flowId, out _));
    }

    /// <summary>
    /// Removes every entry expired at <paramref name="now"/>, at most once per
    /// <see cref="SweepInterval"/>; one sweeper at a time (the interval stamp is claimed by
    /// compare-exchange). Removal is conditional on the observed entry, so a concurrent
    /// update/create that swapped the entry in between keeps its (unexpired) replacement.
    /// </summary>
    private void SweepExpired(DateTime now)
    {
        var due = Interlocked.Read(ref _nextSweepTicks);
        if (now.Ticks < due)
            return;

        var next = Expiry(now, SweepInterval).Ticks;
        if (Interlocked.CompareExchange(ref _nextSweepTicks, next, due) != due)
            return;

        foreach (var pair in _entries)
        {
            if (pair.Value.ExpiresAtUtc <= now)
                _entries.TryRemove(pair);
        }
    }

    private Task<bool> TryChangeLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        bool acquire,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        ArgumentException.ThrowIfNullOrWhiteSpace(leaseId);
        if (leaseDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), "Lease duration must be greater than zero.");
        cancellationToken.ThrowIfCancellationRequested();
        if (_broken.ContainsKey(leaseId))
            return Task.FromResult(false);

        while (_entries.TryGetValue(flowId, out var current))
        {
            var now = _timeProvider.GetUtcNow().UtcDateTime;
            if (current.ExpiresAtUtc <= now)
                return Task.FromResult(false);

            var ownsLease = string.Equals(current.LeaseId, leaseId, StringComparison.Ordinal);
            if (acquire ? current.LeaseId is not null && current.LeaseExpiresAtUtc > now && !ownsLease : !ownsLease || current.LeaseExpiresAtUtc <= now)
                return Task.FromResult(false);

            var updated = current with
            {
                LeaseId = leaseId,
                LeaseExpiresAtUtc = Expiry(now, leaseDuration)
            };
            if (_entries.TryUpdate(flowId, updated, current))
                return Task.FromResult(true);
        }

        return Task.FromResult(false);
    }

    private Entry CreateEntry(
        string flowId,
        FlowState state,
        DateTime expiresAtUtc,
        string? leaseId = null,
        DateTime? leaseExpiresAtUtc = null)
    {
        var stateJson = FlowStateJson.Serialize(state);

        // The same measurements the durable stores record (DurableFlowStoreShared.SerializeBounded),
        // so a workload's checkpoint sizes — and the ledger-growth warning — read the same off a
        // test or a development host. The budget is judged first and refuses the write the same
        // way, before anything is recorded or stored.
        long size = System.Text.Encoding.UTF8.GetByteCount(stateJson);
        if (MaxStateBytes is { } limit && size > limit)
            throw new FlowStateTooLargeException(flowId, size, limit, ProviderName);

        FlowStateSize.Record(state, size);
        if (AsyncResponseDiagnostics.FlowStateCheckpointsMeasured)
            AsyncResponseDiagnostics.RecordFlowStateCheckpoint(ProviderName, size);

        return new(stateJson, state.Revision, expiresAtUtc, leaseId, leaseExpiresAtUtc);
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

    private sealed record Entry(
        string StateJson,
        long Revision,
        DateTime ExpiresAtUtc,
        string? LeaseId = null,
        DateTime? LeaseExpiresAtUtc = null);
}
