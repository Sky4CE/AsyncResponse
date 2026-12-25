using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse.Channels.NATS;

/// <summary>
/// NATS JetStream Key-Value implementation of <see cref="IRecoveryStateStore"/> and
/// <see cref="IRecoveryStateScanner"/>.
/// <para>
/// NATS KV applies a single <c>MaxAge</c> per bucket rather than a TTL per key, so each stored
/// registration carries its own absolute expiry (<see cref="StoredRecoveryState.StateExpiries"/>):
/// reads and scans treat a registration past its stamp as absent — a fresh sibling registration
/// under the same correlation id never extends it — and a fully expired key is deleted
/// best-effort, while the bucket's <c>MaxAge</c> acts as a garbage-collection ceiling for orphans.
/// </para>
/// </summary>
internal sealed class NatsRecoveryStateStore : IRecoveryStateStore, IRecoveryStateScanner, IRecoveryStateBatchDeletion
{
    private readonly INatsKvStore _store;
    private readonly ILogger<NatsRecoveryStateStore> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly int _maxRegistrationsPerCorrelationId;
    private readonly int _maxScanEntries;

    /// <summary>
    /// The longest a publish waits for this store, to look registrations up or to remove the ones
    /// whose callbacks ran. NATS.Net has no limit of its own while it is reconnecting. Longer than
    /// the requests one such call can make, each of which the client gives up on by itself.
    /// </summary>
    internal static readonly TimeSpan PublishPathLimit = TimeSpan.FromSeconds(30);

    /// <summary>Creates a NATS JetStream Key-Value recovery state store.</summary>
    public NatsRecoveryStateStore(
        INatsKvStore store,
        IOptions<NatsAsyncResponseChannelOptions> options,
        ILogger<NatsRecoveryStateStore> logger,
        TimeProvider? timeProvider = null,
        IOptions<AsyncResponseOptions>? engineOptions = null)
    {
        options.Value.Validate();
        _store = store;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maxRegistrationsPerCorrelationId = options.Value.MaxRecoveryRegistrationsPerCorrelationId;
        _maxScanEntries = (engineOptions?.Value.Watchdog ?? new AsyncResponseWatchdogOptions()).MaxScanEntries;
    }

    /// <inheritdoc />
    public async Task SaveAsync(
        string correlationId,
        RecoveryState state,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        ArgumentNullException.ThrowIfNull(state);
        if (ttl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(ttl), "TTL must be greater than zero.");
        if (!string.Equals(state.CorrelationId, correlationId, StringComparison.Ordinal))
            throw new ArgumentException("The recovery-state correlation id must match the store key.", nameof(state));
        if (state.SchemaVersion != RecoveryStateSchema.Current)
            throw new ArgumentException("The recovery state must use the current schema version.", nameof(state));

        cancellationToken.ThrowIfCancellationRequested();
        if (state.RegistrationId == Guid.Empty)
            state.RegistrationId = Guid.NewGuid();

        var key = NatsSubjectSchema.RecoveryKey(correlationId);

        // Revision-conditioned read-modify-write: two waiters registering the same correlation id
        // concurrently must both survive. A loser pauses before it tries again (see
        // RecoveryStateContention): retried at once, the losers of a burst would collide again and all
        // but a handful give up.
        for (var attempt = 0; attempt < RecoveryStateContention.MaxAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Nearly every wait has a correlation id of its own, and then one conditional create is all it
            // takes. So the first attempt reads nothing. When it fails, the id has registrations already, which
            // is no contention yet, and the next one follows at once.
            NatsKvEntry? entry = null;
            if (attempt > 0)
            {
                if (attempt > 1)
                    await RecoveryStateContention.PauseAsync(attempt - 1, cancellationToken).ConfigureAwait(false);
                entry = await _store.GetAsync(key, cancellationToken).ConfigureAwait(false);
            }

            var stored = entry is { } existing ? TryDeserialize(existing.Value, key) : null;

            // The rewrite path must refuse, not overwrite: an unparseable envelope deserializing to "no
            // entries" would make this save commit just the new registration over a blob whose
            // registrations it could not even ENUMERATE, destroying every armed callback it held.
            // "Unreadable" is not "missing", here as in GetAllAsync.
            if (entry is not null && stored is null)
                throw new RecoveryStateUnreadableException(correlationId, 1);

            if (stored is not null && IsExpired(stored))
                stored = null;

            var now = _timeProvider.GetUtcNow();
            List<(RecoveryState? State, DateTimeOffset ExpiresAtUtc)> entries = stored is not null ? EntriesFrom(stored) : [];
            // Deliberately NOT pruned by readability: a registration this build cannot INTERPRET (a
            // newer schema version written by a host mid-rolling-upgrade) must be carried through
            // untouched, whatever it holds (see UnknownRegistrationMembers). An envelope rewritten from
            // the readable subset would silently delete that sibling: "unreadable" read as "missing",
            // which GetAllAsync refuses too.
            //
            // Per-registration expiry, though, IS pruned: a sibling keeps its OWN stamp rather than
            // inheriting this save's fresh TTL. Re-stamped with every save, a dead waiter's
            // registration would stay recoverable for as long as anything else registers under the
            // correlation id, and its stale callback would fire into a flow that lapsed days earlier.
            // An entry past its own stamp is dropped exactly like a relational store's per-row
            // expires_at drops it.
            entries.RemoveAll(existingEntry => existingEntry.ExpiresAtUtc <= now);
            entries.RemoveAll(existingEntry => existingEntry.State is { } existingState && existingState.RegistrationId == state.RegistrationId);

            // Every registration under the id lives in this one value, which each save reads,
            // parses and rewrites whole: N waiters cost 1 + 2 + … + N serialized registrations,
            // and every rewrite nears the server's value-size limit. A re-save of the same
            // registration was removed above, so it never counts against the bound.
            if (entries.Count >= _maxRegistrationsPerCorrelationId)
                throw RecoveryRegistrationLimit.Exceeded(correlationId, entries.Count, nameof(NatsAsyncResponseChannelOptions));

            entries.Add((state, now + ttl));
            var json = SerializeStates(entries, stored?.UnknownMembers);

            var written = entry is { } current
                ? await _store.TryUpdateAsync(key, json, current.Revision, cancellationToken).ConfigureAwait(false)
                : await _store.TryCreateAsync(key, json, cancellationToken).ConfigureAwait(false);
            if (written)
                return;
        }

        throw new InvalidOperationException(
            $"Recovery-state save for correlationId '{correlationId}' could not commit after {RecoveryStateContention.MaxAttempts} optimistic attempts.");
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        cancellationToken.ThrowIfCancellationRequested();

        try
        {
            return await BoundedCall.RunAsync(
                token => FindAllAsync(correlationId, token),
                PublishPathLimit,
                "Looking up the recovery registrations in NATS",
                cancellationToken,
                _timeProvider).ConfigureAwait(false);
        }
        // Marked for the ingress, like a failed read (see LoadStoredAsync).
        catch (TimeoutException ex) when (ChannelOutage.Mark(ex))
        {
            throw; // never reached: the filter marks and passes
        }
    }

    /// <summary>
    /// The registrations of <paramref name="correlationId"/>. "None" is the answer that lets the
    /// transport acknowledge the response, so it has to come from a leader that still leads: one that
    /// was cut off from its peers and replaced does not know what they have stored since.
    /// </summary>
    private async Task<IReadOnlyList<RecoveryState>> FindAllAsync(string correlationId, CancellationToken cancellationToken)
    {
        var states = await ReadAllAsync(correlationId, cancellationToken).ConfigureAwait(false);
        if (states.Count > 0)
            return states;

        NatsBucketLeader leader;
        try
        {
            leader = await _store.CheckLeaderAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ChannelOutage.Mark(ex))
        {
            throw; // never reached: the filter marks and passes
        }

        return leader switch
        {
            NatsBucketLeader.Unreplicated => states,
            // Read once more: the leader may have changed between the two answers, and the first one
            // may have been the old leader's.
            NatsBucketLeader.Confirmed => await ReadAllAsync(correlationId, cancellationToken).ConfigureAwait(false),
            _ => throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                "The NATS recovery bucket has no registration for it, but the server that says so has lost touch with most of the bucket's replicas. " +
                "They may have elected another leader, with registrations this one does not know."))
        };
    }

    private async Task<IReadOnlyList<RecoveryState>> ReadAllAsync(string correlationId, CancellationToken cancellationToken)
    {
        var key = NatsSubjectSchema.RecoveryKey(correlationId);
        var loaded = await LoadStoredAsync(key, scanLog: null, cancellationToken).ConfigureAwait(false);

        // The ENVELOPE itself is unreadable — a truncated or corrupt value, or a shape a newer
        // build wrote whose JSON this one cannot parse at all (so the per-registration schema check
        // below never gets to classify it). That is the same "unreadable is not missing" case the
        // per-registration branch guards, one level up: returning [] here would read as "no
        // recovery callback was ever armed" and the dispatcher would acknowledge the terminal
        // response, consuming it for a callback that never ran. Refuse so redelivery can reach a
        // build that can read it.
        if (loaded.Unreadable)
            throw new RecoveryStateUnreadableException(correlationId, 1);

        if (loaded.Stored is not { } stored)
            return [];

        var found = (Stored: stored, loaded.Revision);

        if (IsExpired(found.Stored))
        {
            // Past its logical expiry but still physically present (bucket MaxAge has not collected it
            // yet): treat as gone and remove it best-effort so it never resurfaces.
            await TryDeleteSilentlyAsync(key, found.Revision, cancellationToken).ConfigureAwait(false);
            return [];
        }

        var now = _timeProvider.GetUtcNow();
        var entries = EntriesFrom(found.Stored);
        var states = new List<RecoveryState>(entries.Count);
        var unreadable = 0;
        foreach (var (state, expiresAtUtc) in entries)
        {
            // A registration past its own stamp is absence (the relational stores' per-row
            // expires_at), even while a fresher sibling keeps the shared key alive.
            if (expiresAtUtc <= now)
                continue;

            if (!IsStateReadable(state, key, correlationId, ref unreadable))
                continue;

            states.Add(state!);
        }

        // A live registration this build cannot INTERPRET refuses the whole lookup, readable siblings
        // or not. An empty list reads as "no recovery callback was ever armed" and the readable rest as
        // "these are all of them": either way the dispatcher would consume the response and the
        // transport acknowledge it while the unreadable registration stays armed with no payload left
        // to deliver. Refused before any callback runs, redelivery or dead-lettering keeps the payload
        // for a build or an operator that can resolve it (see RecoveryStateUnreadableException). A row
        // rejected for carrying ANOTHER correlation id does not count: it is readable and simply
        // belongs elsewhere, so for the id actually asked about it is absence, not corruption.
        if (unreadable > 0)
            throw new RecoveryStateUnreadableException(correlationId, unreadable);

        return states;
    }

    /// <inheritdoc />
    public async Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        if (registrationId == Guid.Empty)
            throw new ArgumentException("Registration id cannot be empty.", nameof(registrationId));
        cancellationToken.ThrowIfCancellationRequested();

        var removed = await RemoveRegistrationsAsync(correlationId, candidate => candidate == registrationId, cancellationToken).ConfigureAwait(false);
        if (removed is not null)
            return removed > 0;

        SafeLog.Try(() => _logger.LogWarning(
            "Recovery-state delete for correlationId {CorrelationId} registration {RegistrationId} exhausted {Attempts} optimistic attempts; leaving the registration for expiry.",
            correlationId, registrationId, RecoveryStateContention.MaxAttempts));
        return false;
    }

    /// <summary>
    /// <see cref="TryDeleteAsync"/> for a caller that tries again later: when this returns, the registration is gone.
    /// </summary>
    public async Task DeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
    {
        if (await RemoveRegistrationsAsync(correlationId, candidate => candidate == registrationId, cancellationToken).ConfigureAwait(false) is null)
        {
            throw new InvalidOperationException(
                $"Recovery-state delete for correlationId '{correlationId}' could not commit after {RecoveryStateContention.MaxAttempts} optimistic attempts.");
        }
    }

    /// <inheritdoc />
    public async Task<int> TryDeleteManyAsync(string correlationId, IReadOnlyCollection<Guid> registrationIds, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        ArgumentNullException.ThrowIfNull(registrationIds);
        var targets = new HashSet<Guid>(registrationIds);
        if (targets.Contains(Guid.Empty))
            throw new ArgumentException("Registration ids cannot be empty.", nameof(registrationIds));
        cancellationToken.ThrowIfCancellationRequested();
        if (targets.Count == 0)
            return 0;

        // One read and one revision-conditioned rewrite for the whole set: one at a time, each delete
        // would re-read, re-parse and re-write everything that remains.
        //
        // With a limit: a publish waits for this one. The delete of a wait that has ended, above, is
        // limited and repeated by the channel.
        var removed = await BoundedCall.RunAsync(
            token => RemoveRegistrationsAsync(correlationId, targets.Contains, token),
            PublishPathLimit,
            "Removing consumed recovery registrations in NATS",
            cancellationToken,
            _timeProvider).ConfigureAwait(false);
        if (removed is not null)
            return removed.Value;

        SafeLog.Try(() => _logger.LogWarning(
            "Recovery-state delete for correlationId {CorrelationId} of {RegistrationCount} registration(s) exhausted {Attempts} optimistic attempts; leaving the registrations for expiry.",
            correlationId, targets.Count, RecoveryStateContention.MaxAttempts));
        return 0;
    }

    /// <summary>
    /// Removes the registrations <paramref name="isTarget"/> selects in one revision-conditioned
    /// rewrite of the shared envelope; returns how many were removed, or <c>null</c> when every
    /// optimistic attempt lost to a concurrent writer.
    /// </summary>
    private async Task<int?> RemoveRegistrationsAsync(string correlationId, Func<Guid, bool> isTarget, CancellationToken cancellationToken)
    {
        var key = NatsSubjectSchema.RecoveryKey(correlationId);

        // Revision-conditioned removal: deleting registrations must not clobber a registration
        // that another writer appended between our read and our write. Paced like SaveAsync: the
        // waiters of a fan-out that complete together delete from the same value at once.
        for (var attempt = 0; attempt < RecoveryStateContention.MaxAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (attempt > 0)
                await RecoveryStateContention.PauseAsync(attempt, cancellationToken).ConfigureAwait(false);

            var entry = await _store.GetAsync(key, cancellationToken).ConfigureAwait(false);
            if (entry is not { } existing)
                return 0;

            var stored = TryDeserialize(existing.Value, key);
            if (stored is null)
                return 0;

            if (IsExpired(stored))
            {
                await TryDeleteSilentlyAsync(key, existing.Revision, cancellationToken).ConfigureAwait(false);
                return 0;
            }

            var entries = EntriesFrom(stored);
            // Same rule as SaveAsync: remove only the targeted registrations, never a sibling this
            // build merely cannot read. With those dropped, the key would even be deleted outright when
            // they are the only survivors. Entries past their own expiry go too (they are already
            // invisible to every read), and the survivors keep their own stamps.
            var removed = entries.RemoveAll(candidate => candidate.State is { } candidateState && isTarget(candidateState.RegistrationId));
            if (removed == 0)
                return 0;

            entries.RemoveAll(candidate => candidate.ExpiresAtUtc <= _timeProvider.GetUtcNow());

            var succeeded = entries.Count == 0
                ? await _store.TryDeleteAsync(key, existing.Revision, cancellationToken).ConfigureAwait(false)
                : await _store.TryUpdateAsync(key, SerializeStates(entries, stored.UnknownMembers), existing.Revision, cancellationToken).ConfigureAwait(false);
            if (succeeded)
                return removed;
        }

        return null;
    }

    /// <summary>
    /// How long a KV delete marker is kept before the maintenance pass purges it: far longer than
    /// any read-then-conditional-write window of this store, and the NATS.Net default.
    /// </summary>
    internal static readonly TimeSpan DeleteMarkerRetention = TimeSpan.FromMinutes(30);

    private int _markerPurgeRunning;

    /// <inheritdoc />
    public async IAsyncEnumerable<RecoveryState> ScanAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        StartDeleteMarkerPurge(cancellationToken);

        using var log = new RecoveryScanLog(_logger);
        var listed = new HashSet<string>(StringComparer.Ordinal);
        var unreadable = 0;
        for (var complete = false; !complete;)
        {
            (var keys, complete) = await ListKeysAsync(listed, cancellationToken).ConfigureAwait(false);
            foreach (var batch in keys.Chunk(ScanReadBatchSize))
            {
                var (states, batchUnreadable) = await ReadScanBatchAsync(batch, log, cancellationToken).ConfigureAwait(false);
                unreadable += batchUnreadable;
                foreach (var state in states)
                    yield return state;
            }
        }

        // The watchdog scan reports; it does not settle a delivery, so an unreadable envelope or
        // registration does not stop the scan — but it is not absence either. Skipped silently, it
        // would leave the scan "complete" and the recovery health check Healthy while GetAllAsync — the
        // path whose answer decides whether a terminal response is acknowledged — refuses those
        // registrations. Reported once every readable registration has been yielded.
        if (unreadable > 0)
            throw new RecoveryStateScanUnreadableException(unreadable);
    }

    /// <summary>
    /// The next keys of the bucket, without those in <paramref name="listed"/>, to which it adds them, and whether that
    /// was all of them.
    /// <para>
    /// The listing is read to its end before anybody works on its keys. The client keeps only so many messages of it
    /// (<c>NatsOpts.SubPendingChannelCapacity</c>, 16,384). When its reader is slower than the server, it throws the rest
    /// away and asks for them again, or, with <c>SubPendingChannelFullMode.Wait</c>, stops reading the connection, and the
    /// answers to every request of the process with it.
    /// </para>
    /// <para>
    /// So the keys are in memory at once, as many as the watchdog keeps at most
    /// (<see cref="AsyncResponseWatchdogOptions.MaxScanEntries"/>) and one more, by which it notices that there are more. It
    /// goes on for them only when some of these turned out to be gone, expired or unreadable.
    /// </para>
    /// </summary>
    private async Task<(List<string> Keys, bool Complete)> ListKeysAsync(HashSet<string> listed, CancellationToken cancellationToken)
    {
        var keys = new List<string>();
        await foreach (var key in _store.GetKeysAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!listed.Add(key))
                continue;

            keys.Add(key);
            if (keys.Count > _maxScanEntries)
                return (keys, false);
        }

        // The client ends a listing quietly when its token trips, which is not the end of the bucket.
        cancellationToken.ThrowIfCancellationRequested();
        return (keys, true);
    }

    /// <summary>
    /// Values read concurrently per scan batch. One after the other, each read waits out a KV round
    /// trip: at 5 ms, a 100,000-key bucket takes over eight minutes on latency alone before the first
    /// liveness probe (and ProbeConcurrency, which applies to the probes after the scan, cannot help).
    /// The reads are independent requests on one connection, so a batch is issued together and awaited
    /// together; the bound keeps the scan from holding the bucket's values in memory (the Redis scanner's
    /// batch, for the same reason).
    /// </summary>
    internal const int ScanReadBatchSize = 128;

    private async Task<(List<RecoveryState> States, int Unreadable)> ReadScanBatchAsync(string[] keys, RecoveryScanLog log, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var reads = new Task<(StoredRecoveryState? Stored, ulong Revision, bool Unreadable)>[keys.Length];
        for (var i = 0; i < reads.Length; i++)
            reads[i] = LoadStoredAsync(keys[i], log, cancellationToken);

        // A failed read fails the scan: skipping the key would report the registrations behind it
        // as absent (the scanner contract — see IRecoveryStateScanner).
        var loaded = await Task.WhenAll(reads).ConfigureAwait(false);

        var states = new List<RecoveryState>(loaded.Length);
        var unreadable = 0;
        for (var i = 0; i < loaded.Length; i++)
        {
            var key = keys[i];
            var (stored, revision, envelopeUnreadable) = loaded[i];

            // An envelope this build cannot parse (TryDeserialize already logged it): its
            // registrations cannot even be enumerated, so it counts once.
            if (envelopeUnreadable)
            {
                unreadable++;
                continue;
            }

            if (stored is null)
                continue;

            if (IsExpired(stored))
            {
                await TryDeleteSilentlyAsync(key, revision, cancellationToken).ConfigureAwait(false);
                continue;
            }

            var now = _timeProvider.GetUtcNow();
            foreach (var (state, expiresAtUtc) in EntriesFrom(stored))
            {
                if (expiresAtUtc <= now)
                    continue;

                var correlationId = NatsSubjectSchema.CorrelationIdFromRecoveryKey(key);
                if (!IsStateReadable(state, key, correlationId, ref unreadable, log))
                    continue;

                states.Add(state!);
            }
        }

        return (states, unreadable);
    }

    /// <summary>
    /// Starts the delete-marker maintenance pass alongside the watchdog scan (one pass in flight per
    /// store). Every waiter that completes leaves a KV delete marker the bucket keeps for its whole
    /// MaxAge, so without this pass storage, server subject state and the cost of every scan would grow
    /// with throughput × RecoveryStateExpiry. Off the scan's path, so a large backlog never delays the
    /// staleness report; maintenance, not inspection, so a failure is logged and retried by the next
    /// scan instead of failing this one.
    /// </summary>
    private void StartDeleteMarkerPurge(CancellationToken cancellationToken)
    {
        if (Interlocked.CompareExchange(ref _markerPurgeRunning, 1, 0) != 0)
            return;

        _ = Task.Run(async () =>
        {
            try
            {
                var purged = await _store.PurgeDeleteMarkersAsync(DeleteMarkerRetention, cancellationToken).ConfigureAwait(false);
                if (purged > 0)
                    SafeLog.Try(() => _logger.LogDebug("Purged {Purged} delete marker(s) older than {Retention} from the NATS recovery bucket.", purged, DeleteMarkerRetention));
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Host shutdown; the next scan resumes the maintenance.
            }
            catch (Exception ex)
            {
                SafeLog.Try(() => _logger.LogWarning(ex, "Purging delete markers from the NATS recovery bucket failed; the next watchdog scan retries."));
            }
            finally
            {
                Volatile.Write(ref _markerPurgeRunning, 0);
            }
        }, CancellationToken.None);
    }

    /// <summary>
    /// Tri-state load: the key is absent, or it holds an envelope this build can read, or it holds
    /// an envelope it cannot. The third case is NOT absence — see the note in <see cref="GetAllAsync"/>.
    /// </summary>
    private async Task<(StoredRecoveryState? Stored, ulong Revision, bool Unreadable)> LoadStoredAsync(string key, RecoveryScanLog? scanLog, CancellationToken cancellationToken)
    {
        NatsKvEntry? entry;
        try
        {
            entry = await _store.GetAsync(key, cancellationToken).ConfigureAwait(false);
        }
        // Marked for the ingress: a publish that finds nobody listening looks the registrations up
        // here. Failing the waiter because the lookup failed would look them up once more and, where
        // that succeeds, run the failure callback for a response the worker produced successfully.
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ChannelOutage.Mark(ex))
        {
            throw; // never reached: the filter marks and passes
        }

        if (entry is not { } existing)
            return (null, 0, false);

        var stored = TryDeserialize(existing.Value, key, scanLog);
        return stored is null ? (null, existing.Revision, true) : (stored, existing.Revision, false);
    }

    /// <summary>
    /// The package-local envelope metadata with the library's resolver CHAINED behind it, not used
    /// alone. A callback argument is <see cref="CallbackParam"/>.Value, typed <c>object</c>, so it
    /// serializes by runtime type — and the source generator only emits what this envelope references
    /// transitively (string, int, Guid, DateTime). On its own the context would throw
    /// NotSupportedException at waiter registration for a perfectly ordinary literal (a bool, a long,
    /// an enum, a DTO), and leave out AsyncResponseJsonSerialization.RegisterResolver, the documented
    /// trim/AOT seam. The envelope's own metadata resolves first, so its wire format does not depend on
    /// what the application registers.
    /// </summary>
    private static readonly JsonSerializerOptions _envelopeOptions = new()
    {
        TypeInfoResolver = JsonTypeInfoResolver.Combine(NatsChannelJsonContext.Default, AsyncResponseJson.Resolver)
            .WithAddedModifier(UnknownRegistrationMembers.Keep)
    };

    /// <summary>The envelope's metadata off the chained options — the JsonTypeInfo overloads keep this trim/AOT-clean.</summary>
    private static readonly JsonTypeInfo<StoredRecoveryState> _envelopeTypeInfo =
        AsyncResponseJson.GetTypeInfo<StoredRecoveryState>(_envelopeOptions);

    /// <summary>
    /// The envelope that holds <paramref name="entries"/> and the <paramref name="unknownMembers"/> of the
    /// one it replaces, except for lists. A list may have one entry per registration, as
    /// <see cref="StoredRecoveryState.StateExpiries"/> has, and would no longer match them; without it a
    /// newer version reads the envelope like one from an older host.
    /// </summary>
    private static string SerializeStates(
        List<(RecoveryState? State, DateTimeOffset ExpiresAtUtc)> entries,
        Dictionary<string, JsonElement>? unknownMembers)
    {
        var states = new List<RecoveryState>(entries.Count);
        var expiries = new List<DateTimeOffset>(entries.Count);
        var maxExpiresAtUtc = DateTimeOffset.MinValue;
        foreach (var (state, expiresAtUtc) in entries)
        {
            states.Add(state!);
            expiries.Add(expiresAtUtc);
            if (expiresAtUtc > maxExpiresAtUtc)
                maxExpiresAtUtc = expiresAtUtc;
        }

        return JsonSerializer.Serialize(new StoredRecoveryState
        {
            States = states,
            StateExpiries = expiries,
            ExpiresAtUtc = maxExpiresAtUtc,
            UnknownMembers = unknownMembers?.Where(static member => member.Value.ValueKind != JsonValueKind.Array).ToDictionary()
        }, _envelopeTypeInfo);
    }

    /// <summary>
    /// Pairs each stored registration with its own expiry. An envelope from a version without
    /// <see cref="StoredRecoveryState.StateExpiries"/> carries only the shared stamp, which its
    /// registrations inherit. Only envelopes that passed <see cref="ExpiryDefect"/> get here, so the
    /// stamps they carry are complete and consistent.
    /// </summary>
    private static List<(RecoveryState? State, DateTimeOffset ExpiresAtUtc)> EntriesFrom(StoredRecoveryState stored)
    {
        var states = stored.States;
        if (states is not { Count: > 0 } || stored.ExpiresAtUtc is not { } sharedExpiry)
            return [];

        var expiries = stored.StateExpiries;
        var entries = new List<(RecoveryState? State, DateTimeOffset ExpiresAtUtc)>(states.Count);
        for (var i = 0; i < states.Count; i++)
            entries.Add((states[i], expiries is not null ? expiries[i] : sharedExpiry));

        return entries;
    }

    /// <summary>
    /// Whether the whole envelope is past its stamp. An envelope without one is never "expired":
    /// <see cref="TryDeserialize"/> already refused it, and a record whose expiry cannot be
    /// established must not be deleted as if it had lapsed.
    /// </summary>
    private bool IsExpired(StoredRecoveryState stored)
        => stored.ExpiresAtUtc is { } expiresAtUtc && expiresAtUtc <= _timeProvider.GetUtcNow();

    /// <summary>
    /// Why an envelope's expiry metadata cannot be trusted, or <c>null</c> when it is complete and
    /// consistent. Every version stamps the shared expiry, and this one stamps it as the latest of the
    /// per-registration expiries, which it writes one per registration. A missing field deserializes to
    /// nothing rather than failing the parse. Read as <see cref="DateTimeOffset.MinValue"/> it would
    /// mean "already expired": a lookup — the watchdog scan too — would report the registrations absent
    /// and delete the key while their own expiries are still in the future. Only the direction that can
    /// hide a live registration is refused for the shared stamp: one later than every registration's
    /// own merely keeps the whole-key fast path from firing early.
    /// </summary>
    internal static string? ExpiryDefect(StoredRecoveryState stored)
    {
        if (stored.States is null)
            return "has no registration list";

        if (stored.ExpiresAtUtc is not { } sharedExpiry)
            return "has no expiry";

        if (stored.StateExpiries is not { } expiries)
            return null;

        if (expiries.Count != stored.States.Count)
            return $"has {expiries.Count} registration expiries for {stored.States.Count} registrations";

        foreach (var expiresAtUtc in expiries)
        {
            if (expiresAtUtc > sharedExpiry)
                return "has an expiry earlier than one of its registrations' own";
        }

        return null;
    }

    /// <summary>
    /// Readability check that also counts rows this build could not INTERPRET. A row carrying another
    /// correlation id is deliberately NOT counted: it is readable and belongs elsewhere. Guarded log
    /// lines, here and in <see cref="TryDeserialize"/>: a logging provider's exception in place of
    /// <see cref="RecoveryStateUnreadableException"/> would make the ingress fail the waiter. During a scan they go to
    /// <paramref name="scanLog"/>, which makes one line of all.
    /// </summary>
    private bool IsStateReadable(RecoveryState? state, string key, string correlationId, ref int unreadable, RecoveryScanLog? scanLog = null)
    {
        var log = scanLog ?? (ILogger)_logger;
        if (state is null || state.RegistrationId == Guid.Empty)
        {
            SafeLog.Try(() => log.LogWarning(
                "Recovery state at key {RecoveryKey} has no registration id; rejecting it because it cannot be deleted safely.",
                key));
            unreadable++;
            return false;
        }

        if (!RecoveryStateSchema.IsReadable(state.SchemaVersion))
        {
            SafeLog.Try(() => log.LogWarning(
                "Recovery state at key {RecoveryKey} has unsupported schema version {SchemaVersion} (current: {Current}); rejecting it instead of risking a misinterpreted recovery.",
                key, state.SchemaVersion, RecoveryStateSchema.Current));
            unreadable++;
            return false;
        }

        if (string.Equals(state.CorrelationId, correlationId, StringComparison.Ordinal))
            return true;

        // Both can be another writer's text: a scan reads the expected id from the key.
        SafeLog.Try(() => log.LogWarning(
            "Recovery state at key {RecoveryKey} has correlationId {StoredCorrelationId}, expected {CorrelationId}; rejecting it.",
            key,
            DiagnosticText.EscapedExcerpt(state.CorrelationId ?? string.Empty, AsyncResponseChannelOptions.MaxCorrelationIdLength),
            DiagnosticText.EscapedExcerpt(correlationId, AsyncResponseChannelOptions.MaxCorrelationIdLength)));
        return false;
    }

    private StoredRecoveryState? TryDeserialize(string json, string key, RecoveryScanLog? scanLog = null)
    {
        var log = scanLog ?? (ILogger)_logger;
        StoredRecoveryState? stored;
        try
        {
            // Through JsonSafety, not the raw reader: the exception logged below is the body-free
            // rebuild (size and position). The reader's own appends
            // `Path: $.States[0].Context['<key>']` built from the stored registration's context keys —
            // tenant and auth baggage — which this warning would carry into the application log.
            stored = JsonSafety.SafeDeserialize(json, _envelopeTypeInfo);
        }
        catch (Exception ex) when (ex is JsonException or InvalidDataException)
        {
            SafeLog.Try(() => log.LogWarning(ex, "Unreadable recovery state at key {RecoveryKey}; skipping.", key));
            return null;
        }

        if (stored is null)
        {
            SafeLog.Try(() => log.LogWarning("Recovery state at key {RecoveryKey} holds no envelope; refusing it as unreadable.", key));
            return null;
        }

        // Parsed is not readable: an envelope whose expiry cannot be established is refused like
        // one that does not parse — every caller treats that as "unreadable", never as absent or
        // expired, so nothing deletes or rewrites it (see ExpiryDefect).
        if (ExpiryDefect(stored) is { } defect)
        {
            SafeLog.Try(() => log.LogWarning(
                "Recovery state at key {RecoveryKey} {Defect}; refusing it as unreadable rather than treating it as expired.",
                key, defect));
            return null;
        }

        return stored;
    }

    private async Task TryDeleteSilentlyAsync(string key, ulong revision, CancellationToken cancellationToken)
    {
        try
        {
            // Revision-conditioned like every other write in this store: an unconditional delete
            // could destroy a FRESH registration a concurrent SaveAsync committed between our
            // expired read and this cleanup. On a revision conflict the delete is simply skipped —
            // the new writer owns the key now.
            await _store.TryDeleteAsync(key, revision, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => _logger.LogDebug(ex, "Best-effort delete of expired recovery state at key {RecoveryKey} failed.", key));
        }
    }

    /// <summary>The stored envelope: the recovery states plus their expiries, for per-registration logical TTL.</summary>
    internal sealed class StoredRecoveryState
    {
        public List<RecoveryState>? States { get; set; }

        /// <summary>
        /// Per-registration absolute expiries, parallel to <see cref="States"/> by index. Additive wire
        /// property: an envelope from a version without it carries only the shared
        /// <see cref="ExpiresAtUtc"/>, which its registrations inherit on read.
        /// </summary>
        public List<DateTimeOffset>? StateExpiries { get; set; }

        /// <summary>
        /// The envelope-level expiry — the maximum of <see cref="StateExpiries"/>. Kept for the
        /// whole-key fast path (every registration expired ⇒ the key is deletable) and for downgrade
        /// compatibility with builds that read only this stamp. Nullable so that a missing stamp is
        /// seen as missing: every version writes it, and an envelope without it is refused as
        /// unreadable (see <see cref="ExpiryDefect"/>).
        /// </summary>
        public DateTimeOffset? ExpiresAtUtc { get; set; }

        /// <summary>What a newer version has added here (see <see cref="UnknownRegistrationMembers"/>).</summary>
        [JsonExtensionData]
        public Dictionary<string, JsonElement>? UnknownMembers { get; set; }
    }
}

/// <summary>
/// Source-generated metadata for the package-local KV envelope (trim/AOT-safe). Metadata-mode
/// generation with default options writes the same wire format as reflection-based serialization.
/// </summary>
[JsonSourceGenerationOptions(GenerationMode = JsonSourceGenerationMode.Metadata)]
[JsonSerializable(typeof(NatsRecoveryStateStore.StoredRecoveryState))]
internal sealed partial class NatsChannelJsonContext : JsonSerializerContext;
