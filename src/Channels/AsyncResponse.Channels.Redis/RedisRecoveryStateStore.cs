using AsyncResponse.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse.Channels.Redis;

/// <summary>
/// Redis-backed implementation of <see cref="IRecoveryStateStore"/>.
/// <para>
/// Every registration for a correlation id shares one key, but Redis applies a single TTL per key,
/// so each entry also carries an absolute <see cref="StoredRegistration.ExpiresAtUtc"/>: reads and
/// scans treat an entry past its expiry as absent, saves prune expired entries, and the key TTL is
/// always the longest remaining entry lifetime — a stream of fresh registrations can therefore
/// never keep a dead sibling registration recoverable (nor truncate a longer-lived one).
/// </para>
/// </summary>
internal sealed class RedisRecoveryStateStore : IRecoveryStateStore, IRecoveryStateScanner, IRecoveryStateBatchDeletion
{
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly IDatabase _database;
    private readonly RedisKeySchema _keys;
    private readonly ILogger<RedisRecoveryStateStore> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly int _maxRegistrationsPerCorrelationId;

    // Of the script that removes the only registration of an id.
    private readonly RedisRefusal _scriptRefusal;

    /// <summary>
    /// Deletes the key while it still holds what was read, in one step. DELEX … IFEQ would do the same,
    /// but only Redis 8.4 has it.
    /// </summary>
    internal const string DeleteUnchangedScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        end
        return 0
        """;

    /// <summary>Creates a Redis-backed recovery state store.</summary>
    public RedisRecoveryStateStore(
        IConnectionMultiplexer multiplexer,
        IOptions<RedisAsyncResponseOptions> options,
        ILogger<RedisRecoveryStateStore> logger,
        TimeProvider? timeProvider = null)
    {
        _multiplexer = multiplexer;
        _database = multiplexer.GetDatabase();
        _keys = new RedisKeySchema(options.Value.KeyPrefix);
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _scriptRefusal = new RedisRefusal(_timeProvider);
        _maxRegistrationsPerCorrelationId = options.Value.MaxRecoveryRegistrationsPerCorrelationId;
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

        var recoveryKey = _keys.RecoveryKey(correlationId);

        // Nearly every wait has a correlation id of its own, and then one SET … NX is all it takes. The
        // transaction below costs more than its round trips: until the server has answered the condition, the
        // client holds the only writer of the connection, which the application is told to share, and every
        // other command waits behind it.
        var registeredAtUtc = _timeProvider.GetUtcNow();
        var alone = new StoredRecoveryState { Registrations = [new StoredRegistration { State = state, ExpiresAtUtc = registeredAtUtc + ttl }] };
        if (await _database.StringSetAsync(recoveryKey, Serialize(alone), MaxRemaining(alone.Registrations, registeredAtUtc), ValueCondition.NotExists).ConfigureAwait(false))
            return;

        // The id is shared. Optimistic read-modify-write: two waiters registering the same correlation id
        // concurrently must both survive, so each write commits only while the stored value is
        // still the one we read (transaction condition), retrying on a conflict — after a pause
        // (see RecoveryStateContention): retried at once, the losers of a burst collided again
        // and all but a handful gave up.
        for (var attempt = 0; attempt < RecoveryStateContention.MaxAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (attempt > 0)
                await RecoveryStateContention.PauseAsync(attempt, cancellationToken).ConfigureAwait(false);

            var nowUtc = _timeProvider.GetUtcNow();
            var previous = await _database.StringGetAsync(recoveryKey).ConfigureAwait(false);
            var (stored, legacy) = previous.IsNullOrEmpty
                ? (new StoredRecoveryState { Registrations = [] }, false)
                : DeserializeEntries(previous, recoveryKey, correlationId, logAsError: true, nowUtc, preserveUnreadable: true, throwOnUnreadableEnvelope: true);
            var entries = stored.Registrations!;
            if (legacy)
            {
                // Legacy blobs (a bare state list) carry no per-entry expiry — under that format
                // every save re-armed the whole key with a full TTL anyway, so re-stamping each
                // entry with this save's full TTL preserves that ceiling exactly once; from here
                // on the blob is enveloped and expiry is per entry.
                foreach (var entry in entries)
                    entry.ExpiresAtUtc = nowUtc + ttl;
            }

            entries.RemoveAll(existing => existing.State?.RegistrationId == state.RegistrationId);

            // Every registration under the id lives in this one value, which each save reads,
            // parses and rewrites whole: N waiters cost 1 + 2 + … + N serialized registrations.
            // Expired entries were pruned by the read and a re-save of the same registration was
            // removed above, so neither counts against the bound.
            if (entries.Count >= _maxRegistrationsPerCorrelationId)
                throw RecoveryRegistrationLimit.Exceeded(correlationId, entries.Count, nameof(RedisAsyncResponseOptions));

            entries.Add(new StoredRegistration { State = state, ExpiresAtUtc = nowUtc + ttl });

            var transaction = _database.CreateTransaction();
            transaction.AddCondition(previous.IsNull
                ? Condition.KeyNotExists(recoveryKey)
                : Condition.StringEqual(recoveryKey, previous));
            // The key must outlive its longest-lived entry and no more: a fresh full TTL here
            // would re-extend every co-located registration's physical lifetime on each save.
            var write = transaction.StringSetAsync(recoveryKey, Serialize(stored), MaxRemaining(entries, nowUtc));
            if (await transaction.ExecuteAsync().ConfigureAwait(false))
            {
                // EXEC succeeding says the condition held, not that the SET did: Redis runs every
                // queued command and reports each one's own error in the reply, so a rejected
                // write left the registration unsaved while this method returned success. The
                // command's task carries that outcome. (Only after a committed EXEC: an aborted
                // transaction cancels its queued commands.)
                await write.ConfigureAwait(false);
                return;
            }
        }

        throw new InvalidOperationException(
            $"Recovery-state save for correlationId '{correlationId}' could not commit after {RecoveryStateContention.MaxAttempts} optimistic attempts.");
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        cancellationToken.ThrowIfCancellationRequested();

        var recoveryKey = _keys.RecoveryKey(correlationId);
        try
        {
            return await LoadStatesAsync(recoveryKey, correlationId).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisAsyncResponseChannel.MarkOutage(ex))
        {
            // Read by every publish that reached nobody, so it ends the way the publish itself does.
            throw;
        }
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

        // Leave the registration for expiry rather than risking a lost concurrent registration
        // with an unconditional rewrite; the caller treats false as "nothing deleted".
        SafeLog.Try(
            (_logger, correlationId, registrationId),
            static s => s._logger.LogWarning(
                "Recovery-state delete for correlationId {CorrelationId} registration {RegistrationId} exhausted {Attempts} optimistic attempts; leaving the registration for expiry.",
                s.correlationId, s.registrationId, RecoveryStateContention.MaxAttempts));
        return false;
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

        // One read and one conditional rewrite for the whole set: deleting the registrations one
        // at a time re-read, re-parsed and re-wrote everything that remained each time.
        var removed = await RemoveRegistrationsAsync(correlationId, targets.Contains, cancellationToken).ConfigureAwait(false);
        if (removed is not null)
            return removed.Value;

        SafeLog.Try(
            (_logger, correlationId, targets.Count),
            static s => s._logger.LogWarning(
                "Recovery-state delete for correlationId {CorrelationId} of {RegistrationCount} registration(s) exhausted {Attempts} optimistic attempts; leaving the registrations for expiry.",
                s.correlationId, s.Count, RecoveryStateContention.MaxAttempts));
        return 0;
    }

    /// <summary>
    /// Removes the registrations <paramref name="isTarget"/> selects in one conditional rewrite of
    /// the shared value; returns how many were removed, or <c>null</c> when every optimistic
    /// attempt lost to a concurrent writer.
    /// </summary>
    private async Task<int?> RemoveRegistrationsAsync(string correlationId, Func<Guid, bool> isTarget, CancellationToken cancellationToken)
    {
        var recoveryKey = _keys.RecoveryKey(correlationId);

        // Optimistic removal: deleting registrations must not clobber a registration that a
        // concurrent writer appended between our read and our write. Paced like SaveAsync: the
        // waiters of a fan-out that complete together delete from the same value at once.
        for (var attempt = 0; attempt < RecoveryStateContention.MaxAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (attempt > 0)
                await RecoveryStateContention.PauseAsync(attempt, cancellationToken).ConfigureAwait(false);

            var nowUtc = _timeProvider.GetUtcNow();
            var previous = await _database.StringGetAsync(recoveryKey).ConfigureAwait(false);
            if (previous.IsNullOrEmpty)
                return 0;

            var (stored, legacy) = DeserializeEntries(previous, recoveryKey, correlationId, logAsError: true, nowUtc, preserveUnreadable: true);
            var entries = stored.Registrations!;
            var removed = entries.RemoveAll(entry => entry.State is { } state && isTarget(state.RegistrationId));
            if (removed == 0)
                return 0;

            // The way every wait with an id of its own ends. For the reason SaveAsync gives, without a
            // transaction where the server allows it.
            if (entries.Count == 0 && await TryDeleteUnchangedAsync(recoveryKey, previous).ConfigureAwait(false) is { } deleted)
            {
                if (deleted)
                    return removed;

                continue;
            }

            var transaction = _database.CreateTransaction();
            transaction.AddCondition(Condition.StringEqual(recoveryKey, previous));
            Task mutation;
            if (entries.Count == 0)
            {
                mutation = transaction.KeyDeleteAsync(recoveryKey);
            }
            else if (legacy)
            {
                // Legacy blobs keep their shape and key TTL here: only SaveAsync migrates to the
                // enveloped shape, because it alone has a TTL to stamp the survivors with.
                mutation = transaction.StringSetAsync(
                    recoveryKey,
                    AsyncResponseJson.Serialize(entries.ConvertAll(entry => entry.State!).FindAll(static state => state is not null)),
                    Expiration.KeepTtl,
                    ValueCondition.Always);
            }
            else
            {
                // Shrink the key to its longest surviving entry: keeping the previous TTL would
                // hold the key alive long after the removed registration — possibly the only
                // long-lived one — is gone.
                mutation = transaction.StringSetAsync(recoveryKey, Serialize(stored), MaxRemaining(entries, nowUtc));
            }
            if (await transaction.ExecuteAsync().ConfigureAwait(false))
            {
                // Same as SaveAsync: a committed EXEC does not mean the write succeeded. Reporting
                // "deleted" over a rejected one left the consumed registration armed.
                await mutation.ConfigureAwait(false);
                return removed;
            }
        }

        return null;
    }

    /// <summary>
    /// Deletes the key if it still holds <paramref name="previous"/>, and says whether it did;
    /// <c>null</c> when no script can be run, so that a transaction has to do it. A server without scripts
    /// (Garnet, unless it is told otherwise) or an ACL that forbids them refuses the first one, and is only
    /// asked again after a while (see <see cref="RedisRefusal"/>).
    /// </summary>
    private async Task<bool?> TryDeleteUnchangedAsync(string recoveryKey, RedisValue previous)
    {
        if (_scriptRefusal.Holds)
            return null;

        try
        {
            var deleted = (long?)await _database.ScriptEvaluateAsync(DeleteUnchangedScript, [recoveryKey], [previous]).ConfigureAwait(false);
            return deleted is null ? null : deleted > 0;
        }
        catch (Exception ex) when (RedisReplies.IsRefusal(ex))
        {
            if (_scriptRefusal.Note())
            {
                SafeLog.Try(
                    (_logger, ex),
                    static s => s._logger.LogInformation(
                        s.ex,
                        "Redis refused the script that removes a recovery registration. Registrations are removed with WATCH/MULTI/EXEC instead, each of which holds the connection for a round trip; the script is tried again every {AskAgainAfter}. If Redis runs no scripts for this connection, allow EVALSHA and SCRIPT LOAD to avoid that.",
                        RedisRefusal.AskAgainAfter));
            }

            return null;
        }
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<RecoveryState> ScanAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var seenKeys = new HashSet<string>(StringComparer.Ordinal);
        var batch = new List<string>(ScanReadBatchSize);
        var unreadable = 0;

        foreach (var server in await ResolveScanTargetsAsync().ConfigureAwait(false))
        {
            // KeysAsync, not Keys: the synchronous enumerator blocked its thread on every SCAN
            // page of what is, by definition, a walk of the whole keyspace.
            await foreach (var key in server.KeysAsync(pattern: _keys.RecoveryKeyPattern, pageSize: ScanPageSize)
                               .WithCancellation(cancellationToken)
                               .ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();

                var recoveryKey = key.ToString();
                if (!seenKeys.Add(recoveryKey))
                    continue;

                batch.Add(recoveryKey);
                if (batch.Count < ScanReadBatchSize)
                    continue;

                var (states, batchUnreadable) = await ReadScanBatchAsync(batch, cancellationToken).ConfigureAwait(false);
                unreadable += batchUnreadable;
                foreach (var state in states)
                    yield return state;
                batch.Clear();
            }

            if (batch.Count == 0)
                continue;

            var (remaining, remainingUnreadable) = await ReadScanBatchAsync(batch, cancellationToken).ConfigureAwait(false);
            unreadable += remainingUnreadable;
            foreach (var state in remaining)
                yield return state;
            batch.Clear();
        }

        // Registrations this build cannot read are not absence: skipped silently, a corrupt or
        // newer-schema blob left the scan "complete" and the recovery health check Healthy while
        // the responses it guards could not be recovered (delivery refuses them). Reported after
        // every readable registration has been yielded, so the rest of the scan still counts.
        if (unreadable > 0)
            throw new RecoveryStateScanUnreadableException(unreadable);
    }

    private const int ScanPageSize = 250;

    /// <summary>
    /// Values read per pipelined batch. Each registration blob used to be awaited before the next
    /// GET was even sent — one network round trip per key, so a 100,000-key scan at 2 ms spent
    /// over three minutes on latency alone. The reads are independent, so a batch is issued
    /// back to back on the multiplexer's pipeline and awaited together; the bound keeps the scan
    /// streaming (the watchdog buffers only the fields it classifies on) instead of holding the
    /// keyspace's values in memory. Individual GETs rather than one MGET: on a cluster the keys of
    /// a batch hash to different slots, and the multiplexer routes each GET to its own shard.
    /// </summary>
    private const int ScanReadBatchSize = 128;

    private async Task<(List<RecoveryState> States, int Unreadable)> ReadScanBatchAsync(List<string> recoveryKeys, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var reads = new Task<RedisValue>[recoveryKeys.Count];
        for (var i = 0; i < reads.Length; i++)
            reads[i] = _database.StringGetAsync(recoveryKeys[i]);

        // A failed read fails the scan (see ResolveScanTargets): skipping the key would report
        // the registrations behind it as absent.
        var values = await Task.WhenAll(reads).ConfigureAwait(false);

        var states = new List<RecoveryState>(values.Length);
        var unreadable = 0;
        var nowUtc = _timeProvider.GetUtcNow();
        for (var i = 0; i < values.Length; i++)
        {
            if (values[i].IsNullOrEmpty)
                continue;

            var recoveryKey = recoveryKeys[i];
            var correlationId = _keys.CorrelationIdFromRecoveryKey(recoveryKey);
            var (stored, _) = DeserializeEntriesCore(values[i], recoveryKey, correlationId, logAsError: false, nowUtc, preserveUnreadable: false, throwOnUnreadableEnvelope: false, out var blobUnreadable);
            unreadable += blobUnreadable;
            foreach (var entry in stored.Registrations!)
                states.Add(entry.State!);
        }

        return (states, unreadable);
    }

    /// <summary>
    /// The servers whose keyspaces make up a complete scan — or an exception when that set cannot
    /// be inspected. Disconnected servers used to be filtered out silently, so with Redis down
    /// the scan "succeeded" over zero servers: the watchdog published an empty report with no
    /// error and the recovery health check went from Degraded to Healthy BECAUSE of the outage.
    /// An empty keyspace and an unreadable one are different answers; only the first is a scan.
    /// <para>
    /// Primaries only. Every replica holds a copy of the same keys, so scanning them too walked
    /// the keyspace once per node and produced nothing the primary had not already yielded —
    /// the dedupe hid the duplicate entries but not the round trips. It also aimed a full
    /// keyspace scan at nodes that exist to serve reads cheaply. On a single-node deployment
    /// this changes nothing: that node is the primary.
    /// </para>
    /// </summary>
    private async Task<List<IServer>> ResolveScanTargetsAsync()
    {
        var primaries = new List<IServer>();
        List<IServer>? unreachable = null;
        List<IServer>? connectedReplicas = null;
        foreach (var endPoint in _multiplexer.GetEndPoints())
        {
            var server = _multiplexer.GetServer(endPoint);
            if (server.IsReplica)
            {
                if (server.IsConnected)
                    (connectedReplicas ??= []).Add(server);
                continue;
            }

            if (server.IsConnected)
                primaries.Add(server);
            else
                (unreachable ??= []).Add(server);
        }

        if (primaries.Count == 0)
        {
            throw ScanUnavailable(
                "Recovery-state scan failed: no Redis primary is connected, so the persisted registrations cannot be read. " +
                "This is an unavailable scan, not an empty keyspace.");
        }

        // A cluster shards the keyspace: every primary holds registrations no other primary has,
        // so one that cannot be inspected makes the scan partial. Outside a cluster every primary
        // the multiplexer knows serves the same dataset (a failed-over deployment lists the old
        // primary as disconnected until it rejoins as a replica), and one connected primary is
        // the whole keyspace.
        if (!primaries.Exists(static primary => primary.ServerType == ServerType.Cluster))
            return primaries;

        // The multiplexer's view of who is a primary is only as good as each node's last
        // handshake, in BOTH directions, so a cluster scan is checked against the cluster's own
        // node table (CLUSTER NODES — one small command next to a walk of the whole keyspace).
        // Conservative in every unknown: a table that cannot be read or lists nothing leaves the
        // multiplexer's view to decide, and every unreachable "primary" in it fails the scan.
        var nodes = await RedisClusterNodeTable.TryReadFromAnyAsync(primaries, _logger).ConfigureAwait(false);
        if (nodes is null)
        {
            if (unreachable is not null)
            {
                throw ScanUnavailable(
                    $"Recovery-state scan failed: Redis cluster primary {string.Join(", ", unreachable.Select(static server => server.EndPoint?.ToString() ?? "(unknown endpoint)"))} is not connected, " +
                    "so the registrations in its slots cannot be read. A partial scan is reported as failed rather than as a verdict over the reachable shards. " +
                    "Whether that node still owns slots is not known, because the cluster's node table could not be read (CLUSTER NODES, which goes through EVAL without allowAdmin=true).");
            }

            return primaries;
        }

        // With the table read, coverage decides: every slot owner it lists must be one of the
        // servers about to be scanned, and once that holds, an unreachable endpoint cannot hold a
        // shard the scan misses. That excuses a node that has NEVER connected since this process
        // started (a replica down at startup still reports the default — not a replica — and
        // failed every scan of a cluster whose slot owners were all reachable), and equally a
        // configured seed endpoint the cluster no longer lists (a decommissioned node, a DNS name
        // that stopped resolving), which the multiplexer never prunes and which failed every scan
        // until a restart although every shard was scanned. The shared rule is the liveness
        // probe's too (RedisClusterNodeTable.UncoveredSlotOwners).
        PromoteListedSlotOwners(nodes, primaries, connectedReplicas);
        var uncovered = RedisClusterNodeTable.UncoveredSlotOwners(
            nodes,
            primaries.ConvertAll(static primary => primary.EndPoint),
            unreachable?.ConvertAll(static server => server.EndPoint) ?? [],
            _logger,
            "Recovery-state scan");
        if (uncovered.Count > 0)
        {
            throw ScanUnavailable(
                $"Recovery-state scan failed: Redis cluster slot owner {string.Join(", ", uncovered)} has no connected server to scan, " +
                "so the registrations in its slots cannot be read. A partial scan is reported as failed rather than as a verdict over the reachable shards.");
        }

        return primaries;
    }

    /// <summary>
    /// A connected node the table names as a slot owner is scanned whatever the multiplexer's
    /// flag says. After a failover the promoted node can still carry the pre-failover "replica"
    /// flag and be skipped as one — so the scan walked the remaining shards, found them healthy,
    /// and reported a complete, possibly empty keyspace with a whole shard's registrations unread.
    /// </summary>
    private static void PromoteListedSlotOwners(List<RedisClusterNodeTable.Node> nodes, List<IServer> primaries, List<IServer>? connectedReplicas)
    {
        if (connectedReplicas is null)
            return;

        foreach (var node in nodes)
        {
            if (node.IsSlotOwner
                && !primaries.Exists(primary => RedisClusterNodeTable.IsSameNode(node, primary.EndPoint))
                && connectedReplicas.Find(server => RedisClusterNodeTable.IsSameNode(node, server.EndPoint)) is { } promoted)
            {
                primaries.Add(promoted);
            }
        }
    }

    private static RedisConnectionException ScanUnavailable(string message)
        => new(ConnectionFailureType.UnableToConnect, CommandFlags.None, message, innerException: null, CommandStatus.Unknown);

    private async Task<List<RecoveryState>> LoadStatesAsync(string recoveryKey, string correlationId)
    {
        var value = await _database.StringGetAsync(recoveryKey).ConfigureAwait(false);
        if (value.IsNullOrEmpty)
            return [];

        var now = _timeProvider.GetUtcNow();
        var (stored, _) = DeserializeEntriesCore(value, recoveryKey, correlationId, logAsError: true, now, preserveUnreadable: false, throwOnUnreadableEnvelope: false, out var unreadable);

        // A live registration this build cannot interpret — or a blob that will not parse at all,
        // counted once — refuses the whole lookup, readable siblings or not. An empty list reads
        // as "no registration was ever armed" and the readable rest as "these are all of them":
        // either way the dispatcher consumed the response and the transport acknowledged it while
        // the unreadable registration stayed armed with no payload left to deliver. Refused before
        // any callback runs, redelivery or dead-lettering keeps the payload for a build or an
        // operator that can resolve it (see RecoveryStateUnreadableException). Lapsed entries are
        // dropped before the readability check, so a registration past its expiry is gone rather
        // than counted: failing on it would redeliver against a record that is meant to disappear.
        if (unreadable > 0)
            throw new RecoveryStateUnreadableException(correlationId, unreadable);

        return stored.Registrations!.ConvertAll(entry => entry.State!);
    }

    /// <summary>
    /// The package-local envelope metadata CHAINED behind the library's resolver, not used alone.
    /// A callback argument is <see cref="CallbackParam"/>.Value, typed <c>object</c>, so it
    /// serializes by runtime type — and the source generator only emitted what this envelope
    /// references transitively (string, int, Guid, DateTime). On its own the context therefore
    /// threw NotSupportedException at waiter registration for a perfectly ordinary literal
    /// (a bool, a long, an enum, a DTO), on these two channels only, and bypassed
    /// AsyncResponseJsonSerialization.RegisterResolver — the documented trim/AOT seam — entirely.
    /// The wire format is unchanged: the envelope's own metadata still resolves first.
    /// </summary>
    private static readonly JsonSerializerOptions _envelopeOptions = new()
    {
        TypeInfoResolver = JsonTypeInfoResolver.Combine(RedisChannelJsonContext.Default, AsyncResponseJson.Resolver)
            .WithAddedModifier(UnknownRegistrationMembers.Keep)
    };

    /// <summary>Legacy bare-array blobs, read with the same case-sensitive matching as before.</summary>
    private static readonly JsonTypeInfo<List<RecoveryState>> _legacyTypeInfo =
        AsyncResponseJson.GetTypeInfo<List<RecoveryState>>(AsyncResponseJson.Default);

    /// <summary>The envelope's metadata off the chained options — the JsonTypeInfo overloads keep this trim/AOT-clean.</summary>
    private static readonly JsonTypeInfo<StoredRecoveryState> _envelopeTypeInfo =
        AsyncResponseJson.GetTypeInfo<StoredRecoveryState>(_envelopeOptions);

    private static RedisValue Serialize(StoredRecoveryState stored) => JsonSerializer.Serialize(stored, _envelopeTypeInfo);

    /// <summary>
    /// The key TTL: the longest remaining entry lifetime, rounded UP to a whole millisecond.
    /// Redis keeps key expiry in milliseconds, and a TimeSpan that is not a whole number of
    /// seconds goes out as <c>PX</c> with its milliseconds truncated — so a remaining lifetime
    /// under 1 ms (a sub-millisecond TTL, or a surviving sibling about to lapse) was sent as
    /// <c>PX 0</c>, which Redis rejects as an invalid expire time inside the transaction. Rounding
    /// up also keeps the key from ever lapsing before its longest entry.
    /// </summary>
    private static TimeSpan MaxRemaining(List<StoredRegistration> entries, DateTimeOffset nowUtc)
    {
        // Every entry a rewrite carries has its stamp: a value with an entry whose expiry cannot be
        // established is never rewritten (see DeserializeEntriesCore).
        var maxExpiresAtUtc = DateTimeOffset.MinValue;
        foreach (var entry in entries)
        {
            if (entry.ExpiresAtUtc is { } expiresAtUtc && expiresAtUtc > maxExpiresAtUtc)
                maxExpiresAtUtc = expiresAtUtc;
        }

        var remaining = maxExpiresAtUtc - nowUtc;
        var partial = remaining.Ticks % TimeSpan.TicksPerMillisecond;
        return partial > 0 && remaining.Ticks <= TimeSpan.MaxValue.Ticks - TimeSpan.TicksPerMillisecond
            ? TimeSpan.FromTicks(remaining.Ticks - partial + TimeSpan.TicksPerMillisecond)
            : remaining;
    }

    /// <summary>
    /// Deserializes the stored blob; the registration list of the result is never <c>null</c>.
    /// <c>preserveUnreadable</c>: write paths pass true. A read filters out an entry this build cannot INTERPRET (a newer
    /// schema version, a null state, a blank registration id), but a read-modify-write must carry
    /// it through untouched: rewriting the shared blob from the readable subset silently deleted a
    /// sibling registration written by a newer host mid-rolling-upgrade — the write path treating
    /// "unreadable" as "missing", which is exactly what the read path was hardened to refuse.
    /// Expired entries are still pruned either way; those are genuinely gone.
    /// </summary>
    private (StoredRecoveryState Stored, bool Legacy) DeserializeEntries(
        RedisValue value,
        string recoveryKey,
        string correlationId,
        bool logAsError,
        DateTimeOffset nowUtc,
        bool preserveUnreadable = false,
        bool throwOnUnreadableEnvelope = false)
        => DeserializeEntriesCore(value, recoveryKey, correlationId, logAsError, nowUtc, preserveUnreadable, throwOnUnreadableEnvelope, out _);

    /// <summary>
    /// <see cref="DeserializeEntries"/>, also reporting how many unexpired registrations the read
    /// dropped as unreadable — a blob that will not parse at all counts once. The write paths
    /// ignore it: they carry unreadable entries through instead of dropping them.
    /// </summary>
    private (StoredRecoveryState Stored, bool Legacy) DeserializeEntriesCore(
        RedisValue value,
        string recoveryKey,
        string correlationId,
        bool logAsError,
        DateTimeOffset nowUtc,
        bool preserveUnreadable,
        bool throwOnUnreadableEnvelope,
        out int unreadable)
    {
        unreadable = 0;
        var json = value.ToString();
        try
        {
            // Legacy blobs are a bare JSON array of states; enveloped blobs are an object. The
            // first significant character tells the shapes apart without a speculative parse.
            if (IsLegacyShape(json))
            {
                var states = JsonSafety.SafeDeserialize(json, _legacyTypeInfo) ?? [];
                var legacyEntries = new List<StoredRegistration>(states.Count);
                foreach (var state in states)
                {
                    // A legacy entry has no expiry of its own; it lives until the key's TTL, as it
                    // always did (SaveAsync stamps one when it rewrites the blob enveloped).
                    if (preserveUnreadable || IsStateReadable(state, recoveryKey, correlationId))
                        legacyEntries.Add(new StoredRegistration { State = state });
                    else
                        unreadable++;
                }

                return (new StoredRecoveryState { Registrations = legacyEntries }, true);
            }

            var stored = JsonSafety.SafeDeserialize(json, _envelopeTypeInfo);
            if (stored?.Registrations is not { } entries)
            {
                // A JSON null, or an object without the registration list: no build writes either,
                // so it is not an empty value but an unreadable one. Read as "no registrations" it
                // acknowledged the response every registration the key once held was waiting for.
                // Guarded, like every line below: a logging provider that throws would replace the refusal
                // with its own exception, which the ingress answers by failing the waiter.
                SafeLog.Try(
                    (_logger, logAsError, recoveryKey),
                    static s => s._logger.Log(
                        s.logAsError ? LogLevel.Error : LogLevel.Warning,
                        "Recovery state at {RecoveryKey} holds no registration list; refusing it as unreadable.",
                        s.recoveryKey));
                if (throwOnUnreadableEnvelope)
                    throw new RecoveryStateUnreadableException(correlationId, 1);

                unreadable = 1;
                return (new StoredRecoveryState { Registrations = [] }, false);
            }

            // Structure before expiry. Every build that wrote this shape stamped each entry, and a
            // missing stamp deserialized to DateTimeOffset.MinValue — long expired — so the prune
            // below removed the entry as lapsed: a lookup reported it absent and the response was
            // acknowledged, and a save rewrote the key without it. An entry whose expiry cannot be
            // established (or a null entry) is unreadable instead. A read drops it and counts it;
            // a write refuses to rewrite the value at all, since carrying it through would have to
            // invent an expiry for it (see SaveAsync's refusal of an unparseable value).
            var incomplete = 0;
            foreach (var entry in entries)
            {
                if (entry?.ExpiresAtUtc is null)
                    incomplete++;
            }

            if (incomplete > 0)
            {
                SafeLog.Try(
                    (_logger, logAsError, recoveryKey, incomplete),
                    static s => s._logger.Log(
                        s.logAsError ? LogLevel.Error : LogLevel.Warning,
                        "Recovery state at {RecoveryKey} has {Incomplete} registration(s) without an expiry; refusing them as unreadable rather than treating them as expired.",
                        s.recoveryKey,
                        s.incomplete));
                if (preserveUnreadable)
                {
                    if (throwOnUnreadableEnvelope)
                        throw new RecoveryStateUnreadableException(correlationId, incomplete);

                    unreadable = incomplete;
                    return (new StoredRecoveryState { Registrations = [] }, false);
                }

                entries.RemoveAll(static entry => entry?.ExpiresAtUtc is null);
                unreadable = incomplete;
            }

            // An entry past its per-entry expiry is logically gone even while a longer-lived
            // sibling keeps the key alive; surfacing it would fire recovery callbacks for a
            // registration that lapsed long ago. Dropped BEFORE the readability check, so a lapsed
            // entry is gone rather than counted (or logged) as unreadable.
            entries.RemoveAll(entry => entry.ExpiresAtUtc is { } expiresAtUtc && expiresAtUtc <= nowUtc);
            if (!preserveUnreadable)
                unreadable += entries.RemoveAll(entry => !IsStateReadable(entry.State, recoveryKey, correlationId));
            return (stored, false);
        }
        catch (Exception ex) when (ex is JsonException or InvalidDataException)
        {
            // Through JsonSafety, so `ex` is the body-free rebuild (size and position), never the
            // reader's own message: that one appends `Path: $.States[0].Context['<key>']` built
            // from the stored registration's context keys — tenant and auth baggage — and this
            // log line is what carried them into the application log.
            SafeLog.Try(
                (_logger, ex, logAsError, recoveryKey),
                static s =>
                {
                    if (s.logAsError)
                        s._logger.LogError(s.ex, "Failed to deserialize recovery state at {RecoveryKey}.", s.recoveryKey);
                    else
                        s._logger.LogWarning(s.ex, "Unreadable recovery state at {RecoveryKey}; skipping.", s.recoveryKey);
                });

            // The rewrite path must refuse, not overwrite: an empty result here would make
            // SaveAsync commit just the new registration over a blob whose registrations it could
            // not even ENUMERATE, destroying every armed callback the blob held — "unreadable"
            // read as "missing", which is exactly what the read path was hardened to refuse.
            if (throwOnUnreadableEnvelope)
                throw new RecoveryStateUnreadableException(correlationId, 1);

            unreadable = 1;
            return (new StoredRecoveryState { Registrations = [] }, false);
        }
    }

    private static bool IsLegacyShape(string json)
    {
        foreach (var ch in json)
        {
            if (char.IsWhiteSpace(ch))
                continue;
            return ch == '[';
        }

        return false;
    }

    private bool IsStateReadable(RecoveryState? state, string recoveryKey, string correlationId)
    {
        if (state is null || state.RegistrationId == Guid.Empty)
        {
            SafeLog.Try(
                (_logger, recoveryKey),
                static s => s._logger.LogWarning(
                    "Recovery state at {RecoveryKey} has no registration id; rejecting it because it cannot be deleted safely.",
                    s.recoveryKey));
            return false;
        }

        if (!RecoveryStateSchema.IsReadable(state.SchemaVersion))
        {
            SafeLog.Try(
                (_logger, recoveryKey, state.SchemaVersion),
                static s => s._logger.LogWarning(
                    "Recovery state at {RecoveryKey} has unsupported schema version {SchemaVersion} (current: {Current}); rejecting it instead of risking a misinterpreted recovery.",
                    s.recoveryKey, s.SchemaVersion, RecoveryStateSchema.Current));
            return false;
        }

        if (string.Equals(state.CorrelationId, correlationId, StringComparison.Ordinal))
            return true;

        SafeLog.Try(
            (_logger, recoveryKey, Stored: state.CorrelationId, correlationId),
            static s => s._logger.LogWarning(
                "Recovery state at {RecoveryKey} has correlationId {StoredCorrelationId}, expected {CorrelationId}; rejecting it.",
                s.recoveryKey, s.Stored, s.correlationId));
        return false;
    }

    /// <summary>
    /// The stored envelope: an object (legacy blobs were a bare array, which is how the two
    /// shapes are told apart) holding every registration with its own absolute expiry.
    /// </summary>
    internal sealed class StoredRecoveryState
    {
        public List<StoredRegistration>? Registrations { get; set; }

        /// <summary>What a newer version has added here (see <see cref="UnknownRegistrationMembers"/>).</summary>
        [JsonExtensionData]
        public Dictionary<string, JsonElement>? UnknownMembers { get; set; }
    }

    /// <summary>One registration and the absolute expiry of the save that wrote it.</summary>
    internal sealed class StoredRegistration
    {
        public RecoveryState? State { get; set; }

        /// <summary>
        /// Nullable so that a missing stamp is seen as missing rather than read as
        /// <see cref="DateTimeOffset.MinValue"/> (long expired). Every enveloped entry carries one;
        /// only a legacy bare-array entry, which lives until the key's TTL, has none in memory.
        /// The wire form is unchanged.
        /// </summary>
        public DateTimeOffset? ExpiresAtUtc { get; set; }

        /// <summary>What a newer version has added here (see <see cref="UnknownRegistrationMembers"/>).</summary>
        [JsonExtensionData]
        public Dictionary<string, JsonElement>? UnknownMembers { get; set; }
    }
}

/// <summary>
/// Source-generated metadata for the package-local recovery envelope (trim/AOT-safe; Metadata-mode
/// generation with default options serializes the nested <see cref="RecoveryState"/> exactly like
/// the reflection-based path did).
/// </summary>
[JsonSourceGenerationOptions(GenerationMode = JsonSourceGenerationMode.Metadata)]
[JsonSerializable(typeof(RedisRecoveryStateStore.StoredRecoveryState))]
internal sealed partial class RedisChannelJsonContext : JsonSerializerContext;
