using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using AsyncResponse.Internal;

namespace AsyncResponse.Transports.MongoDB;

internal enum MongoDbSubscriberRole
{
    Worker,
    ResponseIngress
}

/// <summary>A claimed MongoDB transport document, decoupled from driver types for dispatch tests.</summary>
/// <remarks>
/// <c>RenewAsync</c> extends the claim's lease (<c>locked_until</c>) by the original lock timeout,
/// fenced on the claim's <c>lock_id</c>, abandoning the attempt when its token fires (the heartbeat
/// bounds every attempt so a hung one is retried inside the lease); it returns <c>false</c> when the fence no longer matches
/// (the lease lapsed and another subscriber re-claimed the document).
/// </remarks>
internal sealed record MongoDbTransportDelivery(
    Guid Id,
    string Queue,
    string Payload,
    IReadOnlyDictionary<string, string> Headers,
    int Attempt,
    Func<ValueTask> AckAsync,
    Func<TimeSpan, ValueTask> NakAsync,
    Func<Exception, bool, CancellationToken, ValueTask<bool>> DeadLetterAsync,
    Func<CancellationToken, ValueTask<bool>> RenewAsync);

/// <summary>Small document adapter for the MongoDB transport queue collection.</summary>
internal sealed class MongoDbTransportStore : IDisposable
{
    private readonly IMongoCollection<MongoTransportMessageDocument> _messages;
    private readonly IMongoCollection<MongoTransportMessageDocument> _leaseMessages;
    private readonly IMongoCollection<BsonDocument> _rawLeaseMessages;
    private readonly MongoDbAsyncResponseTransportOptions _options;
    private readonly ILogger<MongoDbTransportStore>? _logger;
    private readonly FirstUseGate _firstUse = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly IMongoClient? _ownedClient;
    private readonly TimeSpan _writeTimeLimit;
    private bool _created;

    // The index work of the first use. It belongs to the store, not to the caller who came first, and
    // goes on when that one leaves (see FirstUseAsync).
    private Task? _indexWork;

    // How many claims in a row the server has cut short (see TryClaimAsync).
    private int _claimsCutShort;
    private long _lastDeadLetterPruneStamp;
    private readonly IMongoDatabase _database;

    public MongoDbTransportStore(
        IMongoDatabase database,
        IOptions<MongoDbAsyncResponseTransportOptions> options,
        IMongoClient? ownedClient = null,
        ILogger<MongoDbTransportStore>? logger = null,
        IMongoNamespaceRegistry? namespaceRegistry = null)
    {
        _options = options.Value;
        _logger = logger;
        MongoDbTransportOptionsValidator.ValidateCommon(_options);

        // Cross-component collection ownership (DI-hosted stores only): see MongoNamespaceRegistry.
        namespaceRegistry?.Claim(
            MongoNamespaceRegistry.ClusterKey(database),
            database.DatabaseNamespace.DatabaseName,
            "MongoDB transport",
            [(_options.MessageCollection, nameof(_options.MessageCollection))]);

        // The namespace BYTE limit can only be checked here, where the actual database name is
        // first known; a near-limit configuration otherwise passes every static check and fails
        // at the first server operation.
        MongoNamespaceRegistry.ValidateEffectiveNamespace(database, _options.MessageCollection, nameof(_options.MessageCollection));

        _database = database;
        // Pinned to the primary (channel / flow-store parity): a secondaryPreferred client would
        // route the change-stream wake to a lagging secondary, so worker jobs woke at replication
        // lag and delivery quietly degraded to EmptyPollDelay polling.
        //
        // Two write concerns on the one namespace. The INSERTS — the publish upsert and the
        // dead-letter insert — pin a bounded majority (flow-store / channel parity, see
        // MongoWriteConcerns): under an inherited w=1 the primary acknowledged a job — or a
        // durable flow's wake-up — that a failover then rolled back, so a publish the caller saw
        // succeed was simply gone. Everything else — the LEASE writes (claim, renew, NAK) and the
        // DELETES (ack, burial, prune) — pins w=1, keeping the inherited journal: rolling one of
        // them back only returns a document to claimable, exactly as a lapsed lease does (a
        // rolled-back ack reruns the job under the at-least-once contract, a rolled-back burial
        // re-buries onto the same deterministic dead-letter id, whose insert — majority, and
        // written first — cannot be rolled back without the delete after it), so majority buys
        // them nothing, and it cost three things. A claim whose wtimeout lapsed had still
        // stamped attempts+1 on the primary but threw before any delivery existed, so a
        // replication stall of a few LockTimeouts dead-lettered (or, with the DLQ off, deleted)
        // a job that never ran; a claim acknowledged only after the replication wait could return
        // after its own server-stamped lease had expired, with a peer already running the same
        // document; and every settlement held the claim loop for the whole wtimeout, then
        // reported a delete the primary had applied as failed. Pinned, not inherited: the
        // inherited concern is itself majority on most deployments (an Atlas-style w=majority
        // string, or no w at all against a 5.0+ primary-secondary-secondary set), which kept
        // those hazards there.
        var primaryMessages = database.GetCollection<MongoTransportMessageDocument>(_options.MessageCollection)
            .WithReadPreference(ReadPreference.Primary);
        var majority = MongoWriteConcerns.BoundedMajority(database);
        _leaseMessages = primaryMessages.WithWriteConcern(MongoWriteConcerns.PrimaryAcknowledged(database));
        _messages = primaryMessages.WithWriteConcern(majority);
        // The server may answer such a write only once its replication wait has lapsed, and that answer says
        // the write is done (see InsertAsync): no limit must come before it.
        _writeTimeLimit = CommandTimeLimit + majority.WTimeout.GetValueOrDefault();
        // The same namespace, untyped, for the claim and the unreadable-document delete only: the
        // claim reads the stamped document as raw BSON and maps it inside a try (see
        // TryClaimAsync), so a document no class map can read is buried instead of throwing from
        // inside findOneAndUpdate.
        _rawLeaseMessages = database.GetCollection<BsonDocument>(_options.MessageCollection)
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(MongoWriteConcerns.PrimaryAcknowledged(database));
        _ownedClient = ownedClient;
        _lifetimeToken = _lifetime.Token;
    }

    /// <summary>The clock of the time limits on the driver's calls (test seam; see <see cref="CommandTimeLimit"/>).</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>
    /// The time limit of a call that has no better one: what the SQL transports get from their drivers.
    /// <para>
    /// This driver waits for a reply without a limit (its socket timeout is infinite by default). On a
    /// connection that ends without a word, as behind a firewall that forgot it, a call would last until the
    /// operating system gives up, about 15 minutes on Linux, and hold up whatever waits for it: the one
    /// claim loop of a subscriber, the settlement of a finished job. So every call has a limit of its own,
    /// except the index work of the first use, which may take long for good reason. The driver drops the
    /// connection of a call that is given up, so the next call is not handed the dead one.
    /// </para>
    /// </summary>
    private static readonly TimeSpan CommandTimeLimit = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The limit of one batch of the change stream. The server answers a quiet stream about once a second,
    /// with an empty batch, so a stream that says nothing for this long is not quiet but gone.
    /// </summary>
    private static readonly TimeSpan StreamTimeLimit = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How much longer than the server the transport waits for a claim or a write. The server is told their
    /// limit as well (<c>maxTimeMS</c>), because it carries an operation through after its client has hung up.
    /// It ends one at the limit and says so, which is worth waiting for: only then is it certain that nothing
    /// was done.
    /// </summary>
    private static readonly TimeSpan AnswerGrace = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The server's limit for a claim: the lease it asks for. At least 5 s, since a lease of a second or two
    /// says nothing about how long a busy server may need, and at most 5 minutes. For each claim in a row that
    /// the server has cut short it is doubled, up to an hour (see <see cref="TryClaimAsync"/>). A claim whose
    /// answer is lost may still have been taken: the document then comes back when its lease ends, one
    /// delivery attempt poorer.
    /// </summary>
    private static TimeSpan ClaimTimeLimit(TimeSpan lockTimeout, int cutShort)
        => TimeSpan.FromTicks(Math.Min(
            Math.Clamp(lockTimeout.Ticks, 5 * TimeSpan.TicksPerSecond, 5 * TimeSpan.TicksPerMinute) << Math.Min(cutShort, 10),
            TimeSpan.TicksPerHour));

    /// <summary>
    /// Runs one call of the driver under <paramref name="limit"/>. When that lapses, the error also says what
    /// the driver knows of the servers. For a deployment that cannot be reached the driver reports it itself,
    /// but not before its own server selection timeout, 30 s by default, which most limits here do not wait for.
    /// </summary>
    private async Task<T> CallAsync<T>(Func<CancellationToken, Task<T>> call, TimeSpan limit, string what, CancellationToken cancellationToken)
    {
        try
        {
            return await BoundedCall.RunAsync(call, limit, what, cancellationToken, Clock).ConfigureAwait(false);
        }
        catch (TimeoutException ex) when (ex.InnerException is TimeoutException && _database.Client?.Cluster?.Description is { } servers)
        {
            throw new TimeoutException($"{ex.Message} The driver's view of the servers is {servers}.", ex.InnerException);
        }
    }

    /// <summary>
    /// Does the first use's work once: claims the collection, and creates or checks its indexes. Whoever comes
    /// meanwhile waits for the same attempt and shares its failure (see <see cref="FirstUseGate"/>).
    /// </summary>
    public Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
        // Not short-circuited on AutoCreateIndexes/UseOwnershipLedger both being off: the
        // read-only index check still runs once, and _created then keeps this cheap.
        => _created ? Task.CompletedTask : _firstUse.RunAsync(() => _created, FirstUseAsync, cancellationToken);

    private async Task FirstUseAsync(CancellationToken cancellationToken)
    {
        // Persisted cross-host ownership, independent of AutoCreateIndexes: see
        // MongoOwnershipLedger.
        if (_options.UseOwnershipLedger)
        {
            await CallAsync(
                async token =>
                {
                    await MongoOwnershipLedger.ClaimAsync(
                        _database,
                        "MongoDB transport",
                        [(_options.MessageCollection, nameof(_options.MessageCollection))],
                        token).ConfigureAwait(false);
                    return true;
                },
                _writeTimeLimit + AnswerGrace,
                "The MongoDB transport's claim of its collection",
                cancellationToken).ConfigureAwait(false);
        }

        if (!_options.AutoCreateIndexes)
        {
            // Channel / flow-store parity: verify (read-only, warn-only) instead of skipping
            // silently. A missing claim index turned every claim into a full collection scan
            // per poll tick, per subscriber, with no error and no log line.
            await WarnIfClaimIndexMissingAsync(cancellationToken).ConfigureAwait(false);
            _created = true;
            return;
        }

        // On a large collection an index takes as long as it takes, and nothing here needs to wait for that:
        // a publish does not use one, and a claim is only slower without. A failure that comes at once
        // (no right to create indexes, another index in the way) still fails the first use.
        if (_indexWork is not { IsCompleted: false } work)
        {
            work = _indexWork = CreateIndexesAsync(_lifetimeToken);
            // Observed here, for a caller who leaves before it has failed.
            _ = work.ContinueWith(
                static task => _ = task.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        try
        {
            await work.WaitAsync(CommandTimeLimit, Clock, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!work.IsCompleted)
        {
            SafeLog.Try((Logger: _logger, Database: _database.DatabaseNamespace.DatabaseName, _options.MessageCollection), static state => state.Logger?.LogWarning(
                "The MongoDB transport's indexes on {Database}.{Collection} are still being built after {Limit}. Publishing and " +
                "consuming go on meanwhile; until the claim index is ready every claim searches the whole collection.",
                state.Database,
                state.MessageCollection,
                CommandTimeLimit));
            // Before the report, which takes it back when the work fails. By now it may have failed already.
            _created = true;
            _ = ReportIndexWorkAsync(work);
            return;
        }

        _created = true;
    }

    private async Task CreateIndexesAsync(CancellationToken cancellationToken)
    {
        // Through the lease handle's w=1, like the claim itself: createIndexes carries the
        // handle's write concern, so under the bounded majority a host that started
        // during a replication stall could fail EnsureCreated — which every claim runs first —
        // and could not claim through the very stall the lease handle exists to ride out. Index
        // DDL is idempotent, and a build a failover rolled back simply reruns on the next start.
        // An equivalent index under another name — the default-named one the
        // AutoCreateIndexes = false warning prescribes — is accepted (see MongoIndexes).
        await MongoIndexes.CreateOrAcceptEquivalentAsync(
            _leaseMessages,
            new CreateIndexModel<MongoTransportMessageDocument>(
                Builders<MongoTransportMessageDocument>.IndexKeys
                    .Ascending(item => item.Queue)
                    .Ascending(item => item.AvailableAtUtc)
                    .Ascending(item => item.CreatedAtUtc),
                new CreateIndexOptions { Name = $"{_options.MessageCollection}_claim_idx" }),
            replaceConflicting: false,
            cancellationToken).ConfigureAwait(false);
        await MongoIndexes.CreateOrAcceptEquivalentAsync(
            _leaseMessages,
            new CreateIndexModel<MongoTransportMessageDocument>(
                Builders<MongoTransportMessageDocument>.IndexKeys.Ascending(item => item.CreatedAtUtc),
                new CreateIndexOptions { Name = $"{_options.MessageCollection}_created_idx" }),
            replaceConflicting: false,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Says how index work ended that the first use did not wait for. After a failure the next use tries again.</summary>
    private async Task ReportIndexWorkAsync(Task work)
    {
        try
        {
            await work.ConfigureAwait(false);
            SafeLog.Try((Logger: _logger, Database: _database.DatabaseNamespace.DatabaseName, _options.MessageCollection), static state => state.Logger?.LogInformation(
                "The MongoDB transport's indexes on {Database}.{Collection} are ready.",
                state.Database,
                state.MessageCollection));
        }
        catch (Exception) when (_lifetimeToken.IsCancellationRequested)
        {
            // The store was disposed; a build that has begun goes on without it.
        }
        catch (Exception ex)
        {
            _created = false;
            SafeLog.Try((Logger: _logger, Error: ex, Database: _database.DatabaseNamespace.DatabaseName, _options.MessageCollection), static state => state.Logger?.LogWarning(
                state.Error,
                "The MongoDB transport could not create its indexes on {Database}.{Collection}; the next publish or claim tries again. " +
                "Until the claim index exists every claim searches the whole collection.",
                state.Database,
                state.MessageCollection));
        }
    }

    private async Task WarnIfClaimIndexMissingAsync(CancellationToken cancellationToken)
    {
        try
        {
            List<BsonDocument> indexes;
            try
            {
                indexes = await CallAsync(
                    async token =>
                    {
                        using var cursor = await _messages.Indexes.ListAsync(token).ConfigureAwait(false);
                        return await cursor.ToListAsync(token).ConfigureAwait(false);
                    },
                    CommandTimeLimit,
                    "The MongoDB transport's list of its indexes",
                    cancellationToken).ConfigureAwait(false);
            }
            catch (MongoCommandException ex) when (ex.Code == 26)
            {
                // NamespaceNotFound: MongoDB creates the collection bare on the first write —
                // which, with index DDL disabled, is exactly a collection with no claim index.
                indexes = [];
            }

            // Matched by KEY, not by name: operators own the naming of manually provisioned indexes.
            var claimIndexed = indexes.Any(index =>
                index.TryGetValue("key", out var key)
                && key is BsonDocument keys
                && keys.ElementCount > 0
                && string.Equals(keys.GetElement(0).Name, "queue", StringComparison.Ordinal));
            if (!claimIndexed)
            {
                _logger?.LogWarning(
                    "MongoDB collection {Database}.{Collection} has no index leading on 'queue' and AutoCreateIndexes is disabled. " +
                    "Every claim scans the whole collection on every poll tick — performance only; create the claim index " +
                    "(queue, available_at, created_at) or enable AutoCreateIndexes.",
                    _database.DatabaseNamespace.DatabaseName,
                    _options.MessageCollection);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A deployment that cannot even list indexes (no listIndexes privilege, server
            // unreachable at first use) must not lose the actual operation to the check: the
            // caller's own store call surfaces any real connectivity failure. Guarded, because a
            // logging provider that throws lands here too (from the warning above).
            SafeLog.Try((Logger: _logger, Error: ex), static state => state.Logger?.LogDebug(
                state.Error,
                "Skipping index verification for the manually managed MongoDB transport collection; listIndexes was not available."));
        }
    }

    /// <summary>
    /// Publishes a queue document. The caller supplies the id so a retried publish is idempotent —
    /// a duplicate-key insert is treated as success rather than enqueuing the same job twice — and, when it
    /// repeats one, the same <paramref name="session"/> for every attempt (see <see cref="StartSession"/>).
    /// </summary>
    public async Task PublishAsync(
        Guid id,
        string queue,
        string payload,
        IReadOnlyDictionary<string, string>? headers,
        CancellationToken cancellationToken,
        TimeSpan? delay = null,
        IClientSessionHandle? session = null)
    {
        // Read here, before the first await (see DbAmbientTransaction.Current). The driver joins no
        // System.Transactions transaction; the prune keeps to the same rule as in the other stores.
        var ambient = DbAmbientTransaction.Current;
        await InsertAsync(id, queue, payload, headers, deadLetterReason: null, cancellationToken, delay, session).ConfigureAwait(false);

        // The document is committed: nothing after this line may fail the publish. A prune that
        // threw (a connection error, the caller's token firing mid-delete) reported a FAILED
        // publish for a job that is already claimable, and the caller's retry ran it twice. The
        // prune swallows its own failures (see DbDeadLetterPrune).
        await DbDeadLetterPrune.RunIfDueAsync(
            ref _lastDeadLetterPruneStamp,
            _options.DeadLetterRetention,
            PruneDeadLetterBatchAsync,
            _logger,
            "MongoDB",
            ambient,
            _lifetimeToken,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A session for all attempts of one publish; to start one is no round trip. The driver numbers the writes
    /// of a session, and the server refuses one whose number is lower than that of a write it has begun since
    /// (<c>TransactionTooOld</c>). So an attempt that was given up and reaches the server late, held back by the
    /// network or sent once more by the driver itself, cannot re-create a job that a later attempt has brought
    /// and that has been run and acknowledged by then. Numbers need retryable writes, the driver's default, and
    /// a replica set or a sharded cluster; elsewhere the server's time limit is what there is.
    /// </summary>
    internal IClientSessionHandle? StartSession()
        => _database.Client?.StartSession(new ClientSessionOptions { CausalConsistency = false });

    /// <remarks>
    /// Without an index that serves it a claim reads the whole collection, and once that takes longer than the
    /// limit the server ends every claim before it has found a document: the queue would stand still. So the next
    /// one gets twice the time, until one gets through, and the log says what is missing.
    /// </remarks>
    public async Task<MongoDbTransportDelivery?> TryClaimAsync(string queue, TimeSpan lockTimeout, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        MongoTransportMessageDocument claimed;
        Guid lockId;
        while (true)
        {
            lockId = Guid.NewGuid();

            // findOneAndUpdate is atomic per document: of all competing consumers, exactly one
            // observes the document unlocked and stamps its lock_id/locked_until in the same
            // server-side step. Binary (simple) collation pinned on the claim (SQL Server BIN2 /
            // PostgreSQL deterministic-collation parity): the three logical queues share this
            // collection and are told apart by nothing but the queue field, and an operator-created
            // collection with a case- or accent-folding default collation made the worker
            // subscriber claim response documents — which the ingress then dropped and ACKed with
            // no dead-letter record. An explicit simple collation cannot use an index built with a
            // folding one, so correctness costs a scan there; the default (bare) collection is
            // unaffected.
            //
            // The server is told the time limit too: one that is slow rather than gone would go on taking the
            // claims given up here, each at the cost of a delivery attempt, until it buried jobs that never ran.
            var cutShort = Volatile.Read(ref _claimsCutShort);
            var timeLimit = ClaimTimeLimit(lockTimeout, cutShort);
            var started = Clock.GetTimestamp();
            BsonDocument? raw;
            try
            {
                raw = await CallAsync(
                    token => _rawLeaseMessages.FindOneAndUpdateAsync(
                        BuildClaimFilter(queue),
                        BuildClaimUpdate(lockId, lockTimeout),
                        new FindOneAndUpdateOptions<BsonDocument>
                        {
                            Sort = ClaimSort,
                            ReturnDocument = ReturnDocument.After,
                            Collation = Collation.Simple,
                            MaxTime = timeLimit
                        },
                        token),
                    timeLimit + AnswerGrace,
                    "The MongoDB transport's claim",
                    cancellationToken).ConfigureAwait(false);
            }
            catch (MongoExecutionTimeoutException ex) when (Clock.GetElapsedTime(started) >= timeLimit / 2)
            {
                // It did use its time (a refusal that comes at once is left to the subscriber's backoff), and
                // nothing was claimed.
                Interlocked.CompareExchange(ref _claimsCutShort, cutShort + 1, cutShort);
                SafeLog.Try((Self: this, Error: ex, Queue: queue, Limit: timeLimit, Next: ClaimTimeLimit(lockTimeout, cutShort + 1)), static state => state.Self._logger?.LogWarning(
                    state.Error,
                    "A claim on MongoDB queue {Queue} searched {Database}.{Collection} for {Limit} without finding its document, and the server " +
                    "ended it; the next one gets {NextLimit}. Usually no index serves the claim: create one on (queue, available_at, created_at) " +
                    "with the simple collation. Until then the queue is consumed only as fast as the collection can be searched.",
                    state.Queue,
                    state.Self._database.DatabaseNamespace.DatabaseName,
                    state.Self._options.MessageCollection,
                    state.Limit,
                    state.Next));
                continue;
            }

            var took = Clock.GetElapsedTime(started);
            if (cutShort > 0 && took < ClaimTimeLimit(lockTimeout, cutShort: 0))
                Interlocked.CompareExchange(ref _claimsCutShort, 0, cutShort);
            if (raw is null)
                return null;

            // Mapped HERE, inside a try, not by the driver inside findOneAndUpdate. Queue documents
            // can be written by foreign producers (the documented reply-target contract), and a
            // field the class map cannot read — a driver-generated ObjectId _id (every Mongo
            // driver's default), a payload written as an embedded document, any future mistyped
            // field — threw FormatException AFTER the server had stamped attempts+1/lock_id and
            // before any delivery existed: the document could never reach the failure handler or
            // the dead-letter queue, so it was re-claimed every LockTimeout forever, faulting the
            // subscriber each time. It cannot succeed on any attempt, so it is buried on sight —
            // fenced by the lock_id this claim just stamped, which needs no typed _id — and the
            // claim moves on to the next document.
            try
            {
                claimed = BsonSerializer.Deserialize<MongoTransportMessageDocument>(raw);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await BuryUnreadableAsync(raw, lockId, lockTimeout, queue, ex).ConfigureAwait(false);
                continue;
            }

            // The lease began when the server started to search, not when it answered. After a third of it the
            // heartbeat would renew it, so a claim that took longer is renewed before its job starts, which also
            // shows whether a peer has taken the document over: then it is that one's, and the next is claimed.
            if (took < lockTimeout / 3
                || await CallAsync(
                    token => RenewLeaseAsync(claimed.Id, lockId, lockTimeout, token).AsTask(),
                    CommandTimeLimit,
                    "The MongoDB transport's confirmation of a claim",
                    cancellationToken).ConfigureAwait(false))
            {
                break;
            }
        }

        // Indexer, not the copying constructor: documents can be written by foreign producers, and
        // BSON legally carries field names differing only in case — the constructor's internal Add
        // would throw AFTER the claim already stamped attempts+1/lock_id, before any delivery
        // exists, so the document could never reach HandleFailureAsync or dead-letter: an
        // unkillable poison document that tears down the subscriber on every re-claim. Last-wins,
        // matching the ASB/SQS receive adapters.
        IReadOnlyDictionary<string, string> headers;
        if (claimed.Headers is null)
        {
            headers = EmptyHeaders;
        }
        else
        {
            var copied = new Dictionary<string, string>(claimed.Headers.Count, StringComparer.OrdinalIgnoreCase);
            foreach (var pair in claimed.Headers)
                copied[pair.Key] = pair.Value;
            headers = copied;
        }

        var limits = new DbSettlementLimits(lockTimeout);
        return new MongoDbTransportDelivery(
            claimed.Id,
            claimed.Queue,
            claimed.Payload,
            headers,
            claimed.Attempts,
            () => AckAsync(claimed.Id, lockId, limits),
            delay => NakAsync(claimed.Id, lockId, limits, delay),
            (exception, deleteOriginal, token) => DeadLetterAsync(claimed.Id, lockId, limits, queue, claimed.Payload, headers, exception, deleteOriginal, token),
            token => RenewLeaseAsync(claimed.Id, lockId, lockTimeout, token));
    }

    /// <summary>
    /// Claim order: due time first, then arrival — the claim index's own key order
    /// (<c>queue, available_at, created_at</c>), so the index walks the queue's due documents in
    /// order and the first unlocked one ends the scan (PostgreSQL / SQL Server parity). The
    /// former <c>created_at</c> sort sat behind a range on <c>available_at</c>, which breaks the
    /// index order: every claim sorted all of the queue's due documents in memory to take one —
    /// draining a backlog was quadratic — and a NAKed or delayed document jumped ahead of
    /// everything published while it waited. Documents written by earlier builds carry an epoch
    /// <c>available_at</c> and simply sort first.
    /// </summary>
    internal static readonly SortDefinition<BsonDocument> ClaimSort =
        Builders<BsonDocument>.Sort.Ascending("available_at").Ascending("created_at");

    /// <summary>
    /// Claim filter: available and not (still) locked, evaluated against the server clock
    /// (<c>$$NOW</c>) so publisher/consumer clock skew never fences messages in or out.
    /// A missing <c>locked_until</c> compares as null and therefore as expired.
    /// </summary>
    internal static FilterDefinition<BsonDocument> BuildClaimFilter(string queue)
        => Builders<BsonDocument>.Filter.Eq("queue", queue)
           & new BsonDocumentFilterDefinition<BsonDocument>(new BsonDocument(
               "$expr",
               new BsonDocument("$and", new BsonArray
               {
                   new BsonDocument("$lte", new BsonArray { "$available_at", "$$NOW" }),
                   new BsonDocument("$or", new BsonArray
                   {
                       new BsonDocument("$eq", new BsonArray { "$locked_until", BsonNull.Value }),
                       new BsonDocument("$lte", new BsonArray { "$locked_until", "$$NOW" })
                   })
               })));

    /// <remarks>
    /// <c>attempts</c> goes through <c>$convert</c> (onError/onNull 0), not a bare <c>$add</c>: a
    /// foreign producer's non-numeric <c>attempts</c> made the server-side update itself fail, so
    /// the document was never locked, stayed at the head of the claim order, and every claim of
    /// the whole queue failed behind it.
    /// </remarks>
    internal static UpdateDefinition<BsonDocument> BuildClaimUpdate(Guid lockId, TimeSpan lockTimeout)
        => Builders<BsonDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["attempts"] = new BsonDocument("$add", new BsonArray
                {
                    new BsonDocument("$convert", new BsonDocument
                    {
                        ["input"] = "$attempts",
                        ["to"] = "int",
                        ["onError"] = 0,
                        ["onNull"] = 0
                    }),
                    1
                }),
                ["locked_until"] = new BsonDocument("$add", new BsonArray { "$$NOW", lockTimeout.TotalMilliseconds }),
                ["lock_id"] = new BsonBinaryData(lockId, GuidRepresentation.Standard)
            })
        });

    /// <summary>
    /// Buries a claimed document the class map cannot read (see <see cref="TryClaimAsync"/>) and
    /// removes it under the <c>lock_id</c> this claim stamped. The dead-letter copy keeps what can
    /// be kept — the payload (as-is when it is a string, as JSON otherwise), the headers (read
    /// leniently), the reason, and the raw <c>_id</c> — under an id derived from the raw
    /// <c>_id</c>, so a crash between the insert and the delete re-buries onto the same document
    /// (the same insert-first idempotency as <see cref="DeadLetterAsync"/>). Settlement runs on
    /// <see cref="CancellationToken.None"/>: burying a poison document must not be abandoned
    /// half-done by a shutdown. A failure propagates like any claim failure; the lease lapses and
    /// the next claim buries it again. The Error is logged after the burial, through a guard: a
    /// throwing logging provider must not abort a burial half-done. A burial that fails logs the
    /// document and why it could not be read before the failure propagates, so a burial that
    /// fails on every claim (a dead-letter copy over the document size limit) still names it.
    /// </summary>
    private async Task BuryUnreadableAsync(BsonDocument raw, Guid lockId, TimeSpan lockTimeout, string queue, Exception error)
    {
        var rawId = raw.GetValue("_id", BsonNull.Value);
        try
        {
            await BuryUnreadableCoreAsync(raw, rawId, lockId, lockTimeout, queue, error).ConfigureAwait(false);
        }
        catch (Exception buryFailure)
        {
            SafeLog.Try(
                (Logger: _logger, ReadError: DbDeadLetterReason.For(error), Failure: buryFailure, DocumentId: rawId.ToString(), Queue: queue),
                static state => state.Logger?.LogError(
                    state.Failure,
                    "MongoDB transport document {DocumentId} on queue {Queue} could not be read as a transport message ({ReadError}), and burying it failed; it stays claimed until its lease lapses and the next claim buries it again.",
                    state.DocumentId,
                    state.Queue,
                    state.ReadError));
            throw;
        }
    }

    private async Task BuryUnreadableCoreAsync(BsonDocument raw, BsonValue rawId, Guid lockId, TimeSpan lockTimeout, string queue, Exception error)
    {
        var reason = $"The document could not be read as a transport message: {DbDeadLetterReason.For(error)}";

        if (_options.DeadLetterEnabled)
        {
            var payload = raw.GetValue("payload", BsonNull.Value) switch
            {
                { IsString: true } text => text.AsString,
                { IsBsonNull: true } => "",
                var other => other.ToJson()
            };

            // Indexer copy: case-variant duplicate keys are legal BSON (see TryClaimAsync).
            var deadHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (LenientTransportHeaderSerializer.Materialize(raw.GetValue("headers", BsonNull.Value)) is { } headers)
            {
                foreach (var pair in headers)
                    deadHeaders[pair.Key] = pair.Value;
            }

            deadHeaders["AR-DeadLetter-Reason"] = Sanitize(reason);
            deadHeaders["AR-DeadLetter-Source-Queue"] = queue;
            deadHeaders["AR-DeadLetter-Source-Id"] = rawId.ToString() ?? "";
            await InsertAsync(UnreadableDeadLetterId(rawId), _options.DeadLetterQueue, payload, deadHeaders, reason, CancellationToken.None).ConfigureAwait(false);
        }

        // By _id, the one of the two that is indexed: a delete on lock_id alone would read the whole
        // collection, dead letters kept for good included, for every unreadable document. lock_id
        // is the fence.
        await CallAsync(
            token => _rawLeaseMessages.DeleteOneAsync(
                new BsonDocument
                {
                    ["_id"] = rawId,
                    ["lock_id"] = new BsonBinaryData(lockId, GuidRepresentation.Standard)
                },
                token),
            new DbSettlementLimits(lockTimeout).Next(),
            "The MongoDB transport's removal of an unreadable document",
            CancellationToken.None).ConfigureAwait(false);

        SafeLog.Try(() =>
        {
            if (_options.DeadLetterEnabled)
            {
                _logger?.LogError(
                    error,
                    "MongoDB transport document {DocumentId} on queue {Queue} could not be read as a transport message; dead-lettered it without executing it.",
                    rawId.ToString(),
                    queue);
            }
            else
            {
                _logger?.LogError(
                    error,
                    "MongoDB transport document {DocumentId} on queue {Queue} could not be read as a transport message; removed it without executing it (DeadLetterEnabled is false, so no dead-letter copy was written).",
                    rawId.ToString(),
                    queue);
            }
        });
    }

    /// <summary>
    /// Deterministic dead-letter id for an UNREADABLE source document, derived from its raw
    /// <c>_id</c> bytes (whatever their BSON type) — the counterpart of <see cref="DeadLetterId"/>.
    /// </summary>
    internal static Guid UnreadableDeadLetterId(BsonValue rawId)
    {
        var prefix = Encoding.UTF8.GetBytes("asyncresponse:deadletter:raw:");
        var idBytes = new BsonDocument("_id", rawId).ToBson();
        var input = new byte[prefix.Length + idBytes.Length];
        prefix.CopyTo(input, 0);
        idBytes.CopyTo(input, prefix.Length);
        return new Guid(SHA256.HashData(input).AsSpan(0, 16));
    }

    public async IAsyncEnumerable<MongoDbTransportDelivery> ClaimBatchAsync(
        string queue,
        int batchSize,
        TimeSpan lockTimeout,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        for (var i = 0; i < batchSize; i++)
        {
            var delivery = await TryClaimAsync(queue, lockTimeout, cancellationToken).ConfigureAwait(false);
            if (delivery is null)
                yield break;
            yield return delivery;
        }
    }

    private async Task InsertAsync(
        Guid id,
        string queue,
        string payload,
        IReadOnlyDictionary<string, string>? headers,
        string? deadLetterReason,
        CancellationToken cancellationToken,
        TimeSpan? delay = null,
        IClientSessionHandle? session = null)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // findOneAndUpdate, because it is the write that takes a limit for the server. Without one, a server that
        // is slow rather than gone would get round to a write given up here when the job that its repetition
        // brought has run and been acknowledged, and would create it anew.
        var filter = Builders<MongoTransportMessageDocument>.Filter.Eq(item => item.Id, id);
        var update = BuildInsertPipeline(queue, payload, headers, deadLetterReason, delay);
        var options = new FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>
        {
            IsUpsert = true,
            Projection = Builders<MongoTransportMessageDocument>.Projection.Include(item => item.Id),
            MaxTime = _writeTimeLimit
        };
        try
        {
            await CallAsync(
                token => session is null
                    ? _messages.FindOneAndUpdateAsync(filter, update, options, token)
                    : _messages.FindOneAndUpdateAsync(session, filter, update, options, token),
                _writeTimeLimit + AnswerGrace,
                "The MongoDB transport's write of a queue document",
                cancellationToken).ConfigureAwait(false);
        }
        catch (MongoCommandException ex) when (ex.Code is 11000 or 11001 or 12582)
        {
            // Two concurrent upserts of one id can both attempt the insert; the loser's
            // duplicate-key error is the outcome the caller asked for (a retried publish found the
            // document already present): idempotent success.
        }
        catch (Exception ex) when (MongoWriteConcerns.IsReplicationTimeout(ex) || IsReplicationWaitCutShort(ex))
        {
            // The upsert applied on the primary — subscribers claim from there, so the job will
            // run — and only its majority acknowledgement timed out. Reporting it failed made the
            // caller re-publish under a new id (the flow engine re-parks the same way): the job ran
            // twice, and a burial logged "no dead-letter copy" for a copy that exists. A same-id
            // retry is no safer: a subscriber can claim, run and ack (delete) the document inside
            // the retry window, and the upsert's $ifNull defaults then re-create it. So it counts
            // as written; what it gives up is the majority guarantee, which the warning says. (Static
            // state form: a capturing lambda would allocate its closure on every publish — the
            // parameters it captures are in scope from method entry.)
            SafeLog.Try((Logger: _logger, Error: ex, Id: id, Queue: queue), static state => state.Logger?.LogWarning(
                state.Error,
                "MongoDB transport document {MessageId} on queue {Queue} was written on the primary, but its majority acknowledgement " +
                "timed out; treating it as written rather than risking a duplicate. A failover before it replicates can still roll it " +
                "back — restore the replica set's secondaries (or remove the arbiter) rather than lowering the write concern.",
                state.Id,
                state.Queue));
        }
    }

    /// <summary>
    /// Whether the server's time limit (<c>maxTimeMS</c>) ended the wait for the majority rather than the write:
    /// the reply then says that the write is done, and <c>MaxTimeMSExpired</c> in the place of a lapsed
    /// <c>wtimeout</c>. A write that was itself ended by the limit fails as a whole.
    /// </summary>
    private static bool IsReplicationWaitCutShort(Exception exception)
        => exception is MongoWriteConcernException { WriteConcernResult.Response: { } response }
           && response.TryGetValue("writeConcernError", out var error)
           && error is BsonDocument details
           && details.TryGetValue("code", out var code)
           && code.IsNumeric
           && code.ToInt32() == 50;

    /// <summary>
    /// Upsert pipeline for a queue document. <c>available_at</c> and <c>created_at</c> — the claim
    /// <see cref="ClaimSort"/> keys, and <c>created_at</c> the dead-letter prune cutoff — are
    /// stamped from the SERVER clock (<c>$$NOW</c>), matching the claim/renew/NAK updates: a
    /// behind-clock publisher's client stamp would otherwise sort its rows permanently to the
    /// queue head and shift them across the prune boundary. <c>$ifNull</c> keeps the first
    /// (server-stamped) values when a publish retry finds the document already present, and a
    /// retry must not reset a claimed document's attempts or lease either — those fields are left
    /// alone entirely.
    /// </summary>
    /// <remarks>
    /// "Available immediately on arrival" stamps <c>$$NOW</c>, the SQL stores'
    /// <c>available_at DEFAULT now()</c>: the claim filter's <c>$lte</c> against its own
    /// <c>$$NOW</c> admits it at once, and it takes its arrival place in the claim order. (It
    /// stamped epoch before, which under an <c>available_at</c>-first order would starve every
    /// due NAKed or delayed document behind a steady stream of immediate ones.) A DELAYED
    /// publish computes its due time server-relative (<c>$$NOW + delay</c>), mirroring the NAK
    /// update, so client clock skew cannot shift it. User-supplied strings ride inside
    /// <c>$literal</c>: in a pipeline expression a plain string beginning with <c>$</c> would
    /// otherwise be read as a field path or variable.
    /// </remarks>
    internal static UpdateDefinition<MongoTransportMessageDocument> BuildInsertPipeline(
        string queue,
        string payload,
        IReadOnlyDictionary<string, string>? headers,
        string? deadLetterReason,
        TimeSpan? delay)
    {
        var headerArray = new BsonArray();
        if (headers is not null)
        {
            foreach (var pair in headers)
                headerArray.Add(new BsonDocument { ["k"] = pair.Key, ["v"] = pair.Value });
        }

        return Builders<MongoTransportMessageDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["queue"] = new BsonDocument("$literal", queue),
                ["payload"] = new BsonDocument("$literal", payload),
                ["headers"] = new BsonDocument("$ifNull", new BsonArray { "$headers", new BsonDocument("$literal", headerArray) }),
                ["created_at"] = new BsonDocument("$ifNull", new BsonArray { "$created_at", "$$NOW" }),
                ["available_at"] = new BsonDocument("$ifNull", new BsonArray
                {
                    "$available_at",
                    delay is { } pending
                        ? new BsonDocument("$add", new BsonArray { "$$NOW", pending.TotalMilliseconds })
                        : (BsonValue)"$$NOW"
                }),
                ["attempts"] = new BsonDocument("$ifNull", new BsonArray { "$attempts", 0 }),
                ["dead_letter_reason"] = new BsonDocument("$ifNull", new BsonArray
                {
                    "$dead_letter_reason",
                    deadLetterReason is null ? BsonNull.Value : new BsonDocument("$literal", deadLetterReason)
                })
            })
        });
    }

    private async ValueTask AckAsync(Guid id, Guid lockId, DbSettlementLimits limits)
        => await CallAsync(
            token => _leaseMessages.DeleteOneAsync(ClaimedBy(id, lockId), token),
            limits.Next(),
            "The MongoDB transport's ACK",
            CancellationToken.None).ConfigureAwait(false);

    private async ValueTask NakAsync(Guid id, Guid lockId, DbSettlementLimits limits, TimeSpan delay)
        => await CallAsync(
            token => _leaseMessages.UpdateOneAsync(ClaimedBy(id, lockId), BuildNakUpdate(delay), options: null, token),
            limits.Next(),
            "The MongoDB transport's release of a claim",
            CancellationToken.None).ConfigureAwait(false);

    /// <summary>The document for as long as the claim that took it under <paramref name="lockId"/> is the last one.</summary>
    private static FilterDefinition<MongoTransportMessageDocument> ClaimedBy(Guid id, Guid lockId)
        => Builders<MongoTransportMessageDocument>.Filter.Eq(item => item.Id, id)
           & Builders<MongoTransportMessageDocument>.Filter.Eq(item => item.LockId, lockId);

    // The token is the heartbeat's per-attempt bound: the driver's socket timeout is infinite by
    // default, so a renew hung on a dead connection or a failover never came back and the lease
    // lapsed before the short-backoff retry ever ran.
    private async ValueTask<bool> RenewLeaseAsync(Guid id, Guid lockId, TimeSpan lockTimeout, CancellationToken cancellationToken)
    {
        var result = await _leaseMessages.UpdateOneAsync(
            ClaimedBy(id, lockId),
            BuildRenewUpdate(lockTimeout),
            options: null,
            cancellationToken).ConfigureAwait(false);
        return result.MatchedCount > 0;
    }

    /// <summary>
    /// Fenced lease renewal: extends <c>locked_until</c> from the server clock (<c>$$NOW</c>) only
    /// while the claim's <c>lock_id</c> fence still matches, mirroring the claim update.
    /// </summary>
    internal static UpdateDefinition<MongoTransportMessageDocument> BuildRenewUpdate(TimeSpan lockTimeout)
        => Builders<MongoTransportMessageDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["locked_until"] = new BsonDocument("$add", new BsonArray { "$$NOW", lockTimeout.TotalMilliseconds })
            })
        });

    internal static UpdateDefinition<MongoTransportMessageDocument> BuildNakUpdate(TimeSpan delay)
        => Builders<MongoTransportMessageDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["available_at"] = new BsonDocument("$add", new BsonArray { "$$NOW", delay.TotalMilliseconds }),
                ["locked_until"] = BsonNull.Value,
                ["lock_id"] = BsonNull.Value
            })
        });

    private async ValueTask<bool> DeadLetterAsync(
        Guid id,
        Guid lockId,
        DbSettlementLimits limits,
        string sourceQueue,
        string payload,
        IReadOnlyDictionary<string, string> headers,
        Exception exception,
        bool deleteOriginal,
        CancellationToken cancellationToken)
    {
        if (!_options.DeadLetterEnabled)
        {
            if (deleteOriginal)
                await AckAsync(id, lockId, limits).ConfigureAwait(false);
            return true;
        }

        var reason = DbDeadLetterReason.For(exception);
        var deadHeaders = new Dictionary<string, string>(headers, StringComparer.OrdinalIgnoreCase)
        {
            ["AR-DeadLetter-Reason"] = Sanitize(reason),
            ["AR-DeadLetter-Source-Queue"] = sourceQueue
        };

        try
        {
            if (!deleteOriginal)
            {
                // The early ACK already deleted the document, so this copy is the job's only record
                // and nothing comes back to write it later: a transient fault is retried like a
                // publish. One id for every attempt, so a retry after a lost reply cannot write a
                // second copy.
                var copyId = Guid.NewGuid();
                return await MongoDbTransportRetry.ExecuteAsync(
                    async token =>
                    {
                        await InsertAsync(copyId, _options.DeadLetterQueue, payload, deadHeaders, reason, token).ConfigureAwait(false);
                        return true;
                    },
                    _options.PublishMaxAttempts,
                    _options.PublishRetryBaseDelay,
                    _options.PublishRetryMaxDelay,
                    cancellationToken).ConfigureAwait(false);
            }

            // MongoDB has no cross-document transaction we can rely on here (the transport must also
            // work on standalone servers), so the DLQ insert uses an id derived deterministically
            // from the source document: if a crash lands between the insert and the delete, the
            // redelivered message dead-letters onto the same id and the duplicate-key insert is
            // swallowed — the DLQ never accumulates copies of one poison message. Insert stays
            // FIRST for that reason: delete-first would lose the message outright in the same window.
            var deadLetterId = DeadLetterId(id);
            await InsertAsync(deadLetterId, _options.DeadLetterQueue, payload, deadHeaders, reason, cancellationToken).ConfigureAwait(false);

            // ...but the burial only counts if the fenced delete matched. A stale claim (the lease
            // lapsed and a peer re-claimed the document) must no-op here exactly as the fenced ack
            // and NAK do. The DLQ copy written a moment ago is deliberately NOT compensated away:
            // the deterministic id means a peer that also reached the cap buried into the SAME
            // document, so deleting it here erased the peer's just-logged burial and the message
            // vanished from both the live queue and the DLQ. The worst a kept copy can be is a
            // spurious DLQ entry for a message whose new owner later succeeds — visible, prunable
            // by dead-letter retention, and strictly better than losing the only record. (The SQL
            // siblings avoid the dilemma by making delete+insert one atomic statement; standalone
            // MongoDB has no equivalent.)
            var removed = await CallAsync(
                token => _leaseMessages.DeleteOneAsync(ClaimedBy(id, lockId), token),
                limits.Next(),
                "The MongoDB transport's removal of a dead-lettered document",
                CancellationToken.None).ConfigureAwait(false);

            if (removed.DeletedCount == 0)
            {
                SafeLog.Try(() => _logger?.LogWarning(
                    "MongoDB dead-letter for message {MessageId} from queue {SourceQueue} no-opped: the claim's lease had lapsed and the document was re-claimed. The dead-letter copy is kept in case the burial raced a peer's.",
                    id,
                    sourceQueue));
                return false;
            }

            return true;
        }
        catch (Exception ex)
        {
            // Callers decide the redelivery consequence from the false return; log the cause here so
            // a failing dead-letter write is never silent (guarded: a throwing logging provider
            // must not turn that false into an exception).
            SafeLog.Try(() => _logger?.LogError(
                ex,
                "Failed to write MongoDB dead-letter document for message {MessageId} from queue {SourceQueue}.",
                id,
                sourceQueue));
            return false;
        }
    }

    /// <summary>
    /// Watches the queue collection with a change stream and invokes
    /// <paramref name="onNotification"/> whenever a document is inserted into
    /// <paramref name="queue"/>. Runs until cancellation or a stream error; callers treat the wake
    /// as an optimization over <see cref="MongoDbSubscriberOptions.EmptyPollDelay"/> polling.
    /// <paramref name="onWatching"/> runs once the stream is open: it has no resume point, so it
    /// never reports a document inserted before that. A stream whose connection has gone silent ends with a
    /// <see cref="TimeoutException"/> (see <see cref="StreamTimeLimit"/>).
    /// </summary>
    public async Task WatchQueueAsync(string queue, Func<Task> onNotification, CancellationToken cancellationToken, Action? onWatching = null)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        using var cursor = await CallAsync(
            token => _messages.WatchAsync(BuildQueueWatchPipeline(queue), cancellationToken: token),
            CommandTimeLimit,
            "The opening of the MongoDB transport's change stream",
            cancellationToken).ConfigureAwait(false);
        onWatching?.Invoke();
        while (await CallAsync(
            cursor.MoveNextAsync,
            StreamTimeLimit,
            "The wait for an answer from the MongoDB transport's change stream",
            cancellationToken).ConfigureAwait(false))
        {
            foreach (var change in cursor.Current)
            {
                if (IsClaimableOnArrival(change?.BackingDocument))
                    await onNotification().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Whether an insert event's document was claimable when it was written — whether waking the
    /// queue's subscribers for it can find anything. A DELAYED publish (a durable-flow timer, a
    /// redelay hop, a user's delayed enqueue) woke every subscriber of the queue on every process
    /// for a document none of them could claim yet; the claim poll picks it up once it is due
    /// (as it picks up a NAKed document, whose update is no insert and never woke anyone). The event's
    /// <c>clusterTime</c> is the server's write time at second resolution, hence the slack: an
    /// immediate publish stamps <c>available_at</c> with its own <c>$$NOW</c>, within that second.
    /// Read from the raw event, never through the typed full document: a foreign producer's
    /// document the class map cannot read must not tear the watch down. Anything missing or
    /// mistyped reads as claimable — an extra wake costs one empty claim, a skipped one a poll.
    /// </summary>
    internal static bool IsClaimableOnArrival(BsonDocument? change)
        => !(change is not null
             && change.TryGetValue("clusterTime", out var clusterTime)
             && clusterTime is BsonTimestamp writtenAt
             && change.TryGetValue("fullDocument", out var fullDocument)
             && fullDocument is BsonDocument document
             && document.TryGetValue("available_at", out var availableAt)
             && availableAt is BsonDateTime due
             && due.MillisecondsSinceEpoch > (writtenAt.Timestamp * 1000L) + (long)WakeSlack.TotalMilliseconds);

    /// <summary>One second, the resolution of an event's <c>clusterTime</c> (see <see cref="IsClaimableOnArrival"/>).</summary>
    private static readonly TimeSpan WakeSlack = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Change-stream pipeline for queue wakes: a <c>$match</c> on inserts into one logical queue,
    /// then a <c>$project</c> down to what <see cref="IsClaimableOnArrival"/> reads — the event's
    /// <c>clusterTime</c> and the document's <c>available_at</c> (plus its operation type and the
    /// <c>_id</c> resume token, which an inclusion projection keeps implicitly). Every subscriber
    /// process of the queue holds a watch, and without the projection each insert event carried
    /// the whole job — payload and headers — to every one of them just to read one date: payload ×
    /// processes of egress on every publish (the channel's own wake stream projects for the same
    /// reason).
    /// </summary>
    internal static PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>> BuildQueueWatchPipeline(string queue)
        => new EmptyPipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>>()
            .Match(new BsonDocument("$and", new BsonArray
            {
                new BsonDocument("operationType", "insert"),
                new BsonDocument("fullDocument.queue", queue)
            }))
            .Project(new BsonDocumentProjectionDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>(
                new BsonDocument
                {
                    ["operationType"] = 1,
                    ["clusterTime"] = 1,
                    ["fullDocument.available_at"] = 1
                }));

    /// <summary>Returns <c>true</c> when the server rejected the change stream itself (not a transient cursor error).</summary>
    internal static bool IsChangeStreamUnsupported(Exception exception)
        => exception is MongoCommandException commandException
           && (commandException.Code == 40573
               || commandException.Message.Contains("only supported on replica sets", StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// One batch of the dead-letter retention prune (<see cref="DbDeadLetterPrune"/> throttles,
    /// budgets and guards the drain): the ids of at most <see cref="OpportunisticPrune.BatchSize"/>
    /// eligible documents, then one <c>deleteMany</c> of those ids — the PostgreSQL
    /// (<c>ctid … LIMIT</c>) and SQL Server (<c>DELETE TOP</c>) shape. A single unbounded
    /// <c>deleteMany</c> was the whole drain in one statement: the first publish after
    /// <c>DeadLetterRetention</c> was enabled over a large retained backlog waited for all of it
    /// (with no socket timeout by default), and the drain's budget, checked between batches,
    /// never applied.
    /// </summary>
    private async Task<int> PruneDeadLetterBatchAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        // Same binary collation as the claim, on the lookup and the delete alike: under a folding
        // collection collation this prune matched live-queue documents whose name differed only
        // by case. The delete re-applies the eligibility filter to the ids it was handed.
        var eligible = BuildDeadLetterPruneFilter(_options.DeadLetterQueue, retention);
        var ids = await CallAsync(
            token => _leaseMessages.Find(eligible, new FindOptions { Collation = Collation.Simple })
                .Project(item => item.Id)
                .Limit(OpportunisticPrune.BatchSize)
                .ToListAsync(token),
            CommandTimeLimit,
            "The MongoDB transport's search for expired dead letters",
            cancellationToken).ConfigureAwait(false);
        if (ids.Count == 0)
            return 0;

        var result = await CallAsync(
            token => _leaseMessages.DeleteManyAsync(
                Builders<MongoTransportMessageDocument>.Filter.In(item => item.Id, ids) & eligible,
                new DeleteOptions { Collation = Collation.Simple },
                token),
            CommandTimeLimit,
            "The MongoDB transport's removal of expired dead letters",
            cancellationToken).ConfigureAwait(false);
        return result.IsAcknowledged ? (int)result.DeletedCount : 0;
    }

    /// <summary>
    /// Prune filter: age is evaluated ENTIRELY on the server clock — <c>$$NOW</c> against the
    /// server-stamped <c>created_at</c> — mirroring the claim filter. Comparing an app-clock
    /// cutoff against another instance's stamp mixes two clocks: a pruner running behind the
    /// publisher deletes fresh dead letters on arrival, destroying the forensic record of a
    /// poison message, and one running ahead keeps them past retention.
    /// </summary>
    internal static FilterDefinition<MongoTransportMessageDocument> BuildDeadLetterPruneFilter(string deadLetterQueue, TimeSpan retention)
        => Builders<MongoTransportMessageDocument>.Filter.Eq(item => item.Queue, deadLetterQueue)
           & new BsonDocumentFilterDefinition<MongoTransportMessageDocument>(new BsonDocument(
               "$expr",
               new BsonDocument("$lt", new BsonArray
               {
                   "$created_at",
                   new BsonDocument("$subtract", new BsonArray { "$$NOW", retention.TotalMilliseconds })
               })));

    /// <summary>
    /// Deterministic dead-letter document id for a source message: the same poison message always
    /// maps to the same DLQ id, making the insert-then-delete pair idempotent under crash-redelivery.
    /// </summary>
    internal static Guid DeadLetterId(Guid sourceId)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes($"asyncresponse:deadletter:{sourceId:N}"));
        return new Guid(hash.AsSpan(0, 16));
    }

    private static string Sanitize(string value) => value.Replace('\r', ' ').Replace('\n', ' ');

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(0, StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Ends a prune that outlived its publish, and disposes the Mongo client when the store created
    /// (and therefore owns) it.
    /// </summary>
    public void Dispose()
    {
        if (_lifetime.IsCancellationRequested)
            return;

        _lifetime.Cancel();
        _lifetime.Dispose();
        _firstUse.Dispose();
        (_ownedClient as IDisposable)?.Dispose();
    }
}

/// <remarks>
/// [BsonIgnoreExtraElements] is load-bearing, not tidiness. Queue documents can be written by
/// foreign producers (the documented reply-target consumer) and by newer builds mid-rolling-deploy,
/// and the driver's default is to THROW FormatException for any element outside this class map.
/// That throw lands after findOneAndUpdate has already stamped attempts+1/lock_id and before any
/// delivery object exists, so the document could never reach HandleFailureAsync or the dead-letter
/// queue: it tore the subscriber down on every re-claim, forever, with attempts climbing unbounded.
/// <para>
/// The instants are pinned to BSON dates (<see cref="UtcBsonDateSerializer"/>), whatever
/// <see cref="DateTime"/> serializer the host registered globally: the server stamps them with
/// <c>$$NOW</c>, and under a host's own string serializer every claimed document failed to map —
/// so the claim buried every job as unreadable, unexecuted. The ids are pinned to standard binary
/// the same way (<see cref="StandardBsonGuidSerializer"/>): with the driver's own attribute for it,
/// a <see cref="Guid"/> serializer registered by the host makes the class map, and with it every
/// operation, fail.
/// </para>
/// </remarks>
[BsonIgnoreExtraElements]
internal sealed class MongoTransportMessageDocument
{
    [BsonId]
    [BsonElement("_id")]
    [BsonSerializer(typeof(StandardBsonGuidSerializer))]
    public Guid Id { get; set; }

    [BsonElement("queue")]
    public string Queue { get; set; } = "";

    [BsonElement("payload")]
    public string Payload { get; set; } = "";

    // Array-of-documents representation keeps arbitrary header names (dots, dollars) legal as
    // values rather than as BSON field names; the lenient serializer keeps that wire shape while
    // never rejecting a foreign producer's value types.
    [BsonElement("headers")]
    [BsonSerializer(typeof(LenientTransportHeaderSerializer))]
    public Dictionary<string, string>? Headers { get; set; }

    [BsonElement("created_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime CreatedAtUtc { get; set; }

    [BsonElement("available_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime AvailableAtUtc { get; set; }

    [BsonElement("locked_until")]
    [BsonSerializer(typeof(NullableUtcBsonDateSerializer))]
    public DateTime? LockedUntilUtc { get; set; }

    [BsonElement("lock_id")]
    [BsonSerializer(typeof(NullableStandardBsonGuidSerializer))]
    public Guid? LockId { get; set; }

    [BsonElement("attempts")]
    public int Attempts { get; set; }

    [BsonElement("dead_letter_reason")]
    public string? DeadLetterReason { get; set; }
}

/// <summary>
/// Serializes headers in the driver's array-of-documents shape (<c>[{ "k": …, "v": … }, …]</c>)
/// and deserializes them without rejecting ANY BSON a foreign producer can legally store there.
/// The default dictionary serializer throws on a wrong-typed value ("Cannot deserialize a
/// 'String' from BsonType 'Int32'") — and header materialization runs inside the claim's
/// <c>findOneAndUpdate</c>, AFTER the server already stamped <c>attempts+1</c>/<c>lock_id</c> and
/// before any delivery object exists, so that throw could never reach the failure handler or
/// dead-letter: an unkillable poison document that tears down the subscriber on every re-claim.
/// Instead, string values are taken as-is, other scalars keep their canonical (culture-free)
/// string form, document/array values keep their JSON text so correlation extraction still sees a
/// usable string, nulls are skipped, and unusable shapes degrade to no headers — a genuinely
/// poison message then fails in the handler and flows through the NORMAL dead-letter path.
/// </summary>
internal sealed class LenientTransportHeaderSerializer : SerializerBase<Dictionary<string, string>?>
{
    public override Dictionary<string, string>? Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
        => Materialize(BsonValueSerializer.Instance.Deserialize(context));

    internal static Dictionary<string, string>? Materialize(BsonValue value)
    {
        if (value is not BsonArray entries)
            return null;

        // Default (ordinal) comparer, matching the driver's own dictionary: the claim-side copy is
        // the case-folding point. Indexer writes, so duplicate keys — case-variant or exact, both
        // legal BSON — are last-wins instead of a throw.
        var headers = new Dictionary<string, string>(entries.Count);
        foreach (var entry in entries)
        {
            if (entry is not BsonDocument pair
                || !pair.TryGetValue("k", out var key)
                || !pair.TryGetValue("v", out var rawValue))
            {
                continue;
            }

            var name = Coerce(key);
            var text = Coerce(rawValue);
            if (name is not null && text is not null)
                headers[name] = text;
        }

        return headers;
    }

    private static string? Coerce(BsonValue value) => value.BsonType switch
    {
        BsonType.String => value.AsString,
        BsonType.Null or BsonType.Undefined => null,
        BsonType.Document or BsonType.Array => value.ToJson(),
        // The scalar ToString overrides are JSON-flavored and culture-free ("1.5", "123", "true",
        // ISO-8601 dates — raw epoch millis when out of DateTime range), and none of them throws.
        _ => value.ToString() ?? ""
    };

    public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, Dictionary<string, string>? value)
    {
        var writer = context.Writer;
        if (value is null)
        {
            writer.WriteNull();
            return;
        }

        writer.WriteStartArray();
        foreach (var pair in value)
        {
            writer.WriteStartDocument();
            writer.WriteName("k");
            writer.WriteString(pair.Key);
            writer.WriteName("v");
            writer.WriteString(pair.Value);
            writer.WriteEndDocument();
        }

        writer.WriteEndArray();
    }
}
