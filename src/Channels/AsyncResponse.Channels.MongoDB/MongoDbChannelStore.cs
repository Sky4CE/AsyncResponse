using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;
using System.Runtime.CompilerServices;
using AsyncResponse.Internal;

namespace AsyncResponse.Channels.MongoDB;

/// <summary>One stored response envelope row/document as the channel store returns it.</summary>
/// <remarks>
/// <c>EnvelopeJson</c> is the stored envelope, or <c>null</c> for a document the dispatch sweep loaded header-only (one
/// already acknowledged or claimed for recovery — see <see cref="MongoDbChannelStore.LoadMessagesAsync"/>); the
/// sweep hydrates the few such documents it still has to offer through
/// <see cref="MongoDbChannelStore.LoadMessagesByIdAsync"/> before handing them to a waiter.
/// </remarks>
internal readonly record struct MongoDbChannelMessage(
    Guid Id,
    string CorrelationId,
    string? EnvelopeJson,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? AckedAtUtc = null,
    long? AckedSeq = null,
    DateTimeOffset? ExpiresAtUtc = null);

/// <summary>Document adapter for the MongoDB channel collections and change-stream wake.</summary>
internal sealed class MongoDbChannelStore : IDisposable
{
    private readonly IMongoCollection<MongoRecoveryStateDocument> _recovery;
    private readonly IMongoCollection<MongoRecoveryStateDocument> _recoveryAuthoritative;
    private readonly IMongoCollection<MongoChannelMessageDocument> _messages;
    private readonly IMongoCollection<MongoChannelSubscriberDocument> _subscribers;
    private readonly IMongoCollection<MongoChannelSubscriberDocument> _subscribersHeartbeat;
    private readonly IMongoCollection<BsonDocument> _counters;
    private readonly IMongoCollection<MongoChannelMessageDocument> _messagesReadBack;
    private readonly IMongoCollection<MongoChannelMessageDocument> _messagesWatched;
    private readonly IMongoCollection<BsonDocument> _countersReadBack;
    private readonly IMongoDatabase _database;
    private readonly MongoDbAsyncResponseChannelOptions _options;
    private readonly FirstUseGate _firstUse = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly IMongoClient? _ownedClient;
    private readonly ILogger _logger;
    private readonly TimeSpan _replicationWait;
    private bool _created;

    // The index work of the first use. It belongs to the store, not to the caller who came first, and
    // goes on when that one leaves (see FirstUseAsync).
    private Task? _indexWork;

    public MongoDbChannelStore(
        IMongoDatabase database,
        IOptions<MongoDbAsyncResponseChannelOptions> options,
        IMongoClient? ownedClient = null,
        IMongoNamespaceRegistry? namespaceRegistry = null,
        ILogger? logger = null)
    {
        _options = options.Value;
        _options.Validate();
        _database = database;
        _logger = logger ?? NullLogger.Instance;

        // Cross-component collection ownership (DI-hosted stores only): another AsyncResponse
        // component configured onto one of these collections — the derived counters collection
        // included — must fail startup in either construction order.
        namespaceRegistry?.Claim(
            MongoNamespaceRegistry.ClusterKey(database),
            database.DatabaseNamespace.DatabaseName,
            "MongoDB channel",
            [
                (_options.RecoveryStateCollection, nameof(_options.RecoveryStateCollection)),
                (_options.MessageCollection, nameof(_options.MessageCollection)),
                (_options.SubscriberCollection, nameof(_options.SubscriberCollection)),
                (CountersCollectionName(_options.MessageCollection), "derived ack-counter collection"),
            ]);

        // Namespace BYTE limits can only be checked here, where the actual database name is first
        // known. The derived counters namespace is 9 bytes longer than the configured message
        // collection, so without this a near-limit name would pass every static check and fail at the
        // first ack-sequence draw.
        MongoNamespaceRegistry.ValidateEffectiveNamespace(database, _options.RecoveryStateCollection, nameof(_options.RecoveryStateCollection));
        MongoNamespaceRegistry.ValidateEffectiveNamespace(database, _options.MessageCollection, nameof(_options.MessageCollection));
        MongoNamespaceRegistry.ValidateEffectiveNamespace(database, _options.SubscriberCollection, nameof(_options.SubscriberCollection));
        MongoNamespaceRegistry.ValidateEffectiveNamespace(database, CountersCollectionName(_options.MessageCollection), "the derived ack-counter collection");

        // Primary reads override whatever the host-registered client/connection string configured. A
        // secondaryPreferred one would route the liveness probe, recovery-state read and message load
        // to a lagging secondary: a publisher racing a fresh registration would see 0 subscribers AND 0
        // recovery states, and drop the response while reporting success. It also keeps reads on the
        // same authority whose $$NOW the expiry filters evaluate against (same reasoning as the MongoDB
        // durable-flow store's pin). Writes are bounded-majority on every handle for the same parity
        // (see MongoWriteConcerns): under an inherited w=1 a failover would roll back an acknowledged
        // response, recovery registration, or ack-sequence draw.
        var writeConcern = MongoWriteConcerns.BoundedMajority(database);
        _replicationWait = writeConcern.WTimeout.GetValueOrDefault();
        _recovery = database.GetCollection<MongoRecoveryStateDocument>(_options.RecoveryStateCollection)
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(writeConcern);
        // The lost-subscriber lookup's handle: majority reads, ordered after a majority barrier
        // write by a causally consistent session (see LoadRecoveryStatesAsync).
        _recoveryAuthoritative = _recovery.WithReadConcern(ReadConcern.Majority);
        _messages = database.GetCollection<MongoChannelMessageDocument>(_options.MessageCollection)
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(writeConcern);
        _subscribers = database.GetCollection<MongoChannelSubscriberDocument>(_options.SubscriberCollection)
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(writeConcern);
        _subscribersHeartbeat = _subscribers.WithWriteConcern(MongoWriteConcerns.PrimaryAcknowledged(database));
        // The monotonic ack sequence: delivery claims and subscription registrations draw from
        // this ONE counter, giving acked_seq and a subscription's start position a total order no
        // pair of same-tick timestamps has. Created on first upsert; no index needed (_id only).
        _counters = database.GetCollection<BsonDocument>(CountersCollectionName(_options.MessageCollection))
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(writeConcern);
        // The replication-timeout read-backs (see ReadOnPrimaryAsync) read at LOCAL concern. A write
        // whose majority acknowledgement lapsed is by definition not majority-committed, so under an
        // inherited readConcernLevel=majority the read-back would miss the very write it exists to
        // find: a recovery claim that won would read back as lost, and the response would be dropped.
        _messagesReadBack = _messages.WithReadConcern(ReadConcern.Local);
        // A change stream reads at majority or not at all: the server raises a concern that nobody has named, and
        // refuses any other that the application's connection string names.
        _messagesWatched = _messages.WithReadConcern(ReadConcern.Majority);
        _countersReadBack = _counters.WithReadConcern(ReadConcern.Local);
        _ownedClient = ownedClient;
        _lifetimeToken = _lifetime.Token;
    }

    /// <summary>
    /// Does the first use's work once: claims the collections, and creates or checks their indexes. Whoever
    /// comes meanwhile waits for the same attempt and shares its failure (see <see cref="FirstUseGate"/>).
    /// </summary>
    public Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
        => _created ? Task.CompletedTask : _firstUse.RunAsync(() => _created, FirstUseAsync, cancellationToken);

    private async Task FirstUseAsync(CancellationToken cancellationToken)
    {
        // Persisted cross-host ownership: the in-container registry cannot see other hosts
        // or directly constructed stores, so claim the effective collections here — before
        // any index DDL, and INDEPENDENTLY of AutoCreateIndexes (disabling index DDL must
        // not disable collision protection) — and fail startup when another component
        // already owns one.
        if (_options.UseOwnershipLedger)
        {
            await ClaimCollectionAsync(_options.RecoveryStateCollection, nameof(_options.RecoveryStateCollection), cancellationToken).ConfigureAwait(false);
            await ClaimCollectionAsync(_options.MessageCollection, nameof(_options.MessageCollection), cancellationToken).ConfigureAwait(false);
            await ClaimCollectionAsync(_options.SubscriberCollection, nameof(_options.SubscriberCollection), cancellationToken).ConfigureAwait(false);
            await ClaimCollectionAsync(CountersCollectionName(_options.MessageCollection), "derived ack-counter collection", cancellationToken).ConfigureAwait(false);
        }

        // Both branches: nothing else notices a folding default collation (see the method).
        await WarnIfFoldingCollationAsync(cancellationToken).ConfigureAwait(false);

        if (!_options.AutoCreateIndexes)
        {
            // Manually managed indexes get a one-time read-only check instead of DDL. There
            // is no collection shape to verify (documents are schemaless), so the silent
            // failure modes are all indexes — above all a missing TTL index, which means
            // nothing ever reaps expired documents. Absence is a warning, never a startup
            // failure: indexes degrade retention and performance, not correctness, and a
            // least-privilege operator may provision them out of band.
            await WarnIfManagedIndexesMissingAsync(cancellationToken).ConfigureAwait(false);
            _created = true;
            return;
        }

        // On a large collection an index takes as long as it takes, and nothing here needs to wait for that:
        // without it a lookup is only slower, and an expired document stays longer. A failure that comes at
        // once (no right to create indexes, another index in the way) still fails the first use.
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
            SafeLog.Try((Logger: _logger, Database: _database.DatabaseNamespace.DatabaseName, Limit: CommandTimeLimit), static state => state.Logger.LogWarning(
                "The MongoDB channel's indexes in {Database} are still being built after {Limit}. The channel goes on meanwhile; until " +
                "they are ready its lookups search whole collections, and expired documents are not removed.",
                state.Database,
                state.Limit));
            // Before the report, which takes it back when the work fails. By now it may have failed already.
            _created = true;
            _ = ReportIndexWorkAsync(work);
            return;
        }

        _created = true;
    }

    /// <summary>One collection at a time, each with the time of a write: on a set that cannot reach a majority every claim waits for its whole <c>wtimeout</c>.</summary>
    private Task ClaimCollectionAsync(string collection, string purpose, CancellationToken cancellationToken)
        => CallAsync(
            async token =>
            {
                await MongoOwnershipLedger.ClaimAsync(_database, "MongoDB channel", [(collection, purpose)], token).ConfigureAwait(false);
                return true;
            },
            WriteTimeLimit,
            "The MongoDB channel's claim of a collection",
            cancellationToken);

    private async Task CreateIndexesAsync(CancellationToken cancellationToken)
    {
        // TTL indexes (expireAfterSeconds = 0 on the expiry timestamp) make MongoDB itself reap
        // expired documents — no application-side pruning needed. Reads still filter on the
        // expiry because the TTL monitor only runs periodically (~60s). A TTL index an earlier
        // deployment created under the same name with different options is replaced in place;
        // an equivalent index under another name — the one the AutoCreateIndexes = false
        // warning prescribes — is accepted (see MongoIndexes).
        //
        // The DDL rides w=1 handles (the transport's EnsureCreated does the same): createIndexes
        // carries the handle's write concern, and under the bounded majority even a no-op one — every
        // index already exists — waits for the set's last optime to reach a majority. On a set that
        // cannot acknowledge majority (a primary-secondary-arbiter set with its secondary down) each
        // attempt would wait out the whole wtimeout and then throw. Every operation runs this first, so
        // a host that starts during the degradation could not publish, subscribe, or register a single
        // response, while every write path behind it rides the lapse out by reading back what the
        // primary applied. Index DDL is idempotent, and a build a failover rolled back reruns at the
        // next start.
        var primaryAcknowledged = MongoWriteConcerns.PrimaryAcknowledged(_database);
        var recoveryIndexes = _recovery.WithWriteConcern(primaryAcknowledged);
        var messageIndexes = _messages.WithWriteConcern(primaryAcknowledged);
        var subscriberIndexes = _subscribers.WithWriteConcern(primaryAcknowledged);
        await CreateTtlIndexAsync(
            recoveryIndexes,
            Builders<MongoRecoveryStateDocument>.IndexKeys.Ascending(item => item.ExpiresAtUtc),
            $"{_options.RecoveryStateCollection}_expires_idx",
            cancellationToken).ConfigureAwait(false);
        await MongoIndexes.CreateOrAcceptEquivalentAsync(
            recoveryIndexes,
            new CreateIndexModel<MongoRecoveryStateDocument>(
                Builders<MongoRecoveryStateDocument>.IndexKeys
                    .Ascending(item => item.CorrelationId)
                    .Ascending(item => item.RegisteredAtUtc),
                new CreateIndexOptions { Name = $"{_options.RecoveryStateCollection}_correlation_idx" }),
            replaceConflicting: false,
            cancellationToken).ConfigureAwait(false);

        await CreateTtlIndexAsync(
            messageIndexes,
            Builders<MongoChannelMessageDocument>.IndexKeys.Ascending(item => item.ExpiresAtUtc),
            $"{_options.MessageCollection}_expires_idx",
            cancellationToken).ConfigureAwait(false);
        // In the order of a page (see LoadMessagesAsync), _id included: through a shorter index the
        // server reads and sorts everything behind the cursor for each page. A collection that an older
        // version has used also has the shorter one, {collection}_correlation_created_idx. It is left
        // there, because a host that still runs that version would only build it again.
        await MongoIndexes.CreateOrAcceptEquivalentAsync(
            messageIndexes,
            new CreateIndexModel<MongoChannelMessageDocument>(
                Builders<MongoChannelMessageDocument>.IndexKeys
                    .Ascending(item => item.CorrelationId)
                    .Ascending(item => item.CreatedAtUtc)
                    .Ascending(item => item.Id),
                new CreateIndexOptions { Name = $"{_options.MessageCollection}_correlation_created_id_idx" }),
            replaceConflicting: false,
            cancellationToken).ConfigureAwait(false);

        await CreateTtlIndexAsync(
            subscriberIndexes,
            Builders<MongoChannelSubscriberDocument>.IndexKeys.Ascending(item => item.ExpiresAtUtc),
            $"{_options.SubscriberCollection}_expires_idx",
            cancellationToken).ConfigureAwait(false);
        await MongoIndexes.CreateOrAcceptEquivalentAsync(
            subscriberIndexes,
            new CreateIndexModel<MongoChannelSubscriberDocument>(
                Builders<MongoChannelSubscriberDocument>.IndexKeys.Ascending(item => item.CorrelationId),
                new CreateIndexOptions { Name = $"{_options.SubscriberCollection}_correlation_idx" }),
            replaceConflicting: false,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Says how index work ended that the first use did not wait for. After a failure the next use tries again.</summary>
    private async Task ReportIndexWorkAsync(Task work)
    {
        try
        {
            await work.ConfigureAwait(false);
            SafeLog.Try((Logger: _logger, Database: _database.DatabaseNamespace.DatabaseName), static state => state.Logger.LogInformation(
                "The MongoDB channel's indexes in {Database} are ready.",
                state.Database));
        }
        catch (Exception) when (_lifetimeToken.IsCancellationRequested)
        {
            // The store was disposed; a build that has begun goes on without it.
        }
        catch (Exception ex)
        {
            _created = false;
            SafeLog.Try((Logger: _logger, Error: ex, Database: _database.DatabaseNamespace.DatabaseName), static state => state.Logger.LogWarning(
                state.Error,
                "The MongoDB channel could not create its indexes in {Database}; the next operation tries again. Until they exist its " +
                "lookups search whole collections, and expired documents are not removed.",
                state.Database));
        }
    }

    private static Task CreateTtlIndexAsync<TDocument>(
        IMongoCollection<TDocument> collection,
        IndexKeysDefinition<TDocument> keys,
        string indexName,
        CancellationToken cancellationToken)
        => MongoIndexes.CreateOrAcceptEquivalentAsync(
            collection,
            new CreateIndexModel<TDocument>(keys, new CreateIndexOptions { Name = indexName, ExpireAfter = TimeSpan.Zero }),
            replaceConflicting: true,
            cancellationToken);

    /// <summary>
    /// Warns once when a channel collection was created with a non-simple default collation. The
    /// per-id reads use it (they stay unpinned on purpose: an explicit simple collation cannot use
    /// an index built under a folding one, so every targeted pass would scan the collection), and
    /// under a case- or accent-folding one a read for "ABC" also returns "abc"'s documents: the
    /// shared ordinal re-check drops them, but logs an Error per document per pass, which the
    /// lookback window repeats. Nothing is misdelivered, so this is a warning, not a startup
    /// failure. Fail-soft: without the listCollections privilege the check is skipped.
    /// </summary>
    private async Task WarnIfFoldingCollationAsync(CancellationToken cancellationToken)
    {
        try
        {
            var names = new BsonArray { _options.RecoveryStateCollection, _options.MessageCollection, _options.SubscriberCollection };
            var collections = await CallAsync(
                async token =>
                {
                    using var cursor = await _database.ListCollectionsAsync(
                        new ListCollectionsOptions { Filter = new BsonDocument("name", new BsonDocument("$in", names)) },
                        token).ConfigureAwait(false);
                    return await cursor.ToListAsync(token).ConfigureAwait(false);
                },
                CommandTimeLimit,
                "The MongoDB channel's list of its collections",
                cancellationToken).ConfigureAwait(false);
            foreach (var collection in collections)
            {
                if (FoldingCollation(collection) is not { } collation)
                    continue;

                _logger.LogWarning(
                    "MongoDB collection {Database}.{Collection} was created with the default collation {Collation}. The channel " +
                    "compares correlation ids ordinally, and under a case- or accent-folding collation a lookup for one id also " +
                    "returns the documents of ids that differ only by case or accents: they are discarded, with an Error logged " +
                    "for each on every pass. Recreate the collection without a collation (or with {{ locale: 'simple' }}).",
                    _database.DatabaseNamespace.DatabaseName,
                    collection.GetValue("name", BsonNull.Value).ToString(),
                    collation.ToJson());
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Same containment as the managed-index check: a deployment that cannot list
            // collections must not lose the actual operation to a diagnostic (nor to a logging
            // provider that throws).
            SafeLog.Try(() => _logger.LogDebug(ex, "Skipping the collation check for the MongoDB channel collections; listCollections was not available."));
        }
    }

    /// <summary>A listCollections entry's default collation when it is not the simple (binary) one.</summary>
    internal static BsonDocument? FoldingCollation(BsonDocument collection)
        => collection.TryGetValue("options", out var options)
           && options is BsonDocument optionsDocument
           && optionsDocument.TryGetValue("collation", out var collation)
           && collation is BsonDocument collationDocument
           && !(collationDocument.TryGetValue("locale", out var locale) && locale == "simple")
            ? collationDocument
            : null;

    private async Task WarnIfManagedIndexesMissingAsync(CancellationToken cancellationToken)
    {
        try
        {
            await WarnIfCollectionIndexesMissingAsync(_recovery, _options.RecoveryStateCollection, WarnIfLookupIndexMissing, cancellationToken).ConfigureAwait(false);
            await WarnIfCollectionIndexesMissingAsync(_messages, _options.MessageCollection, WarnIfPageIndexMissing, cancellationToken).ConfigureAwait(false);
            await WarnIfCollectionIndexesMissingAsync(_subscribers, _options.SubscriberCollection, WarnIfLookupIndexMissing, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A deployment that cannot even list indexes (no listIndexes privilege, server
            // unreachable at first use) must not lose the actual operation to the check: the
            // caller's own store call surfaces any real connectivity failure. A logging provider
            // that throws lands here too, from the warnings above, so this line is guarded.
            SafeLog.Try(() => _logger.LogDebug(ex, "Skipping index verification for the manually managed MongoDB channel collections; listIndexes was not available."));
        }
    }

    private async Task WarnIfCollectionIndexesMissingAsync<TDocument>(
        IMongoCollection<TDocument> collection,
        string collectionName,
        Action<string, List<BsonDocument>> warnIfReadsLackTheirIndex,
        CancellationToken cancellationToken)
    {
        List<BsonDocument> indexes;
        try
        {
            indexes = await CallAsync(
                async token =>
                {
                    using var cursor = await collection.Indexes.ListAsync(token).ConfigureAwait(false);
                    return await cursor.ToListAsync(token).ConfigureAwait(false);
                },
                CommandTimeLimit,
                "The MongoDB channel's list of its indexes",
                cancellationToken).ConfigureAwait(false);
        }
        catch (MongoCommandException ex) when (ex.Code == 26)
        {
            // NamespaceNotFound: the collection does not exist yet. MongoDB creates it bare on
            // the first write — which, with index DDL disabled, is exactly a collection with no
            // TTL index.
            indexes = [];
        }

        // Matched by KEY, not by name: operators own the naming of manually provisioned indexes.
        if (!indexes.Any(index => IndexBeginsWith(index, "expires_at") && index.Contains("expireAfterSeconds")))
        {
            _logger.LogWarning(
                "MongoDB collection {Database}.{Collection} has no TTL index on 'expires_at' and AutoCreateIndexes is disabled. " +
                "Expired documents are never reaped, so the collection grows without bound. " +
                "Create a TTL index (expireAfterSeconds: 0 on 'expires_at') or enable AutoCreateIndexes.",
                _database.DatabaseNamespace.DatabaseName, collectionName);
        }

        warnIfReadsLackTheirIndex(collectionName, indexes);
    }

    private void WarnIfLookupIndexMissing(string collectionName, List<BsonDocument> indexes)
    {
        if (!indexes.Any(index => IndexBeginsWith(index, "correlation_id")))
        {
            _logger.LogWarning(
                "MongoDB collection {Database}.{Collection} has no index leading on 'correlation_id' and AutoCreateIndexes is disabled. " +
                "Correlation-id lookups scan the whole collection — performance only; create the index to restore indexed dispatch.",
                _database.DatabaseNamespace.DatabaseName, collectionName);
        }
    }

    /// <summary>
    /// Every process with a waiter reads the messages again and again, page by page in the order
    /// <c>created_at, _id</c>. Without <c>created_at</c> in the key each poll reads all that the id has kept. Without
    /// <c>_id</c>, as earlier versions created it, only a long history is slow to read, which is no reason to warn.
    /// </summary>
    private void WarnIfPageIndexMissing(string collectionName, List<BsonDocument> indexes)
    {
        if (indexes.Any(index => IndexBeginsWith(index, "correlation_id", "created_at", "_id")))
            return;

        var database = _database.DatabaseNamespace.DatabaseName;
        if (indexes.Any(index => IndexBeginsWith(index, "correlation_id", "created_at")))
        {
            _logger.LogInformation(
                "MongoDB collection {Database}.{Collection} has an index on correlation_id and created_at. One on " +
                "{{ correlation_id: 1, created_at: 1, _id: 1 }} can take its place: without _id, each page of a long history reads " +
                "and sorts everything that comes after it.",
                database, collectionName);
        }
        else
        {
            _logger.LogWarning(
                "MongoDB collection {Database}.{Collection} has no index on {{ correlation_id: 1, created_at: 1, _id: 1 }} and " +
                "AutoCreateIndexes is disabled. Every poll for a waiter reads all responses its correlation id has kept, or the whole " +
                "collection — performance only; create the index.",
                database, collectionName);
        }
    }

    /// <summary>Whether the listed index's key begins with <paramref name="fields"/>, in this order.</summary>
    private static bool IndexBeginsWith(BsonDocument index, params string[] fields)
        => index.TryGetValue("key", out var key)
           && key is BsonDocument keyDocument
           && keyDocument.Names.Take(fields.Length).SequenceEqual(fields);

    public async Task SaveRecoveryStateAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        // Upsert pipeline stamped with the server clock ($$NOW), matching the message-side
        // discipline (and the PG/SqlServer DB-clock discipline): app-clock expiry math would shift
        // the recovery window by whatever the client clock is skewed.
        await CallAsync(
            token => _recovery.UpdateOneAsync(
                Builders<MongoRecoveryStateDocument>.Filter.Eq(item => item.Id, RegistrationKey(correlationId, state.RegistrationId)),
                BuildRecoveryStateUpsertPipeline(correlationId, state, ttl),
                new UpdateOptions { IsUpsert = true },
                token),
            WriteTimeLimit,
            "The MongoDB channel's save of a recovery registration",
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Upsert pipeline for a recovery registration: every field is overwritten (a re-save refreshes
    /// the registration), with <c>expires_at</c>/<c>registered_at</c> computed on the server clock.
    /// </summary>
    internal static UpdateDefinition<MongoRecoveryStateDocument> BuildRecoveryStateUpsertPipeline(
        string correlationId,
        RecoveryState state,
        TimeSpan ttl)
        => Builders<MongoRecoveryStateDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["correlation_id"] = Literal(correlationId),
                ["registration_id"] = new BsonBinaryData(state.RegistrationId, GuidRepresentation.Standard),
                ["state_json"] = Literal(AsyncResponseJson.Serialize(state)),
                ["expires_at"] = new BsonDocument("$add", new BsonArray { "$$NOW", ttl.TotalMilliseconds }),
                ["registered_at"] = "$$NOW"
            })
        });

    /// <summary>
    /// Every live registration of <paramref name="correlationId"/>, read authoritatively: the answer
    /// decides whether a response is acknowledged, so it must include every registration whose
    /// majority-acknowledged save completed before this lookup began.
    /// <para>
    /// A primary read alone does not guarantee that. A primary deposed by a partition keeps serving
    /// reads until it notices (up to about <c>electionTimeoutMillis</c>). A publisher that can reach
    /// only that one would see none — or only some — of the registrations the new primary has taken:
    /// the dispatcher would invoke nothing (or too little), the transport would acknowledge the
    /// response, and the missing registrations would stay armed with no payload left to deliver. A
    /// <c>majority</c> read alone is no better (a deposed primary's majority snapshot is just as
    /// stale), and <c>linearizable</c>, which the flow store uses, guarantees only a read whose filter
    /// selects a single document, while this one selects the id's whole registration set.
    /// </para>
    /// <para>
    /// So the lookup first raises a barrier: a majority write (see
    /// <see cref="RaiseRecoveryReadBarrierAsync"/>), bounded by the handle's <c>wtimeout</c>, which
    /// only a primary still in contact with a majority can acknowledge. The registrations are then read
    /// at <c>majority</c> read concern in the same causally consistent session, so the server answers
    /// from a majority-committed snapshot that includes the barrier, and with it every save
    /// acknowledged before it. A lookup that cannot complete that way (a lapsed <c>wtimeout</c>, a
    /// step-down before or after the barrier, a network error) fails with
    /// <see cref="RecoveryStateUnconfirmedException"/> rather than answering from an unconfirmed view:
    /// the publish fails, the broker ingress passes it through without escalating, and the response is
    /// redelivered instead of acknowledged. The read carries the same bound (<c>maxTimeMS</c>) as the
    /// flow store's authoritative reads. Only the lost-subscriber lookup pays for this, with one small
    /// write; the watchdog scan, which settles nothing, reads plainly.
    /// </para>
    /// </summary>
    public async Task<IReadOnlyList<string>> LoadRecoveryStatesAsync(string correlationId, CancellationToken cancellationToken)
    {
        try
        {
            await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
            var filter = Builders<MongoRecoveryStateDocument>.Filter.Eq(item => item.CorrelationId, correlationId)
                         & NotExpiredOnServerClock<MongoRecoveryStateDocument>();

            return await CallAsync(
                async token =>
                {
                    using var session = await _database.Client.StartSessionAsync(AuthoritativeReadSession, token).ConfigureAwait(false);
                    await RaiseRecoveryReadBarrierAsync(session, correlationId, token).ConfigureAwait(false);
                    return await _recoveryAuthoritative
                        .Find(session, filter, new FindOptions { MaxTime = MongoWriteConcerns.DefaultMajorityTimeout })
                        .SortBy(item => item.RegisteredAtUtc)
                        .Project(item => item.StateJson)
                        .ToListAsync(token).ConfigureAwait(false);
                },
                WriteTimeLimit,
                "The MongoDB channel's lookup of the recovery registrations",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Every step — first-use setup, the session, the barrier, the majority read — is wrapped,
            // not rethrown as is. To the broker ingress a raw driver error is an ordinary transient
            // fault, which it escalates through SetException once its ladder is spent. That escalation
            // makes a lookup of its own, and on a set that has just recovered it would run the FAILURE
            // callback for a response the worker produced successfully. A barrier acknowledged just
            // before a step-down leaves the read to fail the same way. The ingress passes this type
            // through untouched, so the transport redelivers the response.
            SafeLog.Try(
                (Logger: _logger, Error: ex, CorrelationId: correlationId),
                static state => state.Logger.LogWarning(
                    state.Error,
                    "MongoDB channel could not confirm that it reads the current recovery registrations for correlationId {CorrelationId}: " +
                    "the authoritative lookup (first-use setup, session, majority barrier write or majority read) failed. The lookup is refused " +
                    "rather than answered from a view a deposed primary may serve, so nothing is dispatched and the response is not acknowledged.",
                    state.CorrelationId));
            throw new RecoveryStateUnconfirmedException(correlationId, ex);
        }
    }

    /// <summary>Explicit causal consistency: the majority read must be ordered after the barrier write.</summary>
    private static readonly ClientSessionOptions AuthoritativeReadSession = new() { CausalConsistency = true };

    /// <summary>
    /// How many barrier documents the lookups spread over, so the lost-subscriber lookups of
    /// unrelated correlation ids do not all queue on one hot document. Any one of them is as good
    /// a barrier as another: what orders the read is the write's position in the oplog, not which
    /// document it touched.
    /// </summary>
    internal const int RecoveryReadBarrierStripes = 16;

    /// <summary>The counters-collection document a lookup for <paramref name="correlationId"/> writes its barrier to.</summary>
    internal static string RecoveryReadBarrierId(string correlationId)
        => $"recovery_read_barrier_{(uint)StringComparer.Ordinal.GetHashCode(correlationId) % RecoveryReadBarrierStripes}";

    /// <summary>
    /// The majority write in front of an authoritative recovery lookup (see
    /// <see cref="LoadRecoveryStatesAsync"/>), in the counters collection the channel already owns.
    /// An <c>$inc</c>, never a no-op: an update that changes nothing writes no oplog entry, and its
    /// majority wait is then satisfied by whatever the node already believes committed — which a
    /// deposed primary believes of its own stale history. Deliberately not absorbed on a lapsed
    /// <c>wtimeout</c>, unlike the channel's other writes: the barrier's only purpose is the
    /// majority acknowledgement.
    /// </summary>
    private Task RaiseRecoveryReadBarrierAsync(IClientSessionHandle session, string correlationId, CancellationToken cancellationToken)
        => _counters.UpdateOneAsync(
            session,
            new BsonDocument("_id", RecoveryReadBarrierId(correlationId)),
            new BsonDocument("$inc", new BsonDocument("seq", 1L)),
            new UpdateOptions { IsUpsert = true },
            cancellationToken);

    public async Task<bool> DeleteRecoveryStateAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var single = await CallAsync(
            token => _recovery.DeleteOneAsync(
                Builders<MongoRecoveryStateDocument>.Filter.Eq(item => item.Id, RegistrationKey(correlationId, registrationId)),
                token),
            WriteTimeLimit,
            "The MongoDB channel's removal of a recovery registration",
            cancellationToken).ConfigureAwait(false);
        return single.DeletedCount > 0;
    }

    public async IAsyncEnumerable<string> ScanRecoveryStateJsonAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var filter = NotExpiredOnServerClock<MongoRecoveryStateDocument>();
        const string what = "The MongoDB channel's scan of the recovery registrations";
        var cursor = await CallAsync(
            token => _recovery.Find(filter).SortBy(item => item.RegisteredAtUtc).Project(item => item.StateJson).ToCursorAsync(token),
            ScanTimeLimit,
            what,
            cancellationToken).ConfigureAwait(false);
        var read = Task.FromResult(true);
        try
        {
            while (await CallAsync(token => read = cursor.MoveNextAsync(token), ScanTimeLimit, what, cancellationToken).ConfigureAwait(false))
            {
                foreach (var json in cursor.Current)
                    yield return json;
            }
        }
        finally
        {
            DisposeAfter(read, cursor);
        }
    }

    /// <summary>
    /// Inserts a response envelope document. The caller supplies the message id and the write is an
    /// upsert that preserves an existing document, so a retried publish is idempotent rather than
    /// duplicating the response. Timestamps are stamped with the server clock (<c>$$NOW</c>) so
    /// dispatch watermarks never mix client and server clocks. The insert itself is the wake signal:
    /// every process's change stream observes it.
    /// <para>
    /// An insert that got no answer in time may have been applied, or may still be. Its repetition here
    /// carries the same id, so it is the same message either way. A publish that fails is repeated by the
    /// ingress or the transport under a new id, and if the first one did land the waiter would get its
    /// response twice. So before such a publish fails, the store looks for the message.
    /// </para>
    /// </summary>
    public async Task<MongoDbChannelMessage> InsertMessageAsync(Guid id, string correlationId, string envelopeJson, TimeSpan retention, CancellationToken cancellationToken)
    {
        var unanswered = false;
        try
        {
            return await AsyncResponseRetry.ExecuteAsync(
                async token =>
                {
                    try
                    {
                        return await InsertMessageOnceAsync(id, correlationId, envelopeJson, retention, token).ConfigureAwait(false);
                    }
                    catch (TimeoutException ex) when (IsLapse(ex))
                    {
                        unanswered = true;
                        throw;
                    }
                },
                IsTransient,
                _options.PublishMaxAttempts,
                _options.PublishRetryBaseDelay,
                _options.PublishRetryMaxDelay,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (unanswered && IsTransient(ex) && !cancellationToken.IsCancellationRequested)
        {
            if (await FindStoredAsync(id, cancellationToken).ConfigureAwait(false) is not { } stored)
                throw;

            return ToInsertedMessage(id, correlationId, envelopeJson, stored);
        }
    }

    /// <summary>The message as the primary holds it now, or <c>null</c> when it is not there, or when that cannot be told either.</summary>
    private async Task<MongoChannelMessageDocument?> FindStoredAsync(Guid id, CancellationToken cancellationToken)
    {
        try
        {
            return await ReadOnPrimaryAsync(
                Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, id),
                WithoutEnvelopeProjection,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    private async Task<MongoDbChannelMessage> InsertMessageOnceAsync(Guid id, string correlationId, string envelopeJson, TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // findOneAndUpdate instead of updateOne so the returned document carries the server-stamped
        // ($$NOW) created_at — the original document's on a publish retry, per the pipeline's $ifNull —
        // together with its settlement columns, for the same-process fast path's watermark comparison.
        // With a null acked_at in their place, a waiter that registered after the ack would be given
        // the consumed response again.
        MongoChannelMessageDocument? document;
        try
        {
            var timeLimit = WriteTimeLimit;
            document = await CallAsync(
                token => _messages.FindOneAndUpdateAsync(
                    Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, id),
                    BuildInsertMessagePipeline(correlationId, envelopeJson, retention),
                    new FindOneAndUpdateOptions<MongoChannelMessageDocument>
                    {
                        IsUpsert = true,
                        ReturnDocument = ReturnDocument.After,
                        // The caller already holds the envelope: only the stamps travel back.
                        Projection = WithoutEnvelopeProjection,
                        // The server carries a write through after its client has hung up. Told a limit that
                        // ends before the client's, a slow one says that it did nothing instead of landing
                        // after it was given up.
                        MaxTime = timeLimit * 0.9
                    },
                    token),
                timeLimit,
                "The MongoDB channel's insert of a response",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (MongoWriteConcerns.IsReplicationTimeout(ex))
        {
            // The upsert applied on the primary — waiters there can already claim it — and only its
            // majority acknowledgement timed out. A publish that fails here is repeated by the ingress
            // under a NEW message id (an Until waiter then receives the response once per attempt), and
            // ends with a failure envelope stored on top; a retry with the same id would wait on the
            // same replication again. So the stored document is read back by id and reported stored,
            // like any other insert.
            document = await ReadOnPrimaryAsync(
                Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, id),
                WithoutEnvelopeProjection,
                cancellationToken).ConfigureAwait(false);
            if (document is null)
                throw;
            LogReplicationTimeout(ex, "response insert", id);
        }

        // Upsert + ReturnDocument.After cannot return null from a healthy server. If a driver
        // anomaly ever surfaces one, persistence is UNKNOWN — reporting success with a fabricated
        // app-clock timestamp would both lie about it and feed a client clock into the
        // server-clock watermark. Fail instead, so the retry/error path runs.
        return document is null
            ? throw new InvalidOperationException(
                $"MongoDB response upsert for message {id} returned no document despite IsUpsert + ReturnDocument.After; persistence is unknown.")
            : ToInsertedMessage(id, correlationId, envelopeJson, document);
    }

    private static MongoDbChannelMessage ToInsertedMessage(Guid id, string correlationId, string envelopeJson, MongoChannelMessageDocument document)
        => new(
            id,
            correlationId,
            envelopeJson,
            new DateTimeOffset(document.CreatedAtUtc, TimeSpan.Zero),
            document.AckedAtUtc is { } acked ? new DateTimeOffset(acked, TimeSpan.Zero) : null,
            document.AckedSeq,
            new DateTimeOffset(document.ExpiresAtUtc, TimeSpan.Zero));

    /// <summary>
    /// One message document as the primary holds it now (the handle is pinned to the primary and
    /// reads at local concern, so it sees a write that is not yet majority-committed): how a
    /// write whose majority acknowledgement timed out (see
    /// <see cref="MongoWriteConcerns.IsReplicationTimeout"/>) learns what it applied — a read
    /// waits on no replication, so it answers while the set is still degraded.
    /// </summary>
    private async Task<MongoChannelMessageDocument?> ReadOnPrimaryAsync(
        FilterDefinition<MongoChannelMessageDocument> filter,
        ProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument> projection,
        CancellationToken cancellationToken)
        => await CallAsync(
            token => _messagesReadBack.Find(filter).Project(projection).FirstOrDefaultAsync(token),
            CommandTimeLimit,
            "The MongoDB channel's look at a stored response",
            cancellationToken).ConfigureAwait(false);

    private void LogReplicationTimeout(Exception exception, string operation, Guid messageId)
        => SafeLog.Try(() => _logger.LogWarning(
            exception,
            "MongoDB channel {Operation} for message {MessageId} was applied on the primary, but its majority acknowledgement timed out; " +
            "acting on what the primary holds. A failover before it replicates can still roll it back — restore the replica set's " +
            "secondaries (or remove the arbiter) rather than lowering the write concern.",
            operation,
            messageId));

    /// <summary>Every field but the envelope — what the insert needs back.</summary>
    internal static readonly ProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument> WithoutEnvelopeProjection =
        new BsonDocumentProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument>(new BsonDocument("envelope_json", 0));

    /// <summary>The id alone — all a claim's caller inspects is whether a document came back.</summary>
    internal static readonly ProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument> IdOnlyProjection =
        new BsonDocumentProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument>(new BsonDocument("_id", 1));

    /// <summary>
    /// Upsert pipeline for a response envelope: <c>$ifNull</c> keeps the original server-stamped
    /// timestamps and claim flags when a publish retry finds the document already present.
    /// </summary>
    internal static UpdateDefinition<MongoChannelMessageDocument> BuildInsertMessagePipeline(
        string correlationId,
        string envelopeJson,
        TimeSpan retention)
        => Builders<MongoChannelMessageDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["correlation_id"] = Literal(correlationId),
                ["envelope_json"] = Literal(envelopeJson),
                ["created_at"] = new BsonDocument("$ifNull", new BsonArray { "$created_at", "$$NOW" }),
                ["expires_at"] = new BsonDocument("$ifNull", new BsonArray
                {
                    "$expires_at",
                    new BsonDocument("$add", new BsonArray { "$$NOW", retention.TotalMilliseconds })
                }),
                ["acked_at"] = new BsonDocument("$ifNull", new BsonArray { "$acked_at", BsonNull.Value }),
                ["recovery_claimed"] = new BsonDocument("$ifNull", new BsonArray { "$recovery_claimed", false })
            })
        });

    public async Task<IReadOnlyList<MongoDbChannelMessage>> LoadMessagesAsync(
        string correlationId,
        DateTimeOffset sinceUtc,
        int batchSize,
        DateTimeOffset? afterCreatedAtUtc,
        Guid? afterId,
        CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var filter = BuildLoadMessagesFilter(correlationId, sinceUtc, afterCreatedAtUtc, afterId);
        var documents = await _messages.Find(filter)
            .Project(SweepProjection)
            .Sort(Builders<MongoChannelMessageDocument>.Sort
                .Ascending(item => item.CreatedAtUtc)
                .Ascending(item => item.Id))
            .Limit(batchSize)
            .ToListAsync(cancellationToken).ConfigureAwait(false);
        return ToMessages(documents);
    }

    /// <summary>
    /// The sweep's filter: one correlation id's live messages created at or after
    /// <paramref name="sinceUtc"/>, past the keyset cursor (<paramref name="afterCreatedAtUtc"/>,
    /// <paramref name="afterId"/>) when there is one. The cursor is a disjunction, so the later of the
    /// two instants is the one lower bound an index scan can start at; with the wait's start alone
    /// every poll would read all the documents the id has kept since then. The instants render through
    /// the members' pinned serializer (<see cref="UtcBsonDateSerializer"/>) as BSON dates, the type the
    /// <c>$$NOW</c>-stamped <c>created_at</c> holds — a comparison against any other BSON type never
    /// matches.
    /// </summary>
    internal static FilterDefinition<MongoChannelMessageDocument> BuildLoadMessagesFilter(
        string correlationId,
        DateTimeOffset sinceUtc,
        DateTimeOffset? afterCreatedAtUtc,
        Guid? afterId)
    {
        var fromUtc = afterCreatedAtUtc > sinceUtc ? afterCreatedAtUtc.Value : sinceUtc;
        var filter = Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.CorrelationId, correlationId)
                     & Builders<MongoChannelMessageDocument>.Filter.Gte(item => item.CreatedAtUtc, fromUtc.UtcDateTime)
                     & NotExpiredOnServerClock<MongoChannelMessageDocument>();
        if (afterCreatedAtUtc is not null)
        {
            var afterCreated = afterCreatedAtUtc.Value.UtcDateTime;
            var cursorId = afterId ?? throw new ArgumentNullException(nameof(afterId));
            filter &= Builders<MongoChannelMessageDocument>.Filter.Or(
                Builders<MongoChannelMessageDocument>.Filter.Gt(item => item.CreatedAtUtc, afterCreated),
                Builders<MongoChannelMessageDocument>.Filter.And(
                    Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.CreatedAtUtc, afterCreated),
                    Builders<MongoChannelMessageDocument>.Filter.Gt(item => item.Id, cursorId)));
        }

        return filter;
    }

    /// <summary>
    /// The sweep's projection: every field but the envelope, and the envelope only for a document that
    /// is still open: neither acknowledged nor claimed for recovery. Acknowledged documents are the
    /// consumed history that the sweep keeps re-reading (they stay in the result so a fan-out waiter in
    /// ANOTHER process still receives them): with their bodies in it, the cost of a long-lived progress
    /// subscription would grow with its whole retained history. A recovery-claimed document never gets
    /// an <c>acked_at</c>, so it stays in that re-read for good, although no waiter can be given it any
    /// more. The shared sweep fetches the envelope by id for the rare such document a live subscription
    /// has not seen. <c>$ifNull</c> folds a missing <c>acked_at</c> into null. An aggregation
    /// expression inside a <c>find</c> projection needs MongoDB 4.4+, which makes 4.4 the channel's
    /// documented server floor (4.2 rejects the projection on every sweep).
    /// </summary>
    internal static readonly ProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument> SweepProjection =
        new BsonDocumentProjectionDefinition<MongoChannelMessageDocument, MongoChannelMessageDocument>(new BsonDocument
        {
            ["_id"] = 1,
            ["correlation_id"] = 1,
            ["created_at"] = 1,
            ["expires_at"] = 1,
            ["acked_at"] = 1,
            ["acked_seq"] = 1,
            ["recovery_claimed"] = 1,
            ["envelope_json"] = new BsonDocument("$cond", new BsonArray
            {
                new BsonDocument("$and", new BsonArray
                {
                    new BsonDocument("$eq", new BsonArray
                    {
                        new BsonDocument("$ifNull", new BsonArray { "$acked_at", BsonNull.Value }),
                        BsonNull.Value
                    }),
                    new BsonDocument("$ne", new BsonArray { "$recovery_claimed", true })
                }),
                "$envelope_json",
                BsonNull.Value
            })
        });

    /// <summary>
    /// The full documents (envelope included) for <paramref name="ids"/> under
    /// <paramref name="correlationId"/>, in sweep order — how the dispatch sweep hydrates the
    /// header-only documents (acknowledged or claimed for recovery) it still has to offer to a
    /// waiter. A document reaped between the sweep's page and this read is simply absent.
    /// </summary>
    public async Task<IReadOnlyList<MongoDbChannelMessage>> LoadMessagesByIdAsync(
        string correlationId,
        IReadOnlyList<Guid> ids,
        CancellationToken cancellationToken)
    {
        if (ids.Count == 0)
            return [];

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var filter = Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.CorrelationId, correlationId)
                     & Builders<MongoChannelMessageDocument>.Filter.In(item => item.Id, ids)
                     & NotExpiredOnServerClock<MongoChannelMessageDocument>();
        var documents = await _messages.Find(filter)
            .Sort(Builders<MongoChannelMessageDocument>.Sort
                .Ascending(item => item.CreatedAtUtc)
                .Ascending(item => item.Id))
            .ToListAsync(cancellationToken).ConfigureAwait(false);
        return ToMessages(documents);
    }

    private static List<MongoDbChannelMessage> ToMessages(List<MongoChannelMessageDocument> documents)
    {
        var messages = new List<MongoDbChannelMessage>(documents.Count);
        foreach (var document in documents)
            messages.Add(new MongoDbChannelMessage(
                document.Id,
                document.CorrelationId,
                document.EnvelopeJson,
                new DateTimeOffset(document.CreatedAtUtc, TimeSpan.Zero),
                document.AckedAtUtc is { } acked ? new DateTimeOffset(acked, TimeSpan.Zero) : null,
                document.AckedSeq,
                new DateTimeOffset(document.ExpiresAtUtc, TimeSpan.Zero)));
        return messages;
    }

    /// <summary>
    /// The first page of each of many correlation ids in one query, without the envelopes: the documents created after
    /// <c>AfterUtc</c>, in sweep order, at most <paramref name="pageSize"/> of an id. How the dispatch sweep finds the few
    /// waits that have something new (<see cref="LoadMessagesByIdAsync"/> brings the envelopes).
    /// <para>
    /// A query cannot limit what it returns for each id, so an answer that would hold more than
    /// <see cref="MostFirstPageDocuments"/> is not used: the sweep reads each id by itself then.
    /// </para>
    /// </summary>
    /// <returns>One page per request, in the order of the requests; <c>null</c> for one that has to be read by itself.</returns>
    public async Task<IReadOnlyList<MongoDbChannelMessage>?[]> LoadFirstPagesAsync(
        IReadOnlyList<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)> requests,
        int pageSize,
        CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var documents = await _messages.Find(BuildFirstPagesFilter(requests))
            .Project(WithoutEnvelopeProjection)
            .Limit(MostFirstPageDocuments + 1)
            .ToListAsync(cancellationToken).ConfigureAwait(false);
        if (documents.Count > MostFirstPageDocuments)
            return new IReadOnlyList<MongoDbChannelMessage>?[requests.Count];

        // The server's order within a millisecond is that of the ids' bytes, which their text has as well.
        var messages = ToMessages(documents)
            .Select(static message => message with { EnvelopeJson = null }) // Left out above, which reads as an empty one.
            .OrderBy(static message => message.CreatedAtUtc)
            .ThenBy(static message => message.Id.ToString("N"), StringComparer.Ordinal)
            .ToLookup(static message => message.CorrelationId, StringComparer.Ordinal);
        var pages = new IReadOnlyList<MongoDbChannelMessage>?[requests.Count];
        for (var i = 0; i < pages.Length; i++)
        {
            var after = requests[i].AfterUtc;
            pages[i] = [.. messages[requests[i].CorrelationId].Where(message => message.CreatedAtUtc > after).Take(pageSize)];
        }

        return pages;
    }

    internal const int MostFirstPageDocuments = 10_000;

    /// <summary>
    /// The filter of <see cref="LoadFirstPagesAsync"/>. The waits that have had no document yet, as most have, share one
    /// condition with the earliest of their instants, which is a single index scan. It rarely brings older documents
    /// along: only for a wait that has taken an id over from another one. A wait that has had some gets a condition of its
    /// own, or each query would read its history again. Each condition is complete, the expiry included, because the
    /// server plans the branches of an <c>$or</c> one by one only when nothing stands beside it.
    /// </summary>
    internal static FilterDefinition<MongoChannelMessageDocument> BuildFirstPagesFilter(
        IReadOnlyList<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)> requests)
    {
        var filter = Builders<MongoChannelMessageDocument>.Filter;
        var conditions = new List<FilterDefinition<MongoChannelMessageDocument>>();
        var withoutDocuments = requests.Where(static request => !request.HasOlderRows).ToList();
        if (withoutDocuments.Count > 0)
        {
            conditions.Add(
                filter.In(item => item.CorrelationId, withoutDocuments.Select(static request => request.CorrelationId))
                & filter.Gt(item => item.CreatedAtUtc, withoutDocuments.Min(static request => request.AfterUtc).UtcDateTime)
                & NotExpiredOnServerClock<MongoChannelMessageDocument>());
        }

        foreach (var (correlationId, afterUtc, hasOlderRows) in requests)
        {
            if (hasOlderRows)
            {
                conditions.Add(
                    filter.Eq(item => item.CorrelationId, correlationId)
                    & filter.Gt(item => item.CreatedAtUtc, afterUtc.UtcDateTime)
                    & NotExpiredOnServerClock<MongoChannelMessageDocument>());
            }
        }

        return conditions.Count == 1 ? conditions[0] : filter.Or(conditions);
    }

    /// <summary>
    /// Atomically claims a message for live delivery via <c>findOneAndUpdate</c>: sets
    /// <c>acked_at</c> unless the publisher has already routed it to the lost-subscriber path
    /// (<c>recovery_claimed</c>). Returns <c>false</c> when recovery owns the message, so a
    /// slow-but-live waiter does not deliver a response the recovery callback already handled.
    /// Multiple processes may each win this claim, preserving cross-process fan-out, because it
    /// gates only on <c>recovery_claimed</c>, not on <c>acked_at</c>.
    /// <para>
    /// <paramref name="onSending"/> runs right before the claim's command is sent, and
    /// <paramref name="cancellationToken"/> stops the claim only until then. A claim that fails
    /// earlier left the message as it was; one that fails later may have been applied.
    /// <paramref name="givenUp"/> ends the claim after that too, for a caller that has given it up and
    /// wants its connection back.
    /// </para>
    /// </summary>
    public async Task<bool> TryClaimForDeliveryAsync(Guid messageId, CancellationToken cancellationToken, Action? onSending = null, CancellationToken givenUp = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        // The sequence value is drawn BEFORE the claim lands, so its position reflects when this
        // delivery happened relative to subscription registrations (which draw from the same
        // counter). An unused draw on an already-acked row leaves a harmless gap; $ifNull keeps
        // the FIRST claim's stamp, mirroring acked_at.
        var ackSeq = await DrawAckSequenceAsync(cancellationToken).ConfigureAwait(false);
        onSending?.Invoke();
        MongoChannelMessageDocument? claimed;
        try
        {
            claimed = await _messages.FindOneAndUpdateAsync(
                BuildDeliveryClaimFilter(messageId),
                BuildDeliveryClaimUpdate(ackSeq),
                new FindOneAndUpdateOptions<MongoChannelMessageDocument> { ReturnDocument = ReturnDocument.After, Projection = IdOnlyProjection },
                givenUp).ConfigureAwait(false);
        }
        catch (Exception ex) when (MongoWriteConcerns.IsReplicationTimeout(ex))
        {
            // The claim ran on the primary and only its majority acknowledgement timed out, so acked_at
            // may already be stamped — and the publisher's acknowledgement poll and its recovery claim
            // both read that stamp as "delivered". Thrown here, the error would leave the response
            // acknowledged but never dispatched. What the claim left behind is its outcome: a document
            // carrying acked_at and still not recovery-claimed (recovery_claimed only ever moves one
            // way, and never once acked_at is set) is one a delivery claim won. The claim's own filter
            // is NOT re-evaluated: its expiry check, run a wtimeout after the claim, would report a
            // response that expired in between as unclaimed although the claim had stamped it —
            // acknowledged and lost. The cost of reading the stamp instead is at worst a re-dispatch of
            // a fan-out response that expired before this claim.
            claimed = await ReadOnPrimaryAsync(BuildDeliveryClaimReadBackFilter(messageId), IdOnlyProjection, givenUp).ConfigureAwait(false);
            LogReplicationTimeout(ex, "delivery claim", messageId);
        }

        return claimed is not null;
    }

    internal static FilterDefinition<MongoChannelMessageDocument> BuildDeliveryClaimFilter(Guid messageId)
        => Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, messageId)
           & Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.RecoveryClaimed, false)
           & NotExpiredOnServerClock<MongoChannelMessageDocument>();

    /// <summary>What a delivery claim whose majority acknowledgement lapsed reads back: the stamp it leaves.</summary>
    internal static FilterDefinition<MongoChannelMessageDocument> BuildDeliveryClaimReadBackFilter(Guid messageId)
        => Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, messageId)
           & Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.RecoveryClaimed, false)
           & Builders<MongoChannelMessageDocument>.Filter.Ne(item => item.AckedAtUtc, null);

    internal static UpdateDefinition<MongoChannelMessageDocument> BuildDeliveryClaimUpdate(long ackSeq)
        => Builders<MongoChannelMessageDocument>.Update.Pipeline(new[]
        {
            // Both fields are computed from the PRE-update document (one $set stage), and the sequence
            // is stamped ONLY when this same update transitions acked_at from null: a document acked by
            // a version without the sequence must stay unsequenced. Back-filling it on a later fan-out
            // re-claim would pair an OLD acked_at with a FRESH sequence value, and a waiter that
            // registered in the original ack's tick would then read the tie as post-registration
            // fan-out, replaying a response its predecessor consumed.
            new BsonDocument("$set", new BsonDocument
            {
                ["acked_at"] = new BsonDocument("$ifNull", new BsonArray { "$acked_at", "$$NOW" }),
                ["acked_seq"] = new BsonDocument("$cond", new BsonArray
                {
                    new BsonDocument("$eq", new BsonArray { new BsonDocument("$ifNull", new BsonArray { "$acked_at", BsonNull.Value }), BsonNull.Value }),
                    ackSeq,
                    "$acked_seq"
                })
            })
        });

    private async Task<long> DrawAckSequenceAsync(CancellationToken cancellationToken)
    {
        BsonDocument? counter;
        try
        {
            counter = await _counters.FindOneAndUpdateAsync<BsonDocument>(
                new BsonDocument("_id", "ack_seq"),
                new BsonDocument("$inc", new BsonDocument("seq", 1L)),
                new FindOneAndUpdateOptions<BsonDocument, BsonDocument> { IsUpsert = true, ReturnDocument = ReturnDocument.After },
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (MongoWriteConcerns.IsReplicationTimeout(ex))
        {
            // The $inc applied on the primary; only its reply (the drawn value) is lost. The counter as
            // read now is at or past that draw and is read before the claim lands, so it orders the
            // delivery against registrations exactly as a draw made at this read would — a registration
            // that drew in between ties it, and the watermark resolves a tie conservatively, as
            // history. Thrown here, the error would stall every delivery claim for as long as the set
            // stays degraded.
            counter = await _countersReadBack.Find(new BsonDocument("_id", "ack_seq")).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
            if (counter is null)
                throw;
            SafeLog.Try(() => _logger.LogDebug(ex, "MongoDB channel ack-sequence draw was applied on the primary, but its majority acknowledgement timed out; using the counter's current value."));
        }

        return counter["seq"].ToInt64();
    }

    /// <summary>
    /// Atomically claims a message for the lost-subscriber path: sets <c>recovery_claimed</c> only
    /// while no waiter has delivered (<c>acked_at</c> is still null). Returns <c>true</c> when
    /// recovery wins; <c>false</c> means a live waiter already took the message, so the publisher
    /// must not also fire the recovery callback. Document-level atomicity of
    /// <c>findOneAndUpdate</c> serializes this against <see cref="TryClaimForDeliveryAsync"/>.
    /// </summary>
    public async Task<bool> TryClaimForRecoveryAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        MongoChannelMessageDocument? claimed;
        try
        {
            claimed = await CallAsync(
                token => _messages.FindOneAndUpdateAsync(
                    BuildRecoveryClaimFilter(messageId),
                    Builders<MongoChannelMessageDocument>.Update.Set(item => item.RecoveryClaimed, true),
                    new FindOneAndUpdateOptions<MongoChannelMessageDocument> { ReturnDocument = ReturnDocument.After, Projection = IdOnlyProjection },
                    token),
                WriteTimeLimit,
                "The MongoDB channel's recovery claim",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (MongoWriteConcerns.IsReplicationTimeout(ex))
        {
            // As for the delivery claim: the claim ran on the primary. recovery_claimed is set only by
            // the publisher's recovery claim, and only while acked_at is null — after which no delivery
            // claim can match — so a document carrying it is one recovery won. Thrown here, the error
            // would fail a publish whose response is stored already, and the ingress would publish it
            // again under a new id.
            claimed = await ReadOnPrimaryAsync(
                Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, messageId)
                & Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.RecoveryClaimed, true),
                IdOnlyProjection,
                cancellationToken).ConfigureAwait(false);
            LogReplicationTimeout(ex, "recovery claim", messageId);
        }

        return claimed is not null;
    }

    internal static FilterDefinition<MongoChannelMessageDocument> BuildRecoveryClaimFilter(Guid messageId)
        => Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, messageId)
           & Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.AckedAtUtc, null);

    /// <summary>
    /// Whether the message is still stored, taken or not: tells a claim that matched no document because a
    /// waiter was faster from one whose message is gone. Read on the primary at local concern, so that a
    /// message whose majority acknowledgement is still outstanding counts as stored.
    /// </summary>
    public async Task<bool> MessageExistsAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await ReadOnPrimaryAsync(
            Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, messageId),
            IdOnlyProjection,
            cancellationToken).ConfigureAwait(false) is not null;
    }

    /// <summary>Returns the server's current UTC time, used as a clock-safe delivery watermark.</summary>
    public async Task<DateTimeOffset> GetServerTimeUtcAsync(CancellationToken cancellationToken)
    {
        // Primary, explicitly: the watermark must come from the clock whose $$NOW stamps the rows
        // it bounds — a secondary's localTime can lag or skew from the primary's.
        var reply = await CallAsync(
            token => _database.RunCommandAsync<BsonDocument>(new BsonDocument("hello", 1), ReadPreference.Primary, token),
            CommandTimeLimit,
            "The MongoDB channel's look at the server's clock",
            cancellationToken).ConfigureAwait(false);
        return reply.TryGetValue("localTime", out var localTime) && localTime is BsonDateTime serverTime
            ? new DateTimeOffset(serverTime.ToUniversalTime(), TimeSpan.Zero)
            : DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// A subscription's registration watermark: the server's UTC clock (for the created-at bound)
    /// and a fresh position in the monotonic ack sequence (for the exact acked-history bound —
    /// see the watermark in the shared channel base). Drawn by ONE atomic counter update whose
    /// pipeline advances the sequence and stamps <c>$$NOW</c> in the same document write
    /// (PG/SqlServer single-statement parity): with separate clock and sequence round trips, a
    /// delivery claim landing between them pairs a same-millisecond <c>acked_at</c> with a lower
    /// sequence, and the same-tick tie-breaker then files a legitimate fan-out delivery as
    /// history.
    /// </summary>
    public async Task<(DateTimeOffset ServerTimeUtc, long StartSeq)> GetSubscriptionStartAsync(CancellationToken cancellationToken)
    {
        var counter = await CallAsync(
            token => _counters.FindOneAndUpdateAsync<BsonDocument>(
                new BsonDocument("_id", "ack_seq"),
                BuildSubscriptionStartPipeline(),
                new FindOneAndUpdateOptions<BsonDocument, BsonDocument> { IsUpsert = true, ReturnDocument = ReturnDocument.After },
                token),
            WriteTimeLimit,
            "The MongoDB channel's start of a wait",
            cancellationToken).ConfigureAwait(false);

        // The pipeline stamps drawn_at from $$NOW unconditionally, so anything else is a driver
        // anomaly. Failing beats an app-clock fallback, which would silently feed a client clock
        // into the server-clock watermark this draw exists to protect.
        return counter is not null
               && counter.TryGetValue("drawn_at", out var drawnAt)
               && drawnAt is BsonDateTime serverTime
            ? (new DateTimeOffset(serverTime.ToUniversalTime(), TimeSpan.Zero), counter["seq"].ToInt64())
            : throw new InvalidOperationException(
                "MongoDB subscription-start draw returned no server-stamped counter document despite IsUpsert + ReturnDocument.After; the registration watermark is unknown.");
    }

    /// <summary>
    /// Counter-update pipeline for a subscription registration: advances the monotonic ack
    /// sequence AND stamps the draw with the server clock in one atomic document update, so no
    /// delivery claim can interleave between the sequence draw and the clock read.
    /// <c>$ifNull</c> seeds a fresh counter document at 1, matching the delivery claim's
    /// <c>$inc</c> upsert.
    /// </summary>
    internal static UpdateDefinition<BsonDocument> BuildSubscriptionStartPipeline()
        => Builders<BsonDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["seq"] = new BsonDocument("$add", new BsonArray { new BsonDocument("$ifNull", new BsonArray { "$seq", 0L }), 1L }),
                ["drawn_at"] = "$$NOW"
            })
        });

    public async Task<bool> IsMessageAcknowledgedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var filter = Builders<MongoChannelMessageDocument>.Filter.Eq(item => item.Id, messageId)
                     & NotExpiredOnServerClock<MongoChannelMessageDocument>();
        // Direct member projection, not an anonymous type: anonymous projections lower to the
        // RequiresUnreferencedCode Expression.New(ctor, args, members) overload, which the ILC
        // trim analysis rejects (Roslyn's analyzer skips compiler-lowered expression trees, so
        // only Native AOT publishes catch it). Missing document and unacked document both come
        // back as null, which is exactly the contract here.
        var ackedAtUtc = await CallAsync(
            token => _messages.Find(filter).Project(item => item.AckedAtUtc).FirstOrDefaultAsync(token),
            AcknowledgementPollTimeLimit,
            "The MongoDB channel's look for an acknowledgement",
            cancellationToken).ConfigureAwait(false);
        return ackedAtUtc is not null;
    }

    public async Task UpsertSubscriberAsync(string correlationId, Guid registrationId, string instanceId, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await CallAsync(
            token => _subscribers.UpdateOneAsync(
                Builders<MongoChannelSubscriberDocument>.Filter.Eq(item => item.Id, RegistrationKey(correlationId, registrationId)),
                BuildSubscriberUpsertPipeline(correlationId, registrationId, instanceId, ttl),
                new UpdateOptions { IsUpsert = true },
                token),
            WriteTimeLimit,
            "The MongoDB channel's registration of a waiter",
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Upsert pipeline for a subscriber liveness document, with <c>expires_at</c> computed on the
    /// server clock ($$NOW) — app-clock liveness math would let a skewed client look dead (or
    /// immortal) to publishers comparing against server-side expiry.
    /// </summary>
    internal static UpdateDefinition<MongoChannelSubscriberDocument> BuildSubscriberUpsertPipeline(
        string correlationId,
        Guid registrationId,
        string instanceId,
        TimeSpan ttl)
        => Builders<MongoChannelSubscriberDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["correlation_id"] = Literal(correlationId),
                ["registration_id"] = new BsonBinaryData(registrationId, GuidRepresentation.Standard),
                ["instance_id"] = Literal(instanceId),
                ["expires_at"] = new BsonDocument("$add", new BsonArray { "$$NOW", ttl.TotalMilliseconds })
            })
        });

    public async Task HeartbeatSubscribersAsync(
        string instanceId,
        IReadOnlyCollection<(string CorrelationId, Guid RegistrationId)> registrations,
        TimeSpan ttl,
        CancellationToken cancellationToken)
    {
        if (registrations.Count == 0)
            return;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // Per-registration upserts rather than one bare UpdateMany: the caller only heartbeats
        // registrations that are live in this process, so a missing document means the TTL reaper
        // deleted it (e.g. after a >timeout stall) — re-creating it here is what brings the waiter
        // back from "permanently invisible". Same document shape as UpsertSubscriberAsync.
        var writes = new List<WriteModel<MongoChannelSubscriberDocument>>(registrations.Count);
        foreach (var (correlationId, registrationId) in registrations)
        {
            writes.Add(new UpdateOneModel<MongoChannelSubscriberDocument>(
                Builders<MongoChannelSubscriberDocument>.Filter.Eq(item => item.Id, RegistrationKey(correlationId, registrationId)),
                BuildSubscriberUpsertPipeline(correlationId, registrationId, instanceId, ttl))
            {
                IsUpsert = true
            });
        }

        // Acknowledged by the primary alone, like the transport's lease writes: the row lives for seconds
        // and is written again before it expires, so waiting for a majority buys nothing. On a set that
        // cannot give one (a primary-secondary-arbiter set with its secondary down) every call would end in
        // an error after the whole wtimeout, although the primary has renewed the rows.
        await _subscribersHeartbeat.BulkWriteAsync(
            writes,
            new BulkWriteOptions { IsOrdered = false },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteSubscriberAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await CallAsync(
            token => _subscribers.DeleteOneAsync(
                Builders<MongoChannelSubscriberDocument>.Filter.Eq(item => item.Id, RegistrationKey(correlationId, registrationId)),
                token),
            WriteTimeLimit,
            "The MongoDB channel's removal of a waiter",
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var filter = Builders<MongoChannelSubscriberDocument>.Filter.Eq(item => item.CorrelationId, correlationId)
                     & NotExpiredOnServerClock<MongoChannelSubscriberDocument>();
        // Simple (binary) collation pinned, as the Mongo transport pins it. Under an
        // operator-provisioned case- or accent-folding default collation, a count for "ABC" would count
        // "abc"'s live waiter: a publish to "ABC" would take the live route and sit out the whole
        // confirmation budget before recovery, and the watchdog would never see "ABC" as stale. A count
        // has no rows for the dispatch loop's ordinal re-check to screen. (A folding collection loses
        // index use for this query — the transport's documented trade-off.)
        return await CallAsync(
            token => _subscribers.CountDocumentsAsync(filter, SimpleCollationCount, token),
            CommandTimeLimit,
            "The MongoDB channel's count of the live waiters",
            cancellationToken).ConfigureAwait(false);
    }

    private static readonly CountOptions SimpleCollationCount = new() { Collation = Collation.Simple };

    /// <summary>
    /// Server-clock expiry filter (<c>$expr: expires_at &gt; $$NOW</c>): message, liveness, and
    /// recovery expiry are all stamped with $$NOW, so comparing them against the app clock would
    /// reintroduce the clock-skew hole the server-side stamps exist to close.
    /// </summary>
    internal static FilterDefinition<TDocument> NotExpiredOnServerClock<TDocument>()
        => new BsonDocument("$expr", new BsonDocument("$gt", new BsonArray { "$expires_at", "$$NOW" }));

    /// <summary>
    /// Watches the message collection with a change stream and invokes
    /// <paramref name="onNotification"/> with the correlation id of every inserted response. One
    /// stream serves every local waiter — the caller routes the id to the right subscription — so
    /// waiter count never multiplies server-side cursors. Runs until cancellation, a stream error or
    /// a stream that no longer answers; <paramref name="onOpened"/> runs once the stream is open, and
    /// <paramref name="onAnswered"/> whenever the server has answered, about once a second.
    /// </summary>
    public async Task WatchMessagesAsync(Func<string?, Task> onNotification, CancellationToken cancellationToken, Action? onOpened = null, Action? onAnswered = null)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var cursor = await CallAsync(
            token => _messagesWatched.WatchAsync(
                BuildMessageWatchPipeline(),
                new ChangeStreamOptions { FullDocument = ChangeStreamFullDocumentOption.UpdateLookup },
                token),
            CommandTimeLimit,
            "Opening the MongoDB change stream",
            cancellationToken).ConfigureAwait(false);
        var read = Task.FromResult(true);
        try
        {
            onOpened?.Invoke();
            onAnswered?.Invoke();
            while (await BoundedCall.RunAsync(
                       token => read = cursor.MoveNextAsync(token),
                       WatchReadLimit,
                       "Reading the MongoDB change stream",
                       cancellationToken,
                       Clock).ConfigureAwait(false))
            {
                onAnswered?.Invoke();
                foreach (var change in cursor.Current)
                    await onNotification(change.FullDocument?.CorrelationId).ConfigureAwait(false);
            }
        }
        finally
        {
            DisposeAfter(read, cursor);
        }
    }

    /// <summary>
    /// Disposes a cursor whose last read is <paramref name="read"/>. Unless that went well, not on the
    /// spot: it may still be using the cursor, and Dispose sends killCursors and waits up to 10 s for a
    /// server that may be the reason, while the caller has to learn at once that it has no wake.
    /// </summary>
    private static void DisposeAfter(Task read, IDisposable cursor)
    {
        if (read.IsCompletedSuccessfully)
            cursor.Dispose();
        else
            _ = DisposeAfterAsync(read, cursor);
    }

    private static async Task DisposeAfterAsync(Task read, IDisposable cursor)
    {
        await read.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ForceYielding);
        try
        {
            cursor.Dispose();
        }
        catch
        {
            // The server closes a cursor nobody reads by itself.
        }
    }

    /// <summary>
    /// How long one read of the change stream may take. The server answers each one after a second
    /// even when nothing was inserted, so a read that takes this long has lost its server without the
    /// connection being closed: a host that vanished, a firewall that dropped the idle connection.
    /// The driver notices the first after about 40 s and the second not at all, and until then the
    /// channel counts on wakes that no longer come. Settable, like <see cref="Clock"/>, only so a test
    /// can shorten it.
    /// </summary>
    internal TimeSpan WatchReadLimit { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>The clock <see cref="WatchReadLimit"/> and the time limits of the calls run on (test seam).</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>
    /// The time limit of a call: what the SQL channels get from their drivers. This driver waits for a
    /// reply without one unless the application configures it (<c>socketTimeoutMS</c>), and on a
    /// connection that ended without a word, as behind a firewall that forgot it, that is until the
    /// operating system gives up, about 15 minutes on Linux. A publish would stand still for as long, and
    /// the response handler it runs in with it; so would the registration of a waiter.
    /// <para>
    /// The driver drops the connection of a call that is given up, so the next one is not handed the dead
    /// one. Not covered: the index work of the first use, which may take long for good reason and is waited
    /// for no longer than this, and what the shared channel base limits itself, the dispatch loop's reads,
    /// the delivery claim and the heartbeat. Settable only so a test can shorten it.
    /// </para>
    /// </summary>
    internal TimeSpan CommandTimeLimit { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>The limit of a write, which also waits for its replication.</summary>
    private TimeSpan WriteTimeLimit => CommandTimeLimit + _replicationWait;

    /// <summary>
    /// The limit of a step of the watchdog's scan. The first one sorts all the registrations there are, and
    /// nobody waits for it: a limit that a large collection cannot keep would end every scan.
    /// </summary>
    private TimeSpan ScanTimeLimit => 10 * CommandTimeLimit;

    /// <summary>
    /// The limit of a poll for an acknowledgement: half of the time its publisher waits, so that one
    /// without an answer does not use up the time for the next, but a second at least, which a healthy
    /// server under load may need, and no more than the default of that time gives: a publisher that waits longer,
    /// for predicates that take long, still has to notice a dead connection soon.
    /// </summary>
    private TimeSpan AcknowledgementPollTimeLimit
    {
        get
        {
            var half = _options.DeliveryConfirmationTimeout / 2;
            var (atLeast, atMost) = (TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2.5));
            half = half < atLeast ? atLeast : half < atMost ? half : atMost;
            return half < CommandTimeLimit ? half : CommandTimeLimit;
        }
    }

    /// <summary>
    /// Runs one call of the driver under <paramref name="limit"/>. When that lapses, the error also says
    /// what the driver knows of the servers: for a deployment that cannot be reached the driver reports it
    /// itself, but not before its own server selection timeout, 30 s by default.
    /// </summary>
    private async Task<T> CallAsync<T>(Func<CancellationToken, Task<T>> call, TimeSpan limit, string what, CancellationToken cancellationToken)
    {
        try
        {
            return await BoundedCall.RunAsync(call, limit, what, cancellationToken, Clock).ConfigureAwait(false);
        }
        catch (TimeoutException ex) when (IsLapse(ex) && _database.Client?.Cluster?.Description is { } servers)
        {
            throw new TimeoutException($"{ex.Message} The driver's view of the servers is {servers}.", ex.InnerException);
        }
    }

    /// <summary>
    /// Whether the limit of <see cref="CallAsync"/> ended the call, so that nobody knows what became of it.
    /// The driver throws the same type, without a cause, when it found no server to send the command to.
    /// </summary>
    private static bool IsLapse(TimeoutException exception) => exception.InnerException is TimeoutException;

    /// <summary>
    /// Change-stream pipeline for response wakes: a <c>$match</c> on insert events. The correlation id
    /// travels in the event's full document, letting the dispatcher scan only the signaled correlation
    /// id — the targeted-wake contract. The <c>$project</c> keeps only that id (plus the event's
    /// <c>_id</c> resume token, which an inclusion projection keeps implicitly, and its operation
    /// type): every process watches every insert, and the full envelope shipped to every watcher, just
    /// to read one field, would cost payload × watchers on every publish.
    /// </summary>
    internal static PipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>> BuildMessageWatchPipeline()
        => new EmptyPipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>>()
            .Match(change => change.OperationType == ChangeStreamOperationType.Insert)
            .Project(new BsonDocumentProjectionDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>>(
                new BsonDocument
                {
                    ["operationType"] = 1,
                    ["fullDocument.correlation_id"] = 1
                }));

    /// <summary>The fault classification the shared channel base retries its post-insert store calls on.</summary>
    internal static bool IsTransient(Exception exception) => MongoTransientFaults.IsTransient(exception);

    /// <summary>Returns <c>true</c> when the server rejected the change stream itself (not a transient cursor error).</summary>
    internal static bool IsChangeStreamUnsupported(Exception exception)
        => exception is MongoCommandException commandException
           && (commandException.Code == 40573
               || commandException.Message.Contains("only supported on replica sets", StringComparison.OrdinalIgnoreCase));

    internal static string RegistrationKey(string correlationId, Guid registrationId)
        => $"{correlationId}:{registrationId:N}";

    /// <summary>
    /// A caller-supplied string as a pipeline-update VALUE. The upserts are aggregation pipelines,
    /// where a plain string beginning with <c>$</c> is read as a field path (<c>$$</c>: a variable). A
    /// correlation id like <c>"$order-17"</c> would resolve to a missing field and not be stored: the
    /// subscriber and recovery documents would lose their <c>correlation_id</c>, every lookup for the
    /// id would match nothing, and each response for it would be silently dropped. The transport and
    /// flow stores wrap their user strings the same way.
    /// </summary>
    private static BsonDocument Literal(string value) => new("$literal", value);

    /// <summary>
    /// Name of the derived ack-counter collection. Part of the effective collection-name plan:
    /// options validation must keep the configured collections distinct from this derived name,
    /// or counter documents land in (for example) the TTL-indexed recovery collection, where the
    /// reaper would silently delete the ack sequence and reset the same-tick tie-breaker.
    /// </summary>
    internal static string CountersCollectionName(string messageCollection) => $"{messageCollection}_counters";

    /// <summary>Validates a MongoDB collection name coming from options.</summary>
    public static void ValidateCollectionName(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new InvalidOperationException($"{nameof(MongoDbAsyncResponseChannelOptions)}.{name} must be configured.");
        if (value.Contains('$') || value.Contains('\0')
            || value.StartsWith("system.", StringComparison.Ordinal) || value.Contains(".system.", StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{name} '{value}' must be a valid MongoDB collection name (no '$' or NUL characters, not in or containing the reserved system namespace).");
        if (string.Equals(value, MongoOwnershipLedger.CollectionName, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{name} '{value}' is reserved for the cross-component ownership ledger.");
    }

    /// <summary>Disposes the Mongo client when the store created (and therefore owns) it.</summary>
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
/// <c>[BsonIgnoreExtraElements]</c> is load-bearing, as on the transport's and flow store's
/// documents: the driver's default is to THROW for any element outside this class map, so the
/// next element a newer build adds would break older hosts mid rolling deploy — a claim that
/// committed <c>acked_at</c> and then failed to deserialize its reply, a hydration read, a
/// change-stream event. Unknown elements are ignored instead.
/// <para>
/// The instants are pinned to BSON dates (<see cref="UtcBsonDateSerializer"/>), whatever
/// <see cref="DateTime"/> serializer the host registered globally: the server stamps them with
/// <c>$$NOW</c>, so a date filter rendered through a host-wide String representation would never match
/// (the sweep would find no response), and a host's own string serializer would throw on every read.
/// The <see cref="Guid"/> ids are pinned the same way (<see cref="StandardBsonGuidSerializer"/>): under
/// a host's own <see cref="Guid"/> serializer the class map could not be built at all. So is the string
/// id: a host's convention that stores string ids as <c>ObjectId</c> would refuse every one of them.
/// </para>
/// </remarks>
[BsonIgnoreExtraElements]
internal sealed class MongoRecoveryStateDocument
{
    [BsonId]
    [BsonElement("_id")]
    [BsonSerializer(typeof(StringSerializer))]
    public string Id { get; set; } = "";

    [BsonElement("correlation_id")]
    public string CorrelationId { get; set; } = "";

    [BsonElement("registration_id")]
    [BsonSerializer(typeof(StandardBsonGuidSerializer))]
    public Guid RegistrationId { get; set; }

    [BsonElement("state_json")]
    public string StateJson { get; set; } = "";

    [BsonElement("expires_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime ExpiresAtUtc { get; set; }

    [BsonElement("registered_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime RegisteredAtUtc { get; set; }
}

/// <remarks>
/// <c>[BsonIgnoreExtraElements]</c> is load-bearing, as on the transport's and flow store's
/// documents: the driver's default is to THROW for any element outside this class map, so the
/// next element a newer build adds would break older hosts mid rolling deploy — a claim that
/// committed <c>acked_at</c> and then failed to deserialize its reply, a hydration read, a
/// change-stream event. Unknown elements are ignored instead.
/// <para>
/// The instants are pinned to BSON dates (<see cref="UtcBsonDateSerializer"/>), whatever
/// <see cref="DateTime"/> serializer the host registered globally: the server stamps them with
/// <c>$$NOW</c>, so a date filter rendered through a host-wide String representation would never match
/// (the sweep would find no response), and a host's own string serializer would throw on every read.
/// The <see cref="Guid"/> ids are pinned the same way (<see cref="StandardBsonGuidSerializer"/>): under
/// a host's own <see cref="Guid"/> serializer the class map could not be built at all.
/// </para>
/// </remarks>
[BsonIgnoreExtraElements]
internal sealed class MongoChannelMessageDocument
{
    [BsonId]
    [BsonElement("_id")]
    [BsonSerializer(typeof(StandardBsonGuidSerializer))]
    public Guid Id { get; set; }

    [BsonElement("correlation_id")]
    public string CorrelationId { get; set; } = "";

    /// <summary>Null only on a sweep projection of an acknowledged or recovery-claimed document (<see cref="MongoDbChannelStore.SweepProjection"/>).</summary>
    [BsonElement("envelope_json")]
    public string? EnvelopeJson { get; set; } = "";

    [BsonElement("created_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime CreatedAtUtc { get; set; }

    [BsonElement("expires_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime ExpiresAtUtc { get; set; }

    [BsonElement("acked_at")]
    [BsonSerializer(typeof(NullableUtcBsonDateSerializer))]
    public DateTime? AckedAtUtc { get; set; }

    [BsonElement("acked_seq")]
    public long? AckedSeq { get; set; }

    [BsonElement("recovery_claimed")]
    public bool RecoveryClaimed { get; set; }
}

/// <remarks>
/// <c>[BsonIgnoreExtraElements]</c> is load-bearing, as on the transport's and flow store's
/// documents: the driver's default is to THROW for any element outside this class map, so the
/// next element a newer build adds would break older hosts mid rolling deploy — a claim that
/// committed <c>acked_at</c> and then failed to deserialize its reply, a hydration read, a
/// change-stream event. Unknown elements are ignored instead.
/// <para>
/// The instants are pinned to BSON dates (<see cref="UtcBsonDateSerializer"/>), whatever
/// <see cref="DateTime"/> serializer the host registered globally: the server stamps them with
/// <c>$$NOW</c>, so a date filter rendered through a host-wide String representation would never match
/// (the sweep would find no response), and a host's own string serializer would throw on every read.
/// The <see cref="Guid"/> ids are pinned the same way (<see cref="StandardBsonGuidSerializer"/>): under
/// a host's own <see cref="Guid"/> serializer the class map could not be built at all. So is the string
/// id: a host's convention that stores string ids as <c>ObjectId</c> would refuse every one of them.
/// </para>
/// </remarks>
[BsonIgnoreExtraElements]
internal sealed class MongoChannelSubscriberDocument
{
    [BsonId]
    [BsonElement("_id")]
    [BsonSerializer(typeof(StringSerializer))]
    public string Id { get; set; } = "";

    [BsonElement("correlation_id")]
    public string CorrelationId { get; set; } = "";

    [BsonElement("registration_id")]
    [BsonSerializer(typeof(StandardBsonGuidSerializer))]
    public Guid RegistrationId { get; set; }

    [BsonElement("instance_id")]
    public string InstanceId { get; set; } = "";

    [BsonElement("expires_at")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime ExpiresAtUtc { get; set; }
}
