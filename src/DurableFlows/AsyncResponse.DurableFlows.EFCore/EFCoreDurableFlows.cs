using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using AsyncResponse;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.Internal;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the Entity Framework Core durable-flow state store.</summary>
    public static class EFCoreDurableFlowServiceCollectionExtensions
    {
        /// <summary>
        /// Stores durable-flow state in a table hosted by the application's own
        /// <typeparamref name="TContext"/>. Map the table into the context's model with
        /// <see cref="EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows"/>
        /// so it rides the application's migration pipeline; the store itself never runs DDL.
        /// <para>
        /// Each operation resolves a fresh context: from <see cref="IDbContextFactory{TContext}"/>
        /// when one is registered (<c>AddDbContextFactory</c>), otherwise the scoped
        /// <typeparamref name="TContext"/> from a new service scope (<c>AddDbContext</c>). Parallel
        /// flow executions therefore never share a <see cref="DbContext"/> instance.
        /// </para>
        /// </summary>
        public static AsyncResponseRegistrationBuilder WithEFCoreDurableFlows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.NonPublicConstructors | DynamicallyAccessedMemberTypes.PublicProperties)] TContext>(
            this AsyncResponseRegistrationBuilder builder,
            Action<EFCoreDurableFlowOptions>? configure = null)
            where TContext : DbContext
        {
            // Singleton on purpose: the store holds no DbContext (each operation leases one, see
            // above), and the executor resolves the store from a fresh scope per flow execution —
            // a scoped store would redo the mapped-model check on every run.
            builder.Services.TryAddSingleton<EFCoreFlowStateStore<TContext>>();
            return builder.WithDurableFlows<EFCoreFlowStateStore<TContext>, EFCoreDurableFlowOptions>(configure);
        }
    }
}

namespace AsyncResponse.DurableFlows.EFCore
{
/// <summary>Options for the Entity Framework Core durable-flow state store.</summary>
public sealed class EFCoreDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>
    /// How often <see cref="EFCoreFlowStateStore{TContext}.TryCreateAsync"/> opportunistically runs a
    /// budgeted prune of expired rows: batches of 1000 until one comes back short or
    /// <see cref="PruneBudget"/> lapses (loads already treat expired state as absent; pruning
    /// bounds table growth). Zero or negative prunes on every save. Default: 5 minutes.
    /// </summary>
    public TimeSpan PruneInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Wall-clock budget one opportunistic prune may spend draining expired rows in batches of
    /// 1000 after its first batch (the first always runs). A single batch per interval capped
    /// cleanup at ~3 rows/second, which any busier instance outgrew forever; the prune now drains
    /// batches until one comes back short or this budget lapses, and reports the outcome on the
    /// <c>AsyncResponse</c> meter (<c>asyncresponse.flow_state.pruned_rows</c>,
    /// <c>prune_failures</c>, <c>prune_budget_exhausted</c>) and the store's logger. The create
    /// that triggers the prune waits for it, so this bounds that create's added latency. Zero
    /// keeps the historical single batch. Default: 2 seconds.
    /// </summary>
    public TimeSpan PruneBudget { get; set; } = DurableFlowStoreShared.DefaultPruneBudget;

    /// <summary>
    /// Maximum serialized flow-state size in bytes accepted by writes; oversized ledgers fail fast
    /// with an actionable error instead of an opaque provider error. Default: <c>null</c>
    /// (unlimited — relational text/blob columns are effectively unbounded), settable as an
    /// operator budget. Set one on MySQL or MariaDB: there the whole statement must fit the
    /// server's <c>max_allowed_packet</c>, with the ledger's quotes and backslashes doubled, and
    /// this store does not check that. A budget just under half of it always fits.
    /// </summary>
    public long? MaxStateBytes { get; set; }
}

/// <summary>
/// One durable-flow ledger row, mapped into the application's <see cref="DbContext"/> by
/// <see cref="EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows"/>.
/// Column names match the other AsyncResponse.DurableFlows.* relational packages, so the table is
/// interchangeable with theirs.
/// <para>
/// Not sealed, so an application context that uses lazy-loading proxies
/// (<c>UseLazyLoadingProxies</c>) can map it — EF Core refuses every sealed entity type there, and
/// this is the only supported way to host the ledger. The properties are not virtual: a context
/// using change-tracking proxies (<c>UseChangeTrackingProxies</c>) needs a dedicated
/// <see cref="DbContext"/> for the ledger.
/// </para>
/// </summary>
public class DurableFlowStateRecord
{
    /// <summary>The flow run id (primary key).</summary>
    public string FlowId { get; set; } = string.Empty;

    /// <summary>The serialized <see cref="FlowState"/> ledger.</summary>
    public string StateJson { get; set; } = string.Empty;

    /// <summary>UTC instant after which the row is treated as absent and eligible for pruning.</summary>
    public DateTime ExpiresAtUtc { get; set; }

    /// <summary>UTC instant of the last save.</summary>
    public DateTime UpdatedAtUtc { get; set; }

    /// <summary>Optimistic-concurrency revision of the durable ledger.</summary>
    public long Revision { get; set; }

    /// <summary>Current execution-lease owner, when a worker is running the flow.</summary>
    public string? LeaseId { get; set; }

    /// <summary>UTC expiry of the current execution lease.</summary>
    public DateTime? LeaseExpiresAtUtc { get; set; }
}

/// <summary>What the store needs to know of the column the application mapped the ledger to.</summary>
internal static class LedgerColumnRules
{
    /// <summary>
    /// How many characters a column of <paramref name="storeType"/> holds at most, as its type says
    /// (<c>nvarchar(256)</c>, <c>character varying(256)</c>, <c>NVARCHAR2(2000)</c>, MySQL's <c>text</c>), or
    /// <c>null</c> when it says nothing of the kind (<c>nvarchar(max)</c>, <c>longtext</c>, <c>NCLOB</c>).
    /// <para>
    /// The column's type decides, not the length the model gives the property: EF Core keeps that length also
    /// where the provider had to fall back to an unlimited type, or the application named one, and such a
    /// column holds every ledger. What cannot be told is no limit: to refuse a deployment that works is worse
    /// than to miss one that does not. SQLite takes a length and enforces none. Nor does a column count that
    /// holds <see cref="RoomyColumn"/>: the engine logs a warning for a ledger of that size.
    /// </para>
    /// </summary>
    internal static long? LedgerColumnLimit(string? providerName, string? storeType)
    {
        if (storeType is null || IsProvider("Sqlite"))
            return null;

        // MySQL has names for a length. Elsewhere "text" stands for none.
        if (IsProvider("MySql"))
        {
            if (storeType.Equals("tinytext", StringComparison.OrdinalIgnoreCase))
                return byte.MaxValue;
            if (storeType.Equals("text", StringComparison.OrdinalIgnoreCase))
                return ushort.MaxValue;
        }

        var length = storeType.AsSpan(storeType.IndexOf('(') + 1).TrimStart();
        var digits = 0;
        while (digits < length.Length && char.IsAsciiDigit(length[digits]))
            digits++;

        // A unit behind the number, as in Db2's CLOB(10M), makes it another one.
        var standsAlone = digits < length.Length && length[digits] is ')' or ',' or ' ';
        return standsAlone && long.TryParse(length[..digits], NumberStyles.None, CultureInfo.InvariantCulture, out var limit) && limit < RoomyColumn ? limit : null;

        bool IsProvider(string name) => providerName is not null && providerName.Contains(name, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The default of <see cref="DurableFlowOptions.LedgerSizeWarningBytes"/>. PostgreSQL alone lets a type declare that much.</summary>
    private const long RoomyColumn = 512 * 1024;
}

/// <summary>
/// What a provider needs from the <c>flow_id</c> collation, when it needs anything at all. Kept
/// apart from the store so the rules are one table rather than a chain of conditions inside a
/// generic type — and so both branches can be exercised without dragging in every EF Core provider.
/// </summary>
internal static class FlowIdCollationRules
{
    /// <summary>
    /// The rules for a provider whose DEFAULT collation folds case, or <c>null</c> when the default
    /// is already ordinal (PostgreSQL and SQLite compare byte-wise) or the provider is unknown — a
    /// third-party provider gets the benefit of the doubt rather than a startup failure it has no
    /// documented way to satisfy.
    /// </summary>
    internal static CaseFoldingProviderRules? CaseFoldingProvider(string? providerName) => providerName switch
    {
        not null when IsSqlServer(providerName) => new(
            "SQL Server",
            nameof(AsyncResponseFlowIdCollations.SqlServer),
            AsyncResponseFlowIdCollations.SqlServer,
            "_BIN2 collation",
            static c => c.Contains("_BIN", StringComparison.OrdinalIgnoreCase)),
        not null when providerName.Contains("MySql", StringComparison.OrdinalIgnoreCase)
            || providerName.Contains("Pomelo", StringComparison.OrdinalIgnoreCase) => new(
            "MySQL",
            nameof(AsyncResponseFlowIdCollations.MySql),
            AsyncResponseFlowIdCollations.MySql,
            "utf8mb4 _bin collation",
            // utf8mb4 only: COLLATE without CHARACTER SET makes the column that collation's
            // character set, and latin1_bin / utf8mb3_bin cannot hold every flow id.
            static c => c.StartsWith("utf8mb4_", StringComparison.OrdinalIgnoreCase)
                && c.EndsWith("_bin", StringComparison.OrdinalIgnoreCase)),
        _ => null
    };

    internal static bool IsSqlServer(string? providerName)
        => providerName is not null && providerName.Contains("SqlServer", StringComparison.OrdinalIgnoreCase);

    /// <summary>One provider's answer to "which collations compare byte-wise, and what to suggest".</summary>
    internal sealed record CaseFoldingProviderRules(
        string Name,
        string ConstantName,
        string Recommended,
        string OrdinalDescription,
        Func<string, bool> IsOrdinal);
}

/// <summary>
/// Well-known case-sensitive collations for the <c>flow_id</c> key column, one per mainstream
/// provider. Pass one to <see cref="EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows"/>
/// when the database's own collation is case-insensitive — the SQL Server and MySQL defaults are,
/// and under them two flow ids differing only in case collide on the primary key while the engine
/// treats them as two different runs.
/// </summary>
public static class AsyncResponseFlowIdCollations
{
    /// <summary>SQL Server: binary, code-point ordered.</summary>
    public const string SqlServer = "Latin1_General_100_BIN2";

    /// <summary>MySQL / MariaDB: binary comparison over utf8mb4.</summary>
    public const string MySql = "utf8mb4_bin";

    /// <summary>PostgreSQL: the C locale, which compares byte-wise.</summary>
    public const string PostgreSql = "C";

    /// <summary>SQLite: the default, already case-sensitive — named for completeness.</summary>
    public const string Sqlite = "BINARY";
}

/// <summary>Maps the durable-flow state table into an application model.</summary>
public static class EFCoreDurableFlowModelBuilderExtensions
{
    /// <summary>Default durable-flow state table name (shared with the other relational packages).</summary>
    public const string DefaultTableName = "asyncresponse_flow_state";

    /// <summary>
    /// Model annotation recording the <c>flowIdCollation</c> the mapping was configured with. The
    /// store reads it at startup to refuse a case-folding provider left on its default; the
    /// property's own collation cannot be used for that, because EF Core strips relational
    /// configuration the runtime never reads out of the runtime model.
    /// </summary>
    internal const string FlowIdCollationAnnotation = "AsyncResponse:FlowIdCollation";

    /// <summary>
    /// Maps <see cref="DurableFlowStateRecord"/> to the durable-flow state table. Call from
    /// <c>OnModelCreating</c>; the table then flows through the application's normal EF Core
    /// migrations (or <c>EnsureCreated</c>) like any other entity.
    /// </summary>
    /// <param name="modelBuilder">The application model builder.</param>
    /// <param name="tableName">Table name. Default: <see cref="DefaultTableName"/>.</param>
    /// <param name="schema">Optional schema; <c>null</c> uses the provider default.</param>
    /// <param name="flowIdCollation">
    /// Collation for the <c>flow_id</c> key column. Flow ids are compared ORDINALLY by the engine,
    /// so the column must be case-sensitive — but this package runs no DDL and cannot know which
    /// provider the application points at, and both the SQL Server and MySQL defaults are
    /// case-INSENSITIVE, which makes <c>flow-a</c> and <c>FLOW-A</c> one key: the second create
    /// fails as a duplicate and a load returns the other run's state. Pass the matching
    /// <see cref="AsyncResponseFlowIdCollations"/> constant (the sibling PostgreSQL, SQL Server,
    /// and MySQL packages pin this in their own DDL). <c>null</c> keeps the database default.
    /// </param>
    public static ModelBuilder ConfigureAsyncResponseDurableFlows(
        this ModelBuilder modelBuilder,
        string tableName = DefaultTableName,
        string? schema = null,
        string? flowIdCollation = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        ArgumentException.ThrowIfNullOrWhiteSpace(tableName);

        modelBuilder.Entity<DurableFlowStateRecord>(entity =>
        {
            entity.ToTable(tableName, schema);
            entity.HasKey(r => r.FlowId);
            // 400 matches the sibling packages' key column and stays inside every mainstream
            // provider's index-key size limit (SQL Server 900 bytes, MySQL 3072 bytes).
            entity.Property(r => r.FlowId).HasColumnName("flow_id").HasMaxLength(400);
            if (!string.IsNullOrWhiteSpace(flowIdCollation))
            {
                entity.Property(r => r.FlowId).UseCollation(flowIdCollation);
                // Also recorded as a model annotation, which survives into the runtime model the
                // store can actually read at startup.
                entity.HasAnnotation(FlowIdCollationAnnotation, flowIdCollation);
            }
            entity.Property(r => r.StateJson).HasColumnName("state_json").IsRequired();
            entity.Property(r => r.ExpiresAtUtc).HasColumnName("expires_at_utc");
            entity.Property(r => r.UpdatedAtUtc).HasColumnName("updated_at_utc");
            // The default keeps migrations emitting DEFAULT 0 (dropping it would be a schema diff in
            // every application), but a default alone makes EF treat revision 0 — every create's —
            // as "let the database generate it" and leave the column out of the INSERT, so a table
            // provisioned without the default (the shape the sibling packages document and accept)
            // rejected every new flow. ValueGeneratedNever: the INSERT always names the column.
            entity.Property(r => r.Revision).HasColumnName("revision").HasDefaultValue(0L).ValueGeneratedNever();
            entity.Property(r => r.LeaseId).HasColumnName("lease_id").HasMaxLength(64);
            entity.Property(r => r.LeaseExpiresAtUtc).HasColumnName("lease_expires_at_utc");
            entity.HasIndex(r => r.ExpiresAtUtc).HasDatabaseName($"{tableName}_expires_idx");
        });

        return modelBuilder;
    }
}

/// <summary>
/// Entity Framework Core implementation of <see cref="IFlowStateStore"/> over an
/// application-owned <typeparamref name="TContext"/>. Requires a relational provider
/// (deletes and updates use <c>ExecuteDeleteAsync</c>/<c>ExecuteUpdateAsync</c>).
/// </summary>
public sealed class EFCoreFlowStateStore<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.NonPublicConstructors | DynamicallyAccessedMemberTypes.PublicProperties)] TContext> : IFlowStateStore, IFlowStateStoreStartupProbe
    where TContext : DbContext
{
    private readonly ILogger<EFCoreFlowStateStore<TContext>>? _logger;

    // Time authority: this store deliberately keeps the app clock (DateTime.UtcNow) for expiry
    // and lease comparisons. It is provider-agnostic LINQ — there is no portable way to reference
    // the database server's clock in a translated expression — so multi-node deployments should
    // either keep worker clocks synchronized well inside the lease window or use one of the
    // provider-specific relational stores, which run all time math on the database clock.
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly EFCoreDurableFlowOptions _options;
    /// <summary>Insert attempts one <see cref="TryCreateAsync"/> makes before it trusts a duplicate-key failure.</summary>
    private const int MaxCreateAttempts = 2;

    private long _lastPruneTicks;
    private volatile bool _modelChecked;

    public EFCoreFlowStateStore(IServiceScopeFactory scopeFactory, IOptions<EFCoreDurableFlowOptions> options, ILogger<EFCoreFlowStateStore<TContext>>? logger = null)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
        _logger = logger;
        DurableFlowStoreShared.ValidateMaxStateBytes(_options.MaxStateBytes, nameof(EFCoreDurableFlowOptions));
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(_options, _options.MaxStateBytes, nameof(EFCoreDurableFlowOptions));
        DurableFlowStoreShared.ValidatePruneBudget(_options.PruneBudget, nameof(EFCoreDurableFlowOptions));
    }

    public async Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var lease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);

        var now = DateTime.UtcNow;
        // Named-record projection, not an anonymous type: anonymous projections lower to the
        // RequiresUnreferencedCode Expression.New(ctor, args, members) overload, which ILC trim
        // analysis rejects in Native AOT publishes even though the Roslyn analyzer stays quiet.
        var record = await Records(lease.Context)
            .AsNoTracking()
            .Where(r => r.FlowId == flowId && r.ExpiresAtUtc > now)
            .Select(r => new StateRow(r.StateJson, r.Revision))
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);

        if (record is null)
            return null;

        return DurableFlowStoreShared.ReadState(flowId, record.StateJson, record.Revision);
    }

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        if (_options.MaxStateBytes is not null)
            _ = DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "EF Core");
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "EF Core");
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var lease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);
        var db = lease.Context;

        if (DurableFlowStoreShared.ShouldPrune(ref _lastPruneTicks, _options.PruneInterval))
            await DurableFlowStoreShared.PruneQuietlyAsync(() => PruneExpiredAsync(db, cancellationToken), _options.PruneBudget, "EF Core", _logger, cancellationToken).ConfigureAwait(false);

        // Two tries. An insert that collides with a row that is NOT live — one that expired after
        // this attempt's replace judged it live, or one a peer's prune deleted before the check
        // below could see it — is neither "exists" nor a failure: the next attempt replaces the
        // expired row in place, or inserts into the gap. Answering "exists" there made the executor
        // load the ledger, find it expired, and acknowledge the start job, so the new run was never
        // created; rethrowing cost the job a delivery attempt for a create that would now succeed.
        for (var attempt = 1; ; attempt++)
        {
            // Read per attempt and AFTER the prune, which may run for up to PruneBudget: a `now`
            // taken before it judged a row that expired meanwhile as live, so the replace missed it.
            var now = DateTime.UtcNow;

            // Replace an expired ledger IN PLACE, in one statement (sibling parity: PostgreSQL
            // `ON CONFLICT ... DO UPDATE ... WHERE expired`, SQL Server/Oracle `MERGE ... WHEN MATCHED
            // ... WHERE`). Delete-then-insert spanned two transactions, and a failure between them
            // destroyed the expired row with no replacement. The lease columns are cleared as the
            // siblings clear them: the replaced ledger is a fresh, unleased run.
            var expiresAtUtc = DurableFlowStoreShared.AddSaturating(now, ttl);
            var revision = state.Revision;
            var replaced = RowCount(
                await Records(db)
                    .Where(r => r.FlowId == flowId && r.ExpiresAtUtc <= now)
                    .ExecuteUpdateAsync(setters => setters
                        .SetProperty(r => r.StateJson, stateJson)
                        .SetProperty(r => r.ExpiresAtUtc, expiresAtUtc)
                        .SetProperty(r => r.UpdatedAtUtc, now)
                        .SetProperty(r => r.Revision, revision)
                        .SetProperty(r => r.LeaseId, (string?)null)
                        .SetProperty(r => r.LeaseExpiresAtUtc, (DateTime?)null), cancellationToken)
                    .ConfigureAwait(false),
                "create");
            if (replaced > 0)
                return true;

            db.Add(new DurableFlowStateRecord
            {
                FlowId = flowId,
                StateJson = stateJson,
                ExpiresAtUtc = expiresAtUtc,
                UpdatedAtUtc = now,
                Revision = revision
            });
            try
            {
                await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (DbUpdateException) when (attempt < MaxCreateAttempts)
            {
                db.ChangeTracker.Clear();
                if (await LiveRowExistsAsync(db, flowId, cancellationToken).ConfigureAwait(false))
                    return false;
            }
            catch (DbUpdateException)
            {
                db.ChangeTracker.Clear();
                // Provider-agnostic duplicate-key detection is not reliable. Verify that another
                // creator actually owns this id — with a LIVE ledger; an expired row is not an owner —
                // otherwise preserve the real database failure instead of misreporting truncation,
                // trigger, permission, or schema errors as "already exists".
                if (await LiveRowExistsAsync(db, flowId, cancellationToken).ConfigureAwait(false))
                    return false;

                throw;
            }
        }
    }

    private static Task<bool> LiveRowExistsAsync(TContext db, string flowId, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        return Records(db)
            .AsNoTracking()
            .AnyAsync(r => r.FlowId == flowId && r.ExpiresAtUtc > now, cancellationToken);
    }

    public async Task<bool> TryUpdateAsync(
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateUpdate(flowId, state, expectedRevision, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "EF Core");
        var revision = state.Revision;
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var lease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);
        var now = DateTime.UtcNow;
        var expiresAtUtc = DurableFlowStoreShared.AddSaturating(now, ttl);
        var query = Records(lease.Context).Where(r =>
            r.FlowId == flowId
            && r.Revision == expectedRevision
            && r.ExpiresAtUtc > now
            && (leaseId == null || (r.LeaseId == leaseId && r.LeaseExpiresAtUtc > now)));
        var updated = await query.ExecuteUpdateAsync(setters => setters
                .SetProperty(r => r.StateJson, stateJson)
                .SetProperty(r => r.ExpiresAtUtc, expiresAtUtc)
                .SetProperty(r => r.UpdatedAtUtc, now)
                .SetProperty(r => r.Revision, revision), cancellationToken)
            .ConfigureAwait(false);
        if (RowCount(updated, "checkpoint") > 0)
            return true;

        // A strategy that retries (EnableRetryOnFailure) sends the statement again when its answer was lost,
        // without knowing whether the server had applied it, and the copy of an applied checkpoint matches
        // no row: the revision has moved, by its own doing. Answered as a lost race that ended the execution,
        // and after the checkpoint that marks a step as waiting that meant before the step's request was
        // sent: the next execution waited the whole step timeout for an answer nobody had been asked for.
        return lease.Context.Database.CreateExecutionStrategy().RetriesOnFailure
            && await IsStoredAsync(lease.Context, flowId, stateJson, revision, leaseId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Whether the ledger is the very checkpoint this call has sent (see <see cref="DurableFlowStoreShared.IsThisCheckpoint"/>).</summary>
    private static async Task<bool> IsStoredAsync(TContext db, string flowId, string stateJson, long revision, string? leaseId, CancellationToken cancellationToken)
    {
        var stored = await Records(db)
            .AsNoTracking()
            .Where(r => r.FlowId == flowId)
            .Select(r => new CheckpointRow(r.StateJson, r.Revision, r.LeaseId))
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);
        return stored is not null && DurableFlowStoreShared.IsThisCheckpoint(stored.StateJson, stored.Revision, stored.LeaseId, stateJson, revision, leaseId);
    }

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var lease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);
        await Records(lease.Context)
            .Where(r => r.FlowId == flowId && r.LeaseId == leaseId)
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(r => r.LeaseId, (string?)null)
                .SetProperty(r => r.LeaseExpiresAtUtc, (DateTime?)null), cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var lease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);

        // The two lease columns exactly as stored — deliberately no comparison with `now`, unlike
        // every other query in this store: an expired lease nobody has taken over must keep
        // reading as the same lease, because the engine's proof of a live holder is that two
        // observations DIFFER. Whether it has lapsed stays UpdateLeaseAsync's call. A no-tracking
        // named-record projection (see LoadAsync for why not an anonymous type), so state_json is
        // never selected and nothing is cached on the per-operation context.
        var row = await Records(lease.Context)
            .AsNoTracking()
            .Where(r => r.FlowId == flowId)
            .Select(r => new LeaseRow(r.LeaseId, r.LeaseExpiresAtUtc))
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);

        // Providers disagree on the kind a zone-less column reads back with (SQLite and SQL Server:
        // Unspecified; Npgsql timestamptz: Utc). UpdateLeaseAsync wrote a UTC instant, and the
        // shared shaper stamps it so.
        return DurableFlowStoreShared.LeaseObservation(row?.LeaseId, row?.LeaseExpiresAtUtc);
    }

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var lease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);

        var deleted = await Records(lease.Context)
            .Where(r => r.FlowId == flowId)
            .ExecuteDeleteAsync(cancellationToken)
            .ConfigureAwait(false);
        return RowCount(deleted, "delete") > 0;
    }

    private static async Task<int> PruneExpiredAsync(TContext db, CancellationToken cancellationToken)
    {
        // One bounded batch per call; DurableFlowStoreShared.PruneQuietlyAsync repeats it under
        // the PruneBudget while batches come back full (policy shared by all relational stores):
        // an unbatched delete over a large expired backlog holds row locks and bloats one
        // transaction for the unlucky create that triggered the prune. Loads already filter on
        // expiry, so any backlog beyond the budget just waits for the next interval.
        //
        // The expiry predicate sits on the DELETE's OWN WHERE, not only inside the batch. A
        // row-limited ExecuteDelete is not a valid single-table delete for the relational
        // providers, which rewrite it as `DELETE … WHERE <key> IN/EXISTS (SELECT … WHERE expired
        // … LIMIT n)` — and a delete whose only predicate is that key match deletes whatever row
        // carries the key by the time it gets there, including a ledger TryCreateAsync replaced in
        // place after the batch read the expired one (PostgreSQL READ COMMITTED re-checks only the
        // DELETE's own predicate; SQL Server reads the batch from row versions under RCSI). With
        // the predicate on the target, a replaced row no longer qualifies — sibling parity with
        // `DELETE TOP … WHERE expired` and the ctid re-check. The batch is taken in expiry order,
        // which the expires index serves directly (flow-id order made each batch sort or walk the
        // whole expired backlog), and an ordered Take keeps providers from warning about it.
        var now = DateTime.UtcNow;
        var batch = Records(db)
            .Where(x => x.ExpiresAtUtc <= now)
            .OrderBy(x => x.ExpiresAtUtc)
            .Take(DurableFlowStoreShared.PruneBatchSize);
        return await Records(db)
            .Where(r => r.ExpiresAtUtc <= now && batch.Any(x => x.FlowId == r.FlowId))
            .ExecuteDeleteAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// A row count the store decides on, refused when the provider could not report one. A SQL
    /// Server session that starts with <c>SET NOCOUNT ON</c> (<c>sp_configure 'user options', 512</c>,
    /// or a connection-level setting) reports -1 for every statement, and read as "no rows" that
    /// turned every acquire, renewal, checkpoint and delete into a lost race although the row was
    /// written — runs churned through lease contention into the dead-letter queue with no hint at
    /// the cause.
    /// </summary>
    private static int RowCount(int affected, string operation)
        => affected >= 0
            ? affected
            : throw new InvalidOperationException(
                $"The EF Core durable-flow store's {operation} could not tell how many rows it changed: the provider reported " +
                $"{affected}. Every create, checkpoint, lease and delete is decided from that count. On SQL Server this means the " +
                "session runs with SET NOCOUNT ON (a server-wide 'user options' default of 512, or a connection-level setting) — " +
                "turn NOCOUNT off for the durable-flow store's connections.");

    /// <summary>
    /// Every query the store runs starts here — reads, <c>ExecuteUpdate</c>/<c>ExecuteDelete</c>, and
    /// the prune's batch subquery. The application's global query filters are switched off: the
    /// ledger is keyed by flow id alone, so no filter can be right for it, and an app-wide one (a
    /// tenant filter applied to every entity type) hid rows written under another tenant — the
    /// worker's create collided with a row it could not see and dead-lettered every start job.
    /// </summary>
    private static IQueryable<DurableFlowStateRecord> Records(TContext db) => db.Set<DurableFlowStateRecord>().IgnoreQueryFilters();

    private async Task<bool> UpdateLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        bool acquire,
        CancellationToken cancellationToken)
    {
        DurableFlowStoreShared.ValidateLeaseArgs(flowId, leaseId, leaseDuration);

        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        await using var contextLease = await LeaseContextAsync(cancellationToken).ConfigureAwait(false);
        var now = DateTime.UtcNow;
        var leaseExpiresAtUtc = DurableFlowStoreShared.AddSaturating(now, leaseDuration);
        var query = Records(contextLease.Context).Where(r =>
            r.FlowId == flowId
            && r.ExpiresAtUtc > now
            && (acquire
                ? r.LeaseId == null || r.LeaseExpiresAtUtc <= now || r.LeaseId == leaseId
                : r.LeaseId == leaseId && r.LeaseExpiresAtUtc > now));
        var updated = await query.ExecuteUpdateAsync(setters => setters
                .SetProperty(r => r.LeaseId, leaseId)
                .SetProperty(r => r.LeaseExpiresAtUtc, leaseExpiresAtUtc), cancellationToken)
            .ConfigureAwait(false);
        return RowCount(updated, acquire ? "lease acquire" : "lease renewal") > 0;
    }

    /// <summary>
    /// Leases a context for one operation: an <see cref="IDbContextFactory{TContext}"/>-created
    /// context when a factory is registered, otherwise the scoped <typeparamref name="TContext"/>
    /// owned by a fresh scope. Never caches a context — <see cref="DbContext"/> is not thread-safe
    /// and this store is a singleton used by parallel flow executions. The operation leaves the caller's
    /// ambient transaction first (<see cref="DurableFlowStoreShared.LeaveAmbientTransaction"/>) and stays
    /// out to its end: EF Core looks at it at every command, not only when the connection opens.
    /// </summary>
    private ValueTask<ContextLease> LeaseContextAsync(CancellationToken cancellationToken)
        => LeaseContextAsync(checkMapping: true, cancellationToken);

    private async ValueTask<ContextLease> LeaseContextAsync(bool checkMapping, CancellationToken cancellationToken)
    {
        var scope = _scopeFactory.CreateAsyncScope();
        try
        {
            var factory = scope.ServiceProvider.GetService<IDbContextFactory<TContext>>();
            var ownsContext = factory is not null;
            var context = ownsContext
                ? await factory!.CreateDbContextAsync(cancellationToken).ConfigureAwait(false)
                : scope.ServiceProvider.GetRequiredService<TContext>();
            try
            {
                var holdsConnection = false;
                if (checkMapping)
                {
                    EnsureMapped(context);
                    holdsConnection = await SetReadCommittedAsync(context, cancellationToken).ConfigureAwait(false);
                }

                return new ContextLease(context, scope, ownsContext, holdsConnection);
            }
            catch
            {
                if (ownsContext)
                    await context.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        catch
        {
            await scope.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// On SQL Server, puts the operation's connection at READ COMMITTED. A pooled session keeps the
    /// isolation level its last user set, and this store shares the application's pool: at SNAPSHOT a
    /// checkpoint that meets the run's own lease renewal fails with an update conflict (error 3960), and
    /// the finished step runs again; at READ UNCOMMITTED a load can answer with a checkpoint that never
    /// commits. EF Core writes the statements here, so the level takes a round trip of its own, and the
    /// connection stays open from it to the end of the operation. It is the first statement on a
    /// connection that may have died in the pool, which a raw command does not retry: the application's
    /// execution strategy has to be asked for.
    /// </summary>
    /// <returns>Whether the context's connection was opened, and is the lease's to close.</returns>
    private static async ValueTask<bool> SetReadCommittedAsync(TContext context, CancellationToken cancellationToken)
    {
        if (!FlowIdCollationRules.IsSqlServer(context.Database.ProviderName))
            return false;

        await context.Database.CreateExecutionStrategy().ExecuteAsync(
            context.Database,
            static async (database, token) =>
            {
                await database.OpenConnectionAsync(token).ConfigureAwait(false);
                try
                {
                    await database.ExecuteSqlRawAsync("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;", token).ConfigureAwait(false);
                }
                catch
                {
                    await database.CloseConnectionAsync().ConfigureAwait(false);
                    throw;
                }
            },
            cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// The host-start half of <see cref="EnsureMapped"/>. The mapping check reads the model and
    /// the provider name — no I/O — yet it used to run only inside the first operation's context
    /// lease, and the flow starter publishes first and tolerates a store fault after the publish:
    /// a context that does not map the ledger, or leaves flow_id on a case-folding collation,
    /// accepted every start and dead-lettered every job. Asked here, it fails the host start.
    /// <para>
    /// Only the mapping refusal throws. Obtaining the context is the application's code (its
    /// factory, its constructor) and may legitimately need what only a running host provides;
    /// a failure there is logged and left to the first operation, which reports it as before.
    /// </para>
    /// </summary>
    async Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
    {
        if (_modelChecked)
            return;

        // A cancelled start is not a creation fault to swallow (the filter below would otherwise
        // let whatever the factory threw escape in its place).
        cancellationToken.ThrowIfCancellationRequested();
        ContextLease lease;
        try
        {
            lease = await LeaseContextAsync(checkMapping: false, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try((Logger: _logger, Error: ex, Context: typeof(TContext).Name), static state => state.Logger?.LogWarning(
                state.Error,
                "The EF Core durable-flow store could not create a '{Context}' while the host started; its ledger mapping is verified by the store's first operation instead.",
                state.Context));
            return;
        }

        await using (lease)
        {
            // Only the mapping REFUSAL fails the start: reading the model runs the application's
            // own OnConfiguring/OnModelCreating, which may fail at host start for a reason the
            // first operation does not share (a provider configured from a secret loaded later).
            string? refusal;
            try
            {
                refusal = FindMappingRefusal(lease.Context);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                SafeLog.Try((Logger: _logger, Error: ex, Context: typeof(TContext).Name), static state => state.Logger?.LogWarning(
                    state.Error,
                    "The EF Core durable-flow store could not read the '{Context}' model while the host started; its ledger mapping is verified by the store's first operation instead.",
                    state.Context));
                return;
            }

            if (refusal is not null)
                throw new InvalidOperationException(refusal);
        }
    }

    private void EnsureMapped(TContext context)
    {
        if (FindMappingRefusal(context) is { } refusal)
            throw new InvalidOperationException(refusal);
    }

    /// <summary>
    /// Why the store refuses <paramref name="context"/>'s ledger mapping, or <c>null</c> when it
    /// accepts it (latched). Reading the model also runs the application's own
    /// <c>OnConfiguring</c>/<c>OnModelCreating</c>: a fault from those propagates as itself, which is
    /// how the host-start probe tells it apart from a refusal.
    /// </summary>
    private string? FindMappingRefusal(TContext context)
    {
        if (_modelChecked)
            return null;

        var entity = context.Model.FindEntityType(typeof(DurableFlowStateRecord));
        if (entity is null)
        {
            return $"'{typeof(TContext).Name}' does not map {nameof(DurableFlowStateRecord)}. Call " +
                $"modelBuilder.{nameof(EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows)}() " +
                "in OnModelCreating and add a migration for the durable-flow state table.";
        }

        // A ledger grows with every step. A length on its column (a model-wide string convention reaches
        // it like any other property, and some providers limit a plain string by themselves) lets small
        // runs through and fails the first larger checkpoint after its step's side effect, at every
        // delivery. A budget at or under the limit refuses such a ledger by name before it is written.
        var storeType = (entity.FindProperty(nameof(DurableFlowStateRecord.StateJson))?.FindTypeMapping() as RelationalTypeMapping)?.StoreType;
        if (LedgerColumnRules.LedgerColumnLimit(context.Database.ProviderName, storeType) is { } limit && !(_options.MaxStateBytes <= limit))
        {
            return $"'{typeof(TContext).Name}' maps {nameof(DurableFlowStateRecord)}.{nameof(DurableFlowStateRecord.StateJson)} to " +
                $"{storeType}, which ends at {limit} characters. The ledger grows with every step of a flow, so the first checkpoint " +
                "past that length would fail after its step has run, at every delivery. Call modelBuilder.Entity<" +
                $"{nameof(DurableFlowStateRecord)}>().Property(record => record.{nameof(DurableFlowStateRecord.StateJson)}).HasMaxLength(-1) after " +
                $"{nameof(EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows)}() — or HasColumnType(…) with an unlimited " +
                "type where the provider's own default is limited, such as NCLOB on Oracle — and add a migration. To keep the column as it is, " +
                $"set {nameof(EFCoreDurableFlowOptions)}.{nameof(EFCoreDurableFlowOptions.MaxStateBytes)} to {limit} or less.";
        }

        // The flow_id column is a KEY the engine compares ordinally. This package owns no DDL, so
        // it cannot pin the collation itself — but it can refuse to run against a mapping that
        // leaves it to a provider whose default folds case. On SQL Server and MySQL that default
        // makes 'flow-a' and 'FLOW-A' one primary key: the second StartAsync fails as a duplicate
        // and a load returns the other run's state. Silence there is not an acceptable default.
        // Read the decision from the annotation the mapping records, not from the property's
        // collation: EF Core strips relational configuration the runtime never reads out of
        // context.Model, and asking a runtime property for its collation throws outright.
        if (FlowIdCollationRules.CaseFoldingProvider(context.Database.ProviderName) is not { } provider)
        {
            _modelChecked = true;
            return null;
        }

        var collation = entity.FindAnnotation(EFCoreDurableFlowModelBuilderExtensions.FlowIdCollationAnnotation)?.Value as string;
        if (string.IsNullOrWhiteSpace(collation))
        {
            return $"'{typeof(TContext).Name}' maps {nameof(DurableFlowStateRecord)}.{nameof(DurableFlowStateRecord.FlowId)} without a " +
                $"collation, and {provider.Name} defaults to a case-insensitive one. Flow ids are compared ordinally, so two ids " +
                "differing only in case would collide on the primary key — the second flow fails to start and a load returns the " +
                $"other run's state. Pass {nameof(AsyncResponseFlowIdCollations)}.{provider.ConstantName} to " +
                $"{nameof(EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows)}(flowIdCollation: …) and add a " +
                "migration.";
        }

        // A declared collation is a claim, not a proof: "I chose one" and "I chose an ordinal one"
        // are different statements, and only the second is what the primary key needs. On these
        // providers the difference is namable, so name it — Latin1_General_100_CS_AS is a perfectly
        // valid SQL Server collation that still folds full-width forms, and every _CS_AI collation
        // folds accents. Only _BIN/_BIN2 (SQL Server) and _bin (MySQL) compare byte-wise.
        if (!provider.IsOrdinal(collation))
        {
            return $"'{typeof(TContext).Name}' maps {nameof(DurableFlowStateRecord)}.{nameof(DurableFlowStateRecord.FlowId)} with the " +
                $"collation '{collation}', which {provider.Name} does not compare byte-wise. Case sensitivity alone is not enough: a " +
                "case-sensitive collation still folds accents or full-width forms, so two flow ids the library treats as distinct " +
                "collide on the primary key — the second flow fails to start and a load returns the other run's state. Pass " +
                $"{nameof(AsyncResponseFlowIdCollations)}.{provider.ConstantName} ('{provider.Recommended}') instead, or another " +
                $"{provider.OrdinalDescription}, and add a migration.";
        }

        _modelChecked = true;
        return null;
    }

    private readonly struct ContextLease : IAsyncDisposable
    {
        private readonly AsyncServiceScope _scope;
        private readonly bool _ownsContext;
        private readonly bool _holdsConnection;

        public ContextLease(TContext context, AsyncServiceScope scope, bool ownsContext, bool holdsConnection)
        {
            Context = context;
            _scope = scope;
            _ownsContext = ownsContext;
            _holdsConnection = holdsConnection;
        }

        public TContext Context { get; }

        public async ValueTask DisposeAsync()
        {
            // Closed by hand, not left to the context: a pooled one goes back with its count of open calls.
            if (_holdsConnection)
                await Context.Database.CloseConnectionAsync().ConfigureAwait(false);

            // Factory-created contexts are not owned by the scope; scoped ones are disposed with it.
            if (_ownsContext)
                await Context.DisposeAsync().ConfigureAwait(false);
            await _scope.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Ledger-row projection for <see cref="LoadAsync"/>. A named type keeps the LINQ projection
    /// off the anonymous-type Expression.New overload that Native AOT trim analysis rejects.
    /// </summary>
    private sealed record StateRow(string StateJson, long Revision);

    /// <summary>What <see cref="IsStoredAsync"/> compares; named for the same AOT reason as <see cref="StateRow"/>.</summary>
    private sealed record CheckpointRow(string StateJson, long Revision, string? LeaseId);

    /// <summary>Lease-column projection for <see cref="ObserveLeaseAsync"/>; named for the same AOT reason as <see cref="StateRow"/>.</summary>
    private sealed record LeaseRow(string? LeaseId, DateTime? LeaseExpiresAtUtc);
}
}
