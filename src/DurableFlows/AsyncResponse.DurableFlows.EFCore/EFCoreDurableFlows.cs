using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using AsyncResponse;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.Internal;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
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
    /// bounds table growth). Zero or negative prunes on every create. Default: 5 minutes.
    /// </summary>
    public TimeSpan PruneInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Wall-clock budget of one opportunistic prune. The prune deletes expired rows in batches of
    /// 1000 until one comes back short or this budget lapses; the first batch always runs, and
    /// zero means that batch alone. One batch per default interval is about 3 rows per second,
    /// and the table of an instance that creates flows faster than that grows without end. The
    /// create that triggers the prune waits for it, so the budget also bounds that create's added
    /// latency. The outcome is reported on the <c>AsyncResponse</c> meter
    /// (<c>asyncresponse.flow_state.pruned_rows</c>, <c>prune_failures</c>,
    /// <c>prune_budget_exhausted</c>) and the store's logger. Default: 2 seconds.
    /// </summary>
    public TimeSpan PruneBudget { get; set; } = DurableFlowStoreShared.DefaultPruneBudget;

    /// <summary>
    /// Maximum serialized flow-state size in bytes accepted by writes; oversized ledgers fail fast
    /// with an actionable error instead of an opaque provider error. Default: <c>null</c>
    /// (unlimited — relational text/blob columns are effectively unbounded), settable as an
    /// operator budget. Set one on MySQL or MariaDB: there the whole statement must fit the
    /// server's <c>max_allowed_packet</c>, with the ledger's quotes and backslashes doubled, and
    /// this store learns that limit only from a write that fails. A budget just under half of it always fits.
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

    /// <summary>Whether a SQL Server column of <paramref name="storeType"/> holds the characters of one code page alone. With a UTF-8 collation it holds all.</summary>
    internal static bool IsOneByteColumn(string? storeType, string collation)
        => storeType is not null
            && (storeType.StartsWith("varchar", StringComparison.OrdinalIgnoreCase) || storeType.StartsWith("char", StringComparison.OrdinalIgnoreCase))
            && !collation.EndsWith("_UTF8", StringComparison.OrdinalIgnoreCase);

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
            // Unicode in so many words: a flow id is any text, and a model-wide convention may keep
            // strings in one-byte columns (Properties<string>().AreUnicode(false)).
            entity.Property(r => r.FlowId).HasColumnName("flow_id").HasMaxLength(400).IsUnicode();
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
            // as "let the database generate it" and leave the column out of the INSERT. A table
            // provisioned without the default (the shape the sibling packages document and accept)
            // would then reject every new flow. ValueGeneratedNever: the INSERT always names the
            // column.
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
public sealed class EFCoreFlowStateStore<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.NonPublicConstructors | DynamicallyAccessedMemberTypes.PublicProperties)] TContext> : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults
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

    private volatile bool _modelChecked;

    /// <summary>What was learned of each database, the last prune included.</summary>
    internal DatabaseMemory Databases { get; } = new();

    public EFCoreFlowStateStore(IServiceScopeFactory scopeFactory, IOptions<EFCoreDurableFlowOptions> options, ILogger<EFCoreFlowStateStore<TContext>>? logger = null)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
        _logger = logger;
        DurableFlowStoreShared.ValidateMaxStateBytes(_options.MaxStateBytes, nameof(EFCoreDurableFlowOptions));
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(_options, _options.MaxStateBytes, nameof(EFCoreDurableFlowOptions));
        DurableFlowStoreShared.ValidatePruneBudget(_options.PruneBudget, nameof(EFCoreDurableFlowOptions));
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadRunAsync(flowId, mustBeCurrent: false, cancellationToken);

    /// <summary>
    /// <see cref="LoadAsync"/>, but a run that is there counts only from a server that takes
    /// writes, too: a standby may have an older copy of it.
    /// </summary>
    Task<FlowState?> IFlowStateStore.LoadCurrentAsync(string flowId, CancellationToken cancellationToken)
        => LoadRunAsync(flowId, mustBeCurrent: true, cancellationToken);

    private async Task<FlowState?> LoadRunAsync(string flowId, bool mustBeCurrent, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        return await RunAsync(async (db, token) =>
        {
            if (EndsInIgnoredSpace(db, flowId))
                return null;

            // Named-record projection, not an anonymous type: anonymous projections lower to the
            // RequiresUnreferencedCode Expression.New(ctor, args, members) overload, which ILC trim
            // analysis rejects in Native AOT publishes even though the Roslyn analyzer stays quiet.
            var record = await AskAsync(
                db,
                (context, ask) =>
                {
                    var now = DateTime.UtcNow;
                    return Records(context)
                        .AsNoTracking()
                        .Where(r => r.FlowId == flowId && r.ExpiresAtUtc > now)
                        .Select(r => new StateRow(r.StateJson, r.Revision))
                        .FirstOrDefaultAsync(ask);
                },
                mustBeCurrent,
                $"The state of durable flow {DurableFlowStoreShared.Quoted(flowId)}",
                token).ConfigureAwait(false);
            return record is null ? null : DurableFlowStoreShared.ReadState(flowId, record.StateJson, record.Revision);
        }, cancellationToken).ConfigureAwait(false);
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
        var revision = state.Revision;
        return await WriteLedgerAsync(flowId, stateJson, (db, token) => TryCreateCoreAsync(db, flowId, stateJson, revision, ttl, token), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs a write that carries a ledger. When it may have failed because the ledger does not fit into a statement, the
    /// server is asked for its limit, and a ledger over that is refused by name: the engine offers one again after any
    /// other failure, for as long as the step has time. MySQL alone has a limit that a ledger can reach.
    /// </summary>
    private async Task<bool> WriteLedgerAsync(string flowId, string stateJson, Func<TContext, CancellationToken, Task<bool>> write, CancellationToken cancellationToken)
    {
        string? maxStatementSql = null;
        try
        {
            return await RunAsync(
                (db, token) =>
                {
                    maxStatementSql = ServerRules.Of(db.Database.ProviderName)?.MaxStatementSql;
                    return write(db, token);
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (maxStatementSql is not null && !cancellationToken.IsCancellationRequested && MySqlPacket.MayHaveRefused(ex, MySqlPacket.EscapedBytes(stateJson)))
        {
            if (await FindPacketRefusalAsync(flowId, stateJson, maxStatementSql, cancellationToken).ConfigureAwait(false) is { } refusal)
                throw refusal;
            throw;
        }
    }

    /// <summary>
    /// The refusal of a ledger that is over the server's limit for a statement; <c>null</c> when it fits, or when the server
    /// cannot be asked. On a context of its own, because the connection the write has failed on is broken.
    /// </summary>
    private async Task<FlowStateTooLargeException?> FindPacketRefusalAsync(string flowId, string stateJson, string maxStatementSql, CancellationToken cancellationToken)
    {
        try
        {
            return await RunAsync(
                async (db, token) =>
                {
                    var budget = MySqlPacket.LedgerBudget(Number(await AskServerAsync(db, maxStatementSql, token).ConfigureAwait(false)) ?? 0);
                    // An open connection spells its options out.
                    var noBackslashEscapes = db.Database.GetDbConnection().ConnectionString.Contains("No Backslash Escapes=True", StringComparison.OrdinalIgnoreCase);
                    var size = MySqlPacket.EscapedBytes(stateJson, noBackslashEscapes);
                    return budget > 0 && size > budget ? MySqlPacket.TooLarge(flowId, size, budget, "Raise it on the server") : null;
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>A server's answer as a number; <c>null</c> when it is none.</summary>
    private static long? Number(object? answer)
        => long.TryParse(Convert.ToString(answer, CultureInfo.InvariantCulture), NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) ? number : null;

    private async Task<bool> TryCreateCoreAsync(TContext db, string flowId, string stateJson, long revision, TimeSpan ttl, CancellationToken cancellationToken)
    {
        if (FlowIdCollationRules.CaseFoldingProvider(db.Database.ProviderName) is { } provider)
            DurableFlowStoreShared.RefuseIgnoredSpace(flowId, provider.Name);

        var database = Databases.Of(db.Database.GetDbConnection());
        if (DurableFlowStoreShared.ShouldPrune(ref database.LastPruneTicks, _options.PruneInterval))
            await DurableFlowStoreShared.PruneQuietlyAsync(() => PruneExpiredAsync(db, database, cancellationToken), _options.PruneBudget, "EF Core", _logger, cancellationToken).ConfigureAwait(false);

        // Two tries. An insert that collides with a row that is NOT live — one that expired after
        // this attempt's replace judged it live, or one a peer's prune deleted before the check
        // below could see it — is neither "exists" nor a failure: the next attempt replaces the
        // expired row in place, or inserts into the gap. On "exists" the executor would load the
        // ledger, find it expired, and acknowledge the start job, and the new run would never be
        // created; rethrown, the failure would cost the job a delivery attempt for a create that
        // can succeed now.
        for (var attempt = 1; ; attempt++)
        {
            // Read per attempt and AFTER the prune, which may run for up to PruneBudget: a `now`
            // taken before it would judge a row that has expired meanwhile as live, and the replace
            // would miss it.
            var now = DateTime.UtcNow;

            // Replace an expired ledger IN PLACE, in one statement (sibling parity: PostgreSQL
            // `ON CONFLICT ... DO UPDATE ... WHERE expired`, SQL Server/Oracle
            // `MERGE ... WHEN MATCHED ... WHERE`). Delete-then-insert would span two transactions, and
            // a failure between them would destroy the expired row with no replacement. The lease
            // columns are cleared as the siblings clear them: the replaced ledger is a fresh, unleased
            // run.
            var expiresAtUtc = DurableFlowStoreShared.AddSaturating(now, ttl);
            var replaced = RowCount(
                await WriteAsync(db, token => Records(db)
                    .Where(r => r.FlowId == flowId && r.ExpiresAtUtc <= now)
                    .ExecuteUpdateAsync(setters => setters
                        .SetProperty(r => r.StateJson, stateJson)
                        .SetProperty(r => r.ExpiresAtUtc, expiresAtUtc)
                        .SetProperty(r => r.UpdatedAtUtc, now)
                        .SetProperty(r => r.Revision, revision)
                        .SetProperty(r => r.LeaseId, (string?)null)
                        .SetProperty(r => r.LeaseExpiresAtUtc, (DateTime?)null), token), cancellationToken)
                    .ConfigureAwait(false),
                "create");
            if (replaced > 0)
                return true;

            var record = new DurableFlowStateRecord
            {
                FlowId = flowId,
                StateJson = stateJson,
                ExpiresAtUtc = expiresAtUtc,
                UpdatedAtUtc = now,
                Revision = revision
            };

            // A flow's starter and its job both create the ledger, so at every start one of them loses. That is a "no"
            // like any other, but EF Core logs an INSERT that fails as an error, twice, with the exception. A look
            // beforehand does not help two that come at the same moment. So the INSERT is one that does not fail where
            // the store knows the server's; for any other server the look has to do, and those two log the errors.
            var inserted = await InsertUnlessThereAsync(db, record, cancellationToken).ConfigureAwait(false);
            if (inserted is true)
                return true;

            // Where a write that comes to no row says nothing of the server, the server is asked as well.
            if (await LiveRowExistsAsync(db, flowId, cancellationToken).ConfigureAwait(false))
                return await HasChangedAsync(db, affected: 0, "create", flowId, cancellationToken).ConfigureAwait(false);

            if (inserted is false && attempt < MaxCreateAttempts)
                continue;

            try
            {
                await WriteAsync(
                    db,
                    token =>
                    {
                        // Anew at each try: once it has saved the record, the context would not send it again.
                        db.ChangeTracker.Clear();
                        db.Add(record);
                        return db.SaveChangesAsync(token);
                    },
                    cancellationToken).ConfigureAwait(false);
                return true;
            }
            // What a server that takes no writes says of the row proves nothing.
            catch (DbUpdateException refusal) when (IsRefusedWrite(refusal, db))
            {
                throw;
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

    /// <summary>
    /// Inserts the ledger unless there is a row under its id, and says whether it did: in one statement of the server's own,
    /// to which a row that is there already is no error. <c>null</c> where the store knows no such statement, and where the
    /// application has mapped more into the table than the ledger, which its own code may fill in as EF Core saves the record.
    /// </summary>
    private async Task<bool?> InsertUnlessThereAsync(TContext db, DurableFlowStateRecord record, CancellationToken cancellationToken)
    {
        if (ServerRules.Of(db.Database.ProviderName)?.InsertUnlessThereSql is not { } insertSql
            || FindColumns(db) is not { } columns
            || BindLedger(db, record) is not { } row)
        {
            return null;
        }

        // EF Core reads braces in the text as places for parameters.
        var sql = insertSql(columns.Table, columns.Key, [.. row.Select(static cell => (cell.Column, cell.Value.ParameterName))])
            .Replace("{", "{{", StringComparison.Ordinal).Replace("}", "}}", StringComparison.Ordinal);
        var insert = db.GetService<IRawSqlCommandBuilder>().Build(sql, row.Select(static cell => (object)cell.Value));
        return await WriteAsync(db, SendAsync, cancellationToken).ConfigureAwait(false);

        // The strategy has to be asked for: a raw command does not go through it.
        Task<bool> SendAsync(CancellationToken cancellationToken) => db.Database.CreateExecutionStrategy().ExecuteAsync(
            async token =>
            {
                await using var reader = await insert.RelationalCommand.ExecuteReaderAsync(
                    new RelationalCommandParameterObject(
                        db.GetService<IRelationalConnection>(), insert.ParameterValues, null, db, db.GetService<IRelationalCommandDiagnosticsLogger>()),
                    token).ConfigureAwait(false);
                // The last answer is the statement's own: a trigger of the application's may give others before it.
                long? rows = null;
                do
                {
                    while (await reader.DbDataReader.ReadAsync(token).ConfigureAwait(false))
                        rows = Number(reader.DbDataReader.GetValue(0));
                }
                while (await reader.DbDataReader.NextResultAsync(token).ConfigureAwait(false));
                return rows > 0;
            },
            cancellationToken);
    }

    /// <summary>The columns of a new, unleased ledger and their values, the key first; <c>null</c> when the model maps others into its table.</summary>
    private static List<(string Column, DbParameter Value)>? BindLedger(TContext db, DurableFlowStateRecord record)
    {
        var entity = db.Model.FindEntityType(typeof(DurableFlowStateRecord))!;
        var table = StoreObjectIdentifier.Create(entity, StoreObjectType.Table)!.Value;
        var quote = db.GetService<ISqlGenerationHelper>();
        using var command = db.Database.GetDbConnection().CreateCommand();
        var row = new List<(string Column, DbParameter Value)>();
        foreach (var property in entity.GetProperties())
        {
            object? value = property.Name switch
            {
                nameof(DurableFlowStateRecord.FlowId) => record.FlowId,
                nameof(DurableFlowStateRecord.StateJson) => record.StateJson,
                nameof(DurableFlowStateRecord.ExpiresAtUtc) => record.ExpiresAtUtc,
                nameof(DurableFlowStateRecord.UpdatedAtUtc) => record.UpdatedAtUtc,
                nameof(DurableFlowStateRecord.Revision) => record.Revision,
                _ => null
            };
            if (value is null)
            {
                // Nobody holds the lease of a new run: its two columns are left out.
                if (property.Name is nameof(DurableFlowStateRecord.LeaseId) or nameof(DurableFlowStateRecord.LeaseExpiresAtUtc))
                    continue;
                return null;
            }

            if (property.GetColumnName(table) is not { } column || property.FindTypeMapping() is not RelationalTypeMapping type)
                return null;

            var cell = (quote.DelimitIdentifier(column), type.CreateParameter(command, $"@v{row.Count}", value, nullable: false));
            row.Insert(property.IsPrimaryKey() ? 0 : row.Count, cell);
        }

        return row;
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
        return await WriteLedgerAsync(flowId, stateJson, async (db, token) =>
        {
            if (EndsInIgnoredSpace(db, flowId))
                return false;

            var now = DateTime.UtcNow;
            var expiresAtUtc = DurableFlowStoreShared.AddSaturating(now, ttl);
            var query = Records(db).Where(r =>
                r.FlowId == flowId
                && r.Revision == expectedRevision
                && r.ExpiresAtUtc > now
                && (leaseId == null || (r.LeaseId == leaseId && r.LeaseExpiresAtUtc > now)));
            var updated = await WriteAsync(db, inner => query.ExecuteUpdateAsync(setters => setters
                    .SetProperty(r => r.StateJson, stateJson)
                    .SetProperty(r => r.ExpiresAtUtc, expiresAtUtc)
                    .SetProperty(r => r.UpdatedAtUtc, now)
                    .SetProperty(r => r.Revision, revision), inner), token)
                .ConfigureAwait(false);
            if (await HasChangedAsync(db, updated, "checkpoint", flowId, token).ConfigureAwait(false))
                return true;

            // A strategy that retries (EnableRetryOnFailure) sends the statement again when its answer was lost,
            // without knowing whether the server had applied it, and the copy of an applied checkpoint matches no
            // row: the revision has moved, by its own doing. Answered as a lost race, that would end the
            // execution. After the checkpoint that marks a step as waiting, the step's request is not sent yet,
            // and the next execution would wait the whole step timeout for an answer nobody was asked for.
            return db.Database.CreateExecutionStrategy().RetriesOnFailure
                && await IsStoredAsync(db, flowId, stateJson, revision, leaseId, token).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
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

    public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        => RunAsync(
            async (db, token) =>
            {
                if (EndsInIgnoredSpace(db, flowId))
                    return false;

                var released = await WriteAsync(db, inner => Records(db)
                    .Where(r => r.FlowId == flowId && r.LeaseId == leaseId)
                    .ExecuteUpdateAsync(setters => setters
                        .SetProperty(r => r.LeaseId, (string?)null)
                        .SetProperty(r => r.LeaseExpiresAtUtc, (DateTime?)null), inner), token)
                    .ConfigureAwait(false);

                // A lease that is somebody else's by now is no failure. One that a former primary does not know is:
                // the run's next wake-up would wait for its end.
                return await HasChangedAsync(db, released, "lease release", flowId, token).ConfigureAwait(false);
            },
            cancellationToken);

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        // The two lease columns exactly as stored — deliberately no comparison with `now`, unlike
        // every other query in this store: an expired lease nobody has taken over must keep
        // reading as the same lease, because the engine's proof of a live holder is that two
        // observations DIFFER. Whether it has lapsed stays UpdateLeaseAsync's call. For the same
        // reason only a server that takes writes may answer: an older answer from a standby, followed
        // by one from the primary, differs without any holder. A no-tracking named-record projection
        // (see LoadAsync for why not an anonymous type), so state_json is never selected and nothing
        // is cached on the per-operation context.
        var row = await RunAsync(
            async (db, token) => EndsInIgnoredSpace(db, flowId)
                ? null
                : await AskAsync(
                    db,
                    (context, ask) => Records(context)
                        .AsNoTracking()
                        .Where(r => r.FlowId == flowId)
                        .Select(r => new LeaseRow(r.LeaseId, r.LeaseExpiresAtUtc))
                        .FirstOrDefaultAsync(ask),
                    mustBeCurrent: true,
                    $"The lease of durable flow {DurableFlowStoreShared.Quoted(flowId)}",
                    token).ConfigureAwait(false),
            cancellationToken).ConfigureAwait(false);

        // Providers disagree on the kind a zone-less column reads back with (SQLite and SQL Server:
        // Unspecified; Npgsql timestamptz: Utc). UpdateLeaseAsync wrote a UTC instant, and the
        // shared shaper stamps it so.
        return DurableFlowStoreShared.LeaseObservation(row?.LeaseId, row?.LeaseExpiresAtUtc);
    }

    /// <summary>Whether the backend is away or cannot take a call now: the engine waits for it then (see <c>FlowStoreOutages</c>).</summary>
    bool IFlowStoreFaults.IsOutage(Exception error) => ServerRules.IsOutage(error);

    /// <summary>The refusal that <see cref="LeaveServerAsync"/> empties the pool for.</summary>
    bool IFlowStoreFaults.IsRefusedAsReadOnly(Exception error) => ServerRules.IsRefusedByAnyServer(error);

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        return await RunAsync(async (db, token) =>
        {
            if (EndsInIgnoredSpace(db, flowId))
                return false;

            var deleted = await WriteAsync(db, inner => Records(db)
                .Where(r => r.FlowId == flowId)
                .ExecuteDeleteAsync(inner), token)
                .ConfigureAwait(false);
            return await HasChangedAsync(db, deleted, "delete", flowId, token).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs one operation on a context of its own, and again when the server has rolled it back (see
    /// <see cref="DurableFlowStoreShared.RepeatRolledBackAsync{T}"/>): a deadlock's victim, or on PostgreSQL a write above
    /// READ COMMITTED (see <see cref="WriteAsync{T}"/>). A write that a former primary refuses empties the pool (see
    /// <see cref="ServerRules"/>).
    /// </summary>
    private Task<T> RunAsync<T>(Func<TContext, CancellationToken, Task<T>> operation, CancellationToken cancellationToken)
        => DurableFlowStoreShared.RepeatRolledBackAsync(
            async token =>
            {
                using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
                await using var lease = await LeaseContextAsync(token).ConfigureAwait(false);
                try
                {
                    await EnsureServerCommitsAsync(lease.Context, token).ConfigureAwait(false);
                    return await operation(lease.Context, token).ConfigureAwait(false);
                }
                catch (Exception ex) when (IsRefusedWrite(ex, lease.Context))
                {
                    await LeaveServerAsync(lease.Context).ConfigureAwait(false);
                    throw;
                }
            },
            ServerRules.IsRolledBack,
            cancellationToken);

    private static bool IsRefusedWrite(Exception exception, TContext db)
        => ServerRules.Of(db.Database.ProviderName) is { } server && ServerRules.Has(exception, server.IsRefusedWrite);

    /// <summary>Empties the pool of the context's connections, each database's in its own time.</summary>
    private async Task LeaveServerAsync(TContext db)
    {
        var connection = db.Database.GetDbConnection();
        if (!Databases.Of(connection).PoolClears.TryPass())
            return;

        if (ServerRules.Of(db.Database.ProviderName)?.EndSessionSql is { } endSession)
            await ServerRules.EndSessionAsync(connection, endSession).ConfigureAwait(false);
        ServerRules.ClearPool(connection);
    }

    /// <summary>
    /// Refuses a server on which a statement is not committed by itself. EF Core opens no transaction around a single
    /// statement, so each write of the store would report success and none would be kept. Every database is asked once,
    /// while the host starts or by the first operation there.
    /// </summary>
    private async Task EnsureServerCommitsAsync(TContext db, CancellationToken cancellationToken)
    {
        if (ServerRules.Of(db.Database.ProviderName) is not { AutocommitSql: { } sql } server)
            return;

        var database = Databases.Of(db.Database.GetDbConnection());
        if (database.Commits)
            return;

        if (Number(await AskForSettingAsync(db, server, sql, cancellationToken).ConfigureAwait(false)) == 0)
        {
            throw new InvalidOperationException(
                $"The EF Core durable-flow store cannot work with autocommit off on {server.Name} (@@autocommit = 0, from the server's configuration or its init_connect). " +
                "It writes with single statements, and none of them would ever be committed although each reports success, so no flow would run. " +
                "Turn autocommit on for the server, or for the sessions of this user.");
        }

        database.Commits = true;
    }

    /// <summary>
    /// Runs one statement that changes a row. Where PostgreSQL would run it above READ COMMITTED, in a transaction at that
    /// level: it refuses serializable writes to different rows over each other, by the index page they touch, and each
    /// refusal holds a run up. READ COMMITTED is enough, since each write decides by its own row. A read is never refused
    /// over writes at that level and stays as it is. One transaction for each statement, because after a failure PostgreSQL
    /// takes nothing more in the same one.
    /// </summary>
    private async Task<T> WriteAsync<T>(TContext db, Func<CancellationToken, Task<T>> statement, CancellationToken cancellationToken)
    {
        if (!await RaisesIsolationAsync(db, cancellationToken).ConfigureAwait(false))
            return await statement(cancellationToken).ConfigureAwait(false);

        return await db.Database.CreateExecutionStrategy().ExecuteAsync(
            async token =>
            {
                await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, token).ConfigureAwait(false);
                var answer = await statement(token).ConfigureAwait(false);
                await transaction.CommitAsync(token).ConfigureAwait(false);
                return answer;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether a statement runs above READ COMMITTED by itself, because the role, the database or the connection string raises
    /// the default. Every database is asked once, by the first write there.
    /// </summary>
    private async ValueTask<bool> RaisesIsolationAsync(TContext db, CancellationToken cancellationToken)
    {
        if (ServerRules.Of(db.Database.ProviderName) is not { DefaultIsolationSql: { } sql } server)
            return false;

        var database = Databases.Of(db.Database.GetDbConnection());
        if (!database.IsLevelKnown)
        {
            var level = await AskForSettingAsync(db, server, sql, cancellationToken).ConfigureAwait(false) as string;
            database.RaisesIsolation = level is "repeatable read" or "serializable";
            database.IsLevelKnown = true;
        }

        return database.RaisesIsolation;
    }

    /// <summary>
    /// What the server answers a question about a setting with; <c>null</c> when it, or a proxy before it, does not know the
    /// question. The store goes on then, rather than failing every operation over it.
    /// </summary>
    private static async Task<object?> AskForSettingAsync(TContext db, ServerRules server, string sql, CancellationToken cancellationToken)
    {
        var connection = db.Database.GetDbConnection();
        try
        {
            // It may be the first statement on a connection that has died in the pool (see HoldConnectionAsync).
            return await db.Database.CreateExecutionStrategy().ExecuteAsync(token => AskServerAsync(db, sql, token), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (connection.State == ConnectionState.Open && !cancellationToken.IsCancellationRequested && ServerRules.Has(ex, error => !server.IsRefusedWrite(error)))
        {
            return null;
        }
    }

    /// <summary>One value from the server behind the context's connection. Through EF Core, so that the application's logging and interceptors see it like any other command.</summary>
    private static Task<object?> AskServerAsync(TContext db, string sql, CancellationToken cancellationToken)
        => db.GetService<IRawSqlCommandBuilder>()
            .Build(sql)
            .ExecuteScalarAsync(
                new RelationalCommandParameterObject(
                    db.GetService<IRelationalConnection>(), null, null, db, db.GetService<IRelationalCommandDiagnosticsLogger>()),
                cancellationToken);

    /// <summary>
    /// Asks <paramref name="question"/>, and where its answer counts only from a server that takes writes, whether this
    /// one does: always with <paramref name="mustBeCurrent"/>, else only when there is no such row. An execution strategy
    /// repeats both or neither, since a repeat may go to another server.
    /// </summary>
    private async Task<T?> AskAsync<T>(
        TContext db,
        Func<TContext, CancellationToken, Task<T?>> question,
        bool mustBeCurrent,
        string subject,
        CancellationToken cancellationToken)
        where T : class
    {
        if (ServerRules.Of(db.Database.ProviderName) is not { } server)
            return await question(db, cancellationToken).ConfigureAwait(false);

        return await db.Database.CreateExecutionStrategy().ExecuteAsync(
            async token =>
            {
                var answer = await question(db, token).ConfigureAwait(false);
                if (answer is null || mustBeCurrent)
                    await RefuseReadOnlyServerAsync(db, server, subject, token).ConfigureAwait(false);
                return answer;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Throws when the server behind the operation's connection takes no writes, and empties the pool.</summary>
    private async Task RefuseReadOnlyServerAsync(TContext db, ServerRules server, string subject, CancellationToken cancellationToken)
    {
        var answer = await AskServerAsync(db, server.RefusesWritesSql, cancellationToken).ConfigureAwait(false);
        if (Convert.ToInt32(answer, CultureInfo.InvariantCulture) == 0)
            return;

        await LeaveServerAsync(db).ConfigureAwait(false);
        throw new ReadOnlyServerException(subject, server.Name);
    }

    /// <summary>
    /// Whether a write that is decided by its row count has changed the row. "No" from a server that may pass over a
    /// write it would have refused counts only when it takes writes: "no" to a renewal gives a healthy lease up.
    /// </summary>
    private async Task<bool> HasChangedAsync(TContext db, int affected, string operation, string flowId, CancellationToken cancellationToken)
    {
        if (RowCount(affected, operation) > 0)
            return true;

        if (ServerRules.Of(db.Database.ProviderName) is { MissesQuietly: true } server)
            await RefuseReadOnlyServerAsync(db, server, $"The {operation} of durable flow {DurableFlowStoreShared.Quoted(flowId)}", cancellationToken).ConfigureAwait(false);
        return false;
    }

    /// <summary>Whether the id ends in a space that this server does not see (see <see cref="DurableFlowStoreShared.EndsInIgnoredSpace"/>): no run can have it.</summary>
    private static bool EndsInIgnoredSpace(TContext db, string flowId)
        => DurableFlowStoreShared.EndsInIgnoredSpace(flowId) && FlowIdCollationRules.CaseFoldingProvider(db.Database.ProviderName) is not null;

    /// <summary>
    /// Deletes one bounded batch of expired rows, without those that another session holds where the server has a way to
    /// leave them out: waiting for one would keep the create this rides on waiting too, up to the command timeout.
    /// </summary>
    private async Task<int> PruneExpiredAsync(TContext db, DatabaseMemory.Database database, CancellationToken cancellationToken)
    {
        if (!database.LacksSkipLocked && ServerRules.Of(db.Database.ProviderName) is { PruneSql: { } pruneSql } server && FindColumns(db) is { } columns)
        {
            var sql = pruneSql(columns.Table, columns.Key, columns.Expiry, DurableFlowStoreShared.PruneBatchSize);
            if (server.PruneAnswers)
                return await WriteAsync(db, token => PruneForAnAnswerAsync(db, sql, NowParameter(db, columns.ExpiryType), token), cancellationToken).ConfigureAwait(false);

            try
            {
                return server.DeleteByKeySql is { } deleteSql
                    ? await PruneInTwoStepsAsync(db, database, columns, sql, deleteSql, cancellationToken).ConfigureAwait(false)
                    : await WriteAsync(db, token => db.Database.ExecuteSqlRawAsync(sql, [NowParameter(db, columns.ExpiryType)], token), cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ServerRules.IsUnknownSyntax(ex))
            {
                database.LacksSkipLocked = true;
            }
        }

        return await WriteAsync(db, token => PruneInAnyDialectAsync(db, token), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Locks the expired rows that nobody else holds, and deletes exactly these while the locks last. At READ COMMITTED,
    /// where InnoDB lets go of a row that it has read and that does not match: above that a prune which reads more than the
    /// expired rows, for want of the expiry index, keeps every live run locked until it ends. A server whose binary log
    /// takes statements refuses to write there, and is pruned at REPEATABLE READ.
    /// </summary>
    private static async Task<int> PruneInTwoStepsAsync(
        TContext db, DatabaseMemory.Database database, Columns columns, string lockSql, Func<string, string, string, string> deleteSql, CancellationToken cancellationToken)
    {
        if (!database.LogsStatements)
        {
            try
            {
                return await PruneInTwoStepsAsync(db, database, columns, lockSql, deleteSql, IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ServerRules.IsRowLoggingRequired(ex))
            {
                database.LogsStatements = true;
            }
        }

        return await PruneInTwoStepsAsync(db, database, columns, lockSql, deleteSql, IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
    }

    private static Task<int> PruneInTwoStepsAsync(
        TContext db,
        DatabaseMemory.Database database,
        Columns columns,
        string lockSql,
        Func<string, string, string, string> deleteSql,
        IsolationLevel isolationLevel,
        CancellationToken cancellationToken)
        => db.Database.CreateExecutionStrategy().ExecuteAsync(
            async token =>
            {
                await using var transaction = await db.Database.BeginTransactionAsync(isolationLevel, token).ConfigureAwait(false);
                var expired = new List<string>();
                await using (var command = db.Database.GetDbConnection().CreateCommand())
                {
                    command.Transaction = transaction.GetDbTransaction();
                    command.CommandText = lockSql;
                    if (db.Database.GetCommandTimeout() is { } timeout)
                        command.CommandTimeout = timeout;
                    command.Parameters.Add(NowParameter(db, columns.ExpiryType));
                    await using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                        expired.Add(reader.GetString(0));
                }

                if (expired.Count == 0)
                    return 0;

                var pruned = await DeleteLockedAsync(db, database, columns, expired, deleteSql, token).ConfigureAwait(false);
                await transaction.CommitAsync(token).ConfigureAwait(false);
                return pruned;
            },
            cancellationToken);

    /// <summary>
    /// Deletes the rows that the transaction has locked, through the primary key and nothing else: for so many of them the
    /// optimizer may prefer to read the whole table, and the DELETE would then wait for any run that somebody has locked.
    /// Where the application has given the table another key, the server decides.
    /// </summary>
    private static async Task<int> DeleteLockedAsync(
        TContext db, DatabaseMemory.Database database, Columns columns, List<string> expired, Func<string, string, string, string> deleteSql, CancellationToken cancellationToken)
    {
        if (!database.LacksPrimaryKey)
        {
            DbParameter[] keys;
            await using (var command = db.Database.GetDbConnection().CreateCommand())
                keys = [.. expired.Select((id, number) => columns.KeyType.CreateParameter(command, $"@id{number}", id, nullable: false))];
            try
            {
                return await db.Database.ExecuteSqlRawAsync(
                    deleteSql(columns.Table, columns.Key, string.Join(", ", keys.Select(static key => key.ParameterName))), keys, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ServerRules.IsUnknownIndex(ex))
            {
                database.LacksPrimaryKey = true;
            }
        }

        return await Records(db).Where(r => expired.Contains(r.FlowId)).ExecuteDeleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs a prune that answers with a number of its own. That is the last thing it says: a trigger of the application's may
    /// select something before it.
    /// </summary>
    private static async Task<int> PruneForAnAnswerAsync(TContext db, string sql, DbParameter now, CancellationToken cancellationToken)
    {
        var prune = db.GetService<IRawSqlCommandBuilder>().Build(sql, [now]);
        await using var reader = await prune.RelationalCommand.ExecuteReaderAsync(
            new RelationalCommandParameterObject(
                db.GetService<IRelationalConnection>(), prune.ParameterValues, null, db, db.GetService<IRelationalCommandDiagnosticsLogger>()),
            cancellationToken).ConfigureAwait(false);
        long? answer = null;
        do
        {
            while (await reader.DbDataReader.ReadAsync(cancellationToken).ConfigureAwait(false))
                answer = Number(reader.DbDataReader.GetValue(0));
        }
        while (await reader.DbDataReader.NextResultAsync(cancellationToken).ConfigureAwait(false));

        return (int)(answer ?? throw new InvalidOperationException("The EF Core durable-flow store was not told how many rows its prune has deleted."));
    }

    /// <summary>The time, bound the way EF Core binds a value it compares with the expiry column.</summary>
    private static DbParameter NowParameter(TContext db, RelationalTypeMapping expiryType)
    {
        using var command = db.Database.GetDbConnection().CreateCommand();
        return expiryType.CreateParameter(command, "@now", DateTime.UtcNow, nullable: false);
    }

    /// <summary>The names, quoted, that the application's model gives the table and the two columns the prune needs, and how to bind a value for each.</summary>
    private sealed record Columns(string Table, string Key, RelationalTypeMapping KeyType, string Expiry, RelationalTypeMapping ExpiryType);

    /// <summary>What the prune has to know of the application's model; <c>null</c> when it maps no table.</summary>
    private static Columns? FindColumns(TContext db)
    {
        var quote = db.GetService<ISqlGenerationHelper>();
        if (db.Model.FindEntityType(typeof(DurableFlowStateRecord)) is not { } entity
            || StoreObjectIdentifier.Create(entity, StoreObjectType.Table) is not { } table
            || entity.FindProperty(nameof(DurableFlowStateRecord.FlowId)) is not { } key
            || key.GetColumnName(table) is not { } keyColumn
            || key.FindTypeMapping() is not RelationalTypeMapping keyType
            || entity.FindProperty(nameof(DurableFlowStateRecord.ExpiresAtUtc)) is not { } expiry
            || expiry.GetColumnName(table) is not { } expiryColumn
            || expiry.FindTypeMapping() is not RelationalTypeMapping expiryType)
        {
            return null;
        }

        return new(quote.DelimitIdentifier(table.Name, table.Schema), quote.DelimitIdentifier(keyColumn), keyType, quote.DelimitIdentifier(expiryColumn), expiryType);
    }

    private static async Task<int> PruneInAnyDialectAsync(TContext db, CancellationToken cancellationToken)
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
        // which the expires index serves directly (in flow-id order each batch would sort or walk
        // the whole expired backlog), and an ordered Take keeps providers from warning about it.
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
    /// A row count the store decides on, refused when the provider could not report one. A SQL Server
    /// session that starts with <c>SET NOCOUNT ON</c> (<c>sp_configure 'user options', 512</c>, or a
    /// connection-level setting) reports -1 for every statement. Read as "no rows", that would turn
    /// every acquire, renewal, checkpoint and delete into a lost race although the row was written,
    /// and runs would churn through lease contention into the dead-letter queue with no hint at the
    /// cause.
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
    /// ledger is keyed by flow id alone, so no filter can be right for it. An app-wide one (a tenant
    /// filter applied to every entity type) would hide rows written under another tenant, and the
    /// worker's create would collide with a row it cannot see until the start job is dead-lettered.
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
        return await RunAsync(async (db, token) =>
        {
            if (EndsInIgnoredSpace(db, flowId))
                return false;

            var now = DateTime.UtcNow;
            var leaseExpiresAtUtc = DurableFlowStoreShared.AddSaturating(now, leaseDuration);
            var query = Records(db).Where(r =>
                r.FlowId == flowId
                && r.ExpiresAtUtc > now
                && (acquire
                    ? r.LeaseId == null || r.LeaseExpiresAtUtc <= now || r.LeaseId == leaseId
                    : r.LeaseId == leaseId && r.LeaseExpiresAtUtc > now));
            var updated = await WriteAsync(db, inner => query.ExecuteUpdateAsync(setters => setters
                    .SetProperty(r => r.LeaseId, leaseId)
                    .SetProperty(r => r.LeaseExpiresAtUtc, leaseExpiresAtUtc), inner), token)
                .ConfigureAwait(false);
            return await HasChangedAsync(db, updated, acquire ? "lease acquire" : "lease renewal", flowId, token).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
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
                    holdsConnection = await HoldConnectionAsync(context, cancellationToken).ConfigureAwait(false);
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
    /// Opens the operation's connection and keeps it to the end of the operation: whether the server takes writes has to
    /// be asked of the one that has given the answer (see <see cref="ServerRules"/>).
    /// <para>
    /// On SQL Server it also puts that connection at READ COMMITTED. A pooled session keeps the
    /// isolation level its last user set, and this store shares the application's pool: at SNAPSHOT a
    /// checkpoint that meets the run's own lease renewal fails with an update conflict (error 3960), and
    /// the finished step runs again; at READ UNCOMMITTED a load can answer with a checkpoint that never
    /// commits. EF Core writes the statements here, so the level takes a round trip of its own. It is the
    /// first statement on a connection that may have died in the pool, which a raw command does not retry:
    /// the application's execution strategy has to be asked for.
    /// </para>
    /// </summary>
    /// <returns>Whether the context's connection was opened, and is the lease's to close.</returns>
    private static async ValueTask<bool> HoldConnectionAsync(TContext context, CancellationToken cancellationToken)
    {
        if (ServerRules.Of(context.Database.ProviderName) is null)
            return false;

        await context.Database.CreateExecutionStrategy().ExecuteAsync(
            context.Database,
            static async (database, token) =>
            {
                await database.OpenConnectionAsync(token).ConfigureAwait(false);
                if (!FlowIdCollationRules.IsSqlServer(database.ProviderName))
                    return;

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
    /// the provider name, no I/O. If only the first operation made it, it would come too late:
    /// the flow starter publishes first and tolerates a store fault after the publish, so a
    /// context that does not map the ledger, or leaves flow_id on a case-folding collation, would
    /// accept every start and dead-letter every job.
    /// <para>
    /// Only a refusal throws. Obtaining the context is the application's code (its
    /// factory, its constructor) and may legitimately need what only a running host provides; a
    /// failure there is logged and left to the first operation, which reports it. So is a server that
    /// does not answer, where there is something to ask it (see <see cref="EnsureServerCommitsAsync"/>).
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

        bool asksTheServer;
        await using (lease)
        {
            // Only the mapping REFUSAL fails the start: reading the model runs the application's
            // own OnConfiguring/OnModelCreating, which may fail at host start for a reason the
            // first operation does not share (a provider configured from a secret loaded later).
            string? refusal;
            try
            {
                refusal = FindMappingRefusal(lease.Context);
                asksTheServer = refusal is null && ServerRules.Of(lease.Context.Database.ProviderName)?.AutocommitSql is not null;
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

        if (asksTheServer)
            await AskServerAtHostStartAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task AskServerAtHostStartAsync(CancellationToken cancellationToken)
    {
        try
        {
            // An operation that does nothing asks what every first one does, on a context of its own: past the limit it is left behind.
            await BoundedCall.RunAsync(
                token => Task.Run(() => RunAsync(static (_, _) => Task.FromResult(true), token), CancellationToken.None),
                StartupProbeTimeout,
                "The EF Core durable-flow store's question to its server at host start",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && !DurableFlowStoreShared.IsTableRefusal(ex, "EF Core"))
        {
            SafeLog.Try((Logger: _logger, Error: ex, Context: typeof(TContext).Name), static state => state.Logger?.LogWarning(
                state.Error,
                "The EF Core durable-flow store could not ask the server of '{Context}' while the host started; it is asked by the store's first operation instead.",
                state.Context));
        }
    }

    /// <summary>Longest the host start waits for the server before leaving it to the first operation (settable as a test seam).</summary>
    internal TimeSpan StartupProbeTimeout { get; init; } = TimeSpan.FromSeconds(5);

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

        if (!context.Database.IsRelational())
        {
            return $"'{typeof(TContext).Name}' uses {context.Database.ProviderName ?? "a provider"}, which is not relational. The EF Core durable-flow store " +
                "creates, checkpoints and leases runs with set-based updates and deletes, which only a relational provider has, so no flow would ever run. " +
                "Use a relational provider for this context, or another durable-flow store (WithInMemoryDurableFlows() for tests).";
        }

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

        // The collation says how the column compares, not what it can hold. The mapping asks for a Unicode
        // column; what the application says of it afterwards wins.
        var keyType = (entity.FindProperty(nameof(DurableFlowStateRecord.FlowId))?.FindTypeMapping() as RelationalTypeMapping)?.StoreType;
        if (FlowIdCollationRules.IsSqlServer(context.Database.ProviderName) && FlowIdCollationRules.IsOneByteColumn(keyType, collation))
        {
            return $"'{typeof(TContext).Name}' maps {nameof(DurableFlowStateRecord)}.{nameof(DurableFlowStateRecord.FlowId)} to {keyType}, which stores a " +
                "question mark for every character outside its code page. Two flow ids can become one key there: the second flow fails to start and a load " +
                $"returns the other run's state. Call modelBuilder.Entity<{nameof(DurableFlowStateRecord)}>().Property(record => record.{nameof(DurableFlowStateRecord.FlowId)})" +
                $".HasColumnType(\"nvarchar(400)\") after {nameof(EFCoreDurableFlowModelBuilderExtensions.ConfigureAsyncResponseDurableFlows)}() and add a migration.";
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
