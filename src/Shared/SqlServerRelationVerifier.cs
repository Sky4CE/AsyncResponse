using Microsoft.Data.SqlClient;
using System.Globalization;
using System.Text;

namespace AsyncResponse.Internal;

/// <summary>
/// Catalog verification that every object a SQL Server store just ensured actually IS what its DDL
/// intended — the SQL Server counterpart of <c>PostgreSqlRelationVerifier</c>.
/// <para>
/// The stores guard their DDL with <c>IF OBJECT_ID(N'…', N'U') IS NULL</c>, which answers only
/// "is there a user table with this name". That leaves two silent failure modes. A name occupied
/// by a DIFFERENT object kind (a view, a synonym, a procedure) makes the guard fall through and
/// the CREATE fail with raw error 2714. A name occupied by ANOTHER component's user table makes
/// the guard skip creation entirely, and the store then fails at its first query on a column that
/// does not exist. Both are caught here with an actionable message instead.
/// </para>
/// <para>
/// Every store runs it AFTER its DDL transaction committed, outside any transaction (a transaction
/// that has just run DDL still holds schema-modification locks, and catalog reads under those can
/// deadlock with the store's own live traffic). The DDL itself is serialized by the schema-keyed
/// <c>sp_getapplock</c> the AsyncResponse SQL Server stores share, and what these checks look for
/// is somebody ELSE'S committed object occupying a name, never a store's own uncommitted work.
/// Source-linked into the channel, transport, and durable-flow packages (separate packages cannot
/// share compiled code).
/// </para>
/// </summary>
internal static class SqlServerRelationVerifier
{
    /// <summary>
    /// One expected column: name, rendered type (<c>nvarchar(400)</c>, <c>nvarchar(max)</c>,
    /// <c>datetime2(7)</c>, …), and nullability. The fractional-seconds types state their scale:
    /// SQL Server ROUNDS on store, so a reduced-scale column is not a narrower clock but a
    /// different one — a stored timestamp can round BELOW an already-observed full-precision
    /// watermark and reorder the events the stores compare. <paramref name="RequiresBinaryCollation"/>
    /// marks the columns that store an identity the library compares ORDINALLY — correlation ids,
    /// flow ids, queue names. Under a case-insensitive column collation (the default in a great
    /// many SQL Server deployments) the database treats <c>foo</c> and <c>FOO</c> as the same key,
    /// so two distinct ids collide: lookups cross-match and primary keys reject the second id.
    /// </summary>
    /// <remarks>
    /// A <c>null</c> <c>Type</c> means the store does not constrain this column's type: it must
    /// exist with the declared nullability, and nothing more is compared or reported. Only a store
    /// whose queries stay correct under ANY storage type may declare one.
    /// <para>
    /// <c>DefaultExpression</c> is the exact <c>sys.default_constraints.definition</c> rendering,
    /// given for the columns the store never names on insert and therefore DEPENDS on:
    /// <c>(sysutcdatetime())</c>, <c>((0))</c>, <c>(N'{}')</c>. <c>null</c> means the store always
    /// supplies the value itself. The text is compared only when the login may read it (see
    /// <see cref="ActualColumn.DefaultHidden"/>).
    /// </para>
    /// </remarks>
    internal readonly record struct ExpectedColumn(
        string Name,
        string? Type,
        bool Nullable,
        bool RequiresBinaryCollation = false,
        string? DefaultExpression = null)
    {
        /// <summary>
        /// Treats the width of a <c>nvarchar(n)</c>/<c>varchar(n)</c> <c>Type</c> as a MINIMUM: the
        /// same base type at a larger width (or <c>max</c>) is accepted, as the MySQL and Oracle
        /// verifiers accept a more generous schema. Opt-in per column, for a store whose queries
        /// stay correct at any wider width; everything else stays exact.
        /// </summary>
        public bool MinimumWidth { get; init; }
    }

    /// <summary>
    /// One expected object: a user table (verified against <paramref name="Columns"/> when given),
    /// a sequence (verified <c>bigint</c>, increment 1, no cycle), or an index (verified to sit on
    /// <paramref name="OwningTable"/> as a non-unique, unfiltered, enabled rowstore index over
    /// exactly <paramref name="KeyColumns"/> in order).
    /// </summary>
    /// <remarks>
    /// <c>PrimaryKey</c> lists the key columns in order, when the store's correctness depends on
    /// them: the idempotent-publish insert and the per-id upsert rely on the primary key REJECTING
    /// a duplicate. A same-name table without it accepts every duplicate silently.
    /// </remarks>
    internal readonly record struct ExpectedObject(
        string Name,
        SqlServerObjectKind Kind,
        ExpectedColumn[]? Columns = null,
        string[]? PrimaryKey = null,
        string? OwningTable = null,
        string[]? KeyColumns = null)
    {
        /// <summary>
        /// What the store does to this table in statements with an <c>OUTPUT</c> clause that has no <c>INTO</c>. SQL
        /// Server refuses those as soon as the table has an enabled trigger for the same action (error 334), so a table
        /// that has one is refused. <c>None</c> for a table whose statements get along with triggers.
        /// </summary>
        public SqlServerTriggerActions NoTriggersFor { get; init; }
    }

    /// <summary>
    /// Verifies every expected object, reporting missing ones as errors. Pass the DDL transaction
    /// so the checks see uncommitted work; pass <c>null</c> when the objects of interest are
    /// already committed. <see cref="ThrowDiagnosedCollisionAsync"/> runs the same checks after a
    /// FAILED batch, where absence is the failure's consequence rather than reportable evidence.
    /// </summary>
    public static Task VerifyAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
        => VerifyCoreAsync(connection, transaction, schemaName, componentName, expected, reportAbsence: true, cancellationToken);

    private static async Task VerifyCoreAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        bool reportAbsence,
        CancellationToken cancellationToken)
    {
        var actual = await LoadObjectKindsAsync(connection, transaction, schemaName, expected, cancellationToken).ConfigureAwait(false);

        // Diagnose in CAUSE order, not declaration order. When this runs after a failed DDL batch,
        // several expected objects are missing precisely BECAUSE one name was already taken — so
        // reporting "does not exist" first would name a victim and hide the culprit. Anything that
        // is present and wrong is checked first; absence is only reported once nothing present
        // explains it.
        foreach (var expectedObject in expected)
        {
            // Indexes live in sys.indexes, not sys.objects, and their names are per-table rather
            // than schema-wide — an unrelated object sharing an index's name collides with nothing.
            if (expectedObject.Kind == SqlServerObjectKind.Index)
                continue;

            if (!actual.TryGetValue(expectedObject.Name, out var foundType))
                continue;

            var expectedType = expectedObject.Kind == SqlServerObjectKind.Table ? "U" : "SO";
            if (!string.Equals(foundType, expectedType, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    $"The SQL Server {componentName} store expected '{schemaName}.{expectedObject.Name}' to be {Describe(expectedType)}, " +
                    $"but the name is occupied by {Describe(foundType)}. The store's existence guard only looks for its own object kind, " +
                    "so it either skipped creation or failed with error 2714. " + CollisionGuidance);
            }
        }

        var present = expected.Where(e => actual.ContainsKey(e.Name)).ToArray();
        await VerifySequencesAsync(connection, transaction, schemaName, componentName, present, cancellationToken).ConfigureAwait(false);
        await VerifyTableColumnsAsync(connection, transaction, schemaName, componentName, present, cancellationToken).ConfigureAwait(false);
        await VerifyPrimaryKeysAsync(connection, transaction, schemaName, componentName, present, cancellationToken).ConfigureAwait(false);
        await VerifyTriggersAsync(connection, transaction, schemaName, componentName, present, cancellationToken).ConfigureAwait(false);
        await VerifyIndexesAsync(connection, transaction, schemaName, componentName, expected, reportAbsence, cancellationToken).ConfigureAwait(false);

        // In diagnosis mode absence proves nothing: the failed batch's transaction was rolled back
        // before the diagnosis ran, so the expected objects are missing BECAUSE the batch failed —
        // reporting one would bury the real error (permissions, a full disk, a killed session)
        // under a phantom collision. Reaching this point there, the caller rethrows the original
        // failure.
        if (!reportAbsence)
            return;

        foreach (var expectedObject in expected)
        {
            // Index existence was already settled against sys.indexes in VerifyIndexesAsync.
            if (expectedObject.Kind == SqlServerObjectKind.Index)
                continue;

            if (!actual.ContainsKey(expectedObject.Name))
                throw new InvalidOperationException(
                    $"The SQL Server {componentName} store expected '{schemaName}.{expectedObject.Name}' to exist after schema creation, but it does not.");
        }
    }

    /// <summary>
    /// Turns a FAILED DDL batch into the actionable diagnosis, or lets the original error stand.
    /// The batch can die before <see cref="VerifyAsync"/> ever runs — a name held by another
    /// component's table suppresses the guarded CREATE and the statements after it hit the wrong
    /// table; a name held by a view fails outright with error 2714. Re-running the checks on a
    /// FRESH connection (the colliding objects are somebody else's and already committed) recovers
    /// the precise reason. When they find nothing, the caller rethrows: a failure from permissions,
    /// a full disk, or a dropped connection is not a collision and must not be reported as one.
    /// <para>
    /// <paramref name="failedTransaction"/> is rolled back FIRST (best effort). Without
    /// XACT_ABORT a statement-level error leaves the batch running, so objects created before the
    /// failing statement are still uncommitted in the open transaction, and the fresh
    /// connection's catalog read of exactly those names would wait on its locks until the command
    /// timeout. And only the verifier's OWN diagnosis may replace the original error: anything
    /// else the diagnosis hits (a pool-timeout <see cref="InvalidOperationException"/> on open, a
    /// <see cref="SqlException"/> from a catalog query) returns, so the caller's <c>throw;</c>
    /// surfaces the real failure instead of an unrelated one.
    /// </para>
    /// </summary>
    public static async Task ThrowDiagnosedCollisionAsync(
        Func<CancellationToken, Task<SqlConnection>> openConnectionAsync,
        SqlException failure,
        SqlTransaction? failedTransaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
    {
        if (failedTransaction is not null)
        {
            try
            {
                await failedTransaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Already rolled back by the server (a doomed or zombied transaction) or the
                // connection is gone; either way nothing of ours is holding locks any more.
            }
        }

        try
        {
            await using var diagnosis = await openConnectionAsync(cancellationToken).ConfigureAwait(false);

            // reportAbsence: false — the failed batch's own objects were rolled back, so on this
            // fresh connection every expected object may legitimately be missing; only something
            // PRESENT and wrong is evidence of a collision.
            await VerifyCoreAsync(diagnosis, transaction: null, schemaName, componentName, expected, reportAbsence: false, cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidOperationException diagnosed) when (IsDiagnosis(diagnosed, componentName))
        {
            throw new InvalidOperationException(diagnosed.Message, failure);
        }
        catch (Exception)
        {
            // The server (or the diagnosis itself) is the problem, not the schema; the original
            // error says so.
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is one of this verifier's own findings — every one
    /// names the store it verified — rather than a provider failure the diagnosis ran into.
    /// </summary>
    private static bool IsDiagnosis(InvalidOperationException exception, string componentName)
        => exception.Message.StartsWith($"The SQL Server {componentName} store", StringComparison.Ordinal);

    private static async Task<Dictionary<string, string>> LoadObjectKindsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            SELECT o.name, RTRIM(o.type)
            FROM sys.objects o
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND o.name IN ({NameParameters(command, expected.Select(e => e.Name))});
            """;
        command.Parameters.AddWithValue("@schema", schemaName);

        // OrdinalIgnoreCase, matching how the server itself matched: under a case-insensitive
        // catalog collation (the common default) the IN list above returns a foreign object whose
        // name differs from the configured spelling only in case. Keyed ordinally, every later
        // lookup by the CONFIGURED spelling would miss it: the kind/column/PK checks would
        // silently skip the collision, and the final absence loop would report the object as
        // "does not exist".
        var actual = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            actual[reader.GetString(0)] = reader.GetString(1);
        return actual;
    }

    /// <summary>
    /// The ack sequence is a cross-process monotonic clock: a descending increment or a wrapping
    /// CYCLE would hand out values whose ORDER contradicts the ordering the watermark relies on.
    /// </summary>
    private static async Task VerifySequencesAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
    {
        var sequences = expected.Where(e => e.Kind == SqlServerObjectKind.Sequence).ToArray();
        if (sequences.Length == 0)
            return;

        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            SELECT sq.name, t.name,
                   CASE WHEN t.name = N'bigint' THEN CAST(sq.increment AS bigint) END,
                   sq.is_cycling,
                   CASE WHEN t.name = N'bigint' THEN CAST(sq.maximum_value AS bigint) END
            FROM sys.sequences sq
            JOIN sys.schemas s ON s.schema_id = sq.schema_id
            JOIN sys.types t ON t.user_type_id = sq.user_type_id
            WHERE s.name = @schema AND sq.name IN ({NameParameters(command, sequences.Select(e => e.Name))});
            """;
        command.Parameters.AddWithValue("@schema", schemaName);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var name = reader.GetString(0);
            var type = reader.GetString(1);
            // NULL for a non-bigint sequence. A same-name decimal/numeric one keeps its default
            // MAXVALUE of 10^38-1, and an unconditional CAST AS bigint would end in arithmetic
            // overflow 8115 before EvaluateSequence can give its actionable "found decimal" message.
            long? increment = reader.IsDBNull(2) ? null : reader.GetInt64(2);
            var cycles = reader.GetBoolean(3);
            long? maximum = reader.IsDBNull(4) ? null : reader.GetInt64(4);
            EvaluateSequence(schemaName, componentName, name, type, increment, cycles, maximum);
        }
    }

    /// <summary>
    /// The pure sequence decision over one loaded catalog row, split out so the unit suite can run
    /// it without a server. MAXVALUE is part of it (PostgreSQL-verifier parity): a restricted
    /// maximum passes the type/increment/cycle checks and then exhausts mid-production with
    /// error 11728, on the very path this verification exists to protect.
    /// </summary>
    internal static void EvaluateSequence(
        string schemaName,
        string componentName,
        string name,
        string type,
        long? increment,
        bool cycles,
        long? maximum)
    {
        if (!string.Equals(type, "bigint", StringComparison.Ordinal) || increment != 1 || cycles || maximum != long.MaxValue)
        {
            throw new InvalidOperationException(
                $"The SQL Server {componentName} store's sequence '{schemaName}.{name}' exists but is not a monotonic counter: " +
                $"expected bigint INCREMENT BY 1 NO CYCLE MAXVALUE {long.MaxValue}; found {type}" +
                (increment is { } step ? $" INCREMENT BY {step.ToString(CultureInfo.InvariantCulture)}" : "") +
                $"{(cycles ? " CYCLE" : " NO CYCLE")}" +
                (maximum is { } max ? $" MAXVALUE {max.ToString(CultureInfo.InvariantCulture)}" : "") +
                ". Acknowledgement ordering is derived " +
                "from this sequence, so a descending or wrapping sequence silently reorders delivery, and a restricted maximum exhausts it. Fix it with " +
                $"ALTER SEQUENCE {schemaName}.{name} INCREMENT BY 1 NO CYCLE NO MAXVALUE; (recreate it if the type is wrong).");
        }
    }

    /// <summary>
    /// Column-level verification: a same-kind table occupying the name passes the object-kind
    /// check and fails only at the first query. Every DDL-declared column must exist with the
    /// declared type and nullability; identity columns must carry a case-sensitive collation; and
    /// extra columns are allowed only when an insert that does not name them can still succeed.
    /// </summary>
    private static async Task VerifyTableColumnsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
    {
        var tables = expected.Where(e => e.Kind == SqlServerObjectKind.Table && e.Columns is not null).ToArray();
        if (tables.Length == 0)
            return;

        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            SELECT o.name, c.name, t.name, c.max_length, c.scale, c.is_nullable, ISNULL(c.collation_name, N''),
                   CASE WHEN c.is_computed = 1 OR c.is_identity = 1 OR ISNULL(COLUMNPROPERTY(c.object_id, c.name, 'GeneratedAlwaysType'), 0) <> 0 THEN 2
                        WHEN c.default_object_id <> 0 OR t.name = N'timestamp' THEN 1
                        ELSE 0 END,
                   ISNULL(dc.definition, N''),
                   CASE WHEN c.default_object_id <> 0 AND dc.definition IS NULL THEN 1 ELSE 0 END
            FROM sys.columns c
            JOIN sys.objects o ON o.object_id = c.object_id
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            JOIN sys.types t ON t.user_type_id = c.user_type_id
            LEFT JOIN sys.default_constraints dc ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
            WHERE s.name = @schema AND o.name IN ({NameParameters(command, tables.Select(e => e.Name))});
            """;
        command.Parameters.AddWithValue("@schema", schemaName);

        // OrdinalIgnoreCase throughout, matching how the server itself matched (see the note on
        // LoadObjectKindsAsync): under a case-insensitive catalog collation the IN list above
        // returns rows whose table/column names may differ from the configured spelling only in
        // case. Keyed ordinally, every lookup by the configured spelling would miss them, and a
        // correctly shaped table would be refused as "missing the column".
        var actual = new Dictionary<(string Table, string Column), ActualColumn>(TableColumnComparer.Instance);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                actual[(reader.GetString(0), reader.GetString(1))] = new ActualColumn(
                    Type: RenderType(reader.GetString(2), reader.GetInt16(3), reader.GetByte(4)),
                    Nullable: reader.GetBoolean(5),
                    Collation: reader.GetString(6),
                    Writable: reader.GetInt32(7) != 0,
                    Default: reader.GetString(8))
                {
                    TakesNoValue = reader.GetInt32(7) == 2,
                    DefaultHidden = reader.GetInt32(9) == 1
                };
            }
        }

        EvaluateTableColumns(schemaName, componentName, tables, actual);
    }

    /// <summary>
    /// The pure column decision, over catalog rows already loaded. Split out so the accept/reject
    /// table is exercised without a server, the way the PostgreSQL sibling's <c>Evaluate</c> is.
    /// </summary>
    internal static void EvaluateTableColumns(
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> tables,
        Dictionary<(string Table, string Column), ActualColumn> actual)
    {
        foreach (var table in tables)
        {
            foreach (var column in table.Columns!)
            {
                if (!actual.TryGetValue((table.Name, column.Name), out var found))
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's table '{schemaName}.{table.Name}' exists but is missing the column " +
                        $"'{column.Name}'{(column.Type is null ? "" : $" ({column.Type})")}; a same-name table from another component " +
                        "or a partial manual creation occupies the name. " + CollisionGuidance);

                // An unconstrained (null) type compares and reports nullability alone.
                if ((column.Type is { } expectedType && !TypeMatches(found.Type, expectedType, column.MinimumWidth))
                    || found.Nullable != column.Nullable)
                {
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's table '{schemaName}.{table.Name}' exists but column '{column.Name}' " +
                        $"does not match the expected shape: expected {Shape(column.Type, column.Nullable)}; " +
                        $"found {Shape(column.Type is null ? null : found.Type, found.Nullable)}. " + CollisionGuidance);
                }

                if (found.TakesNoValue)
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's column '{schemaName}.{table.Name}.{column.Name}' is computed, an identity or " +
                        "generated by the server, and a statement that writes such a column fails (error 271, 544, 8102 or 13536). The store " +
                        $"needs an ordinary column of type {found.Type} there.");

                if (column.RequiresBinaryCollation && !IsOrdinalCollation(found.Collation))
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's column '{schemaName}.{table.Name}.{column.Name}' uses the " +
                        $"collation '{found.Collation}', which is not binary. That column stores an identity the library compares " +
                        "ORDINALLY, and any non-binary collation folds something the library treats as distinct — case under a _CI_ " +
                        "collation, accents under _AI, full-width forms under any collation without _WS. Distinct ids would then " +
                        "collide on one key: lookups cross-match and the second id is rejected on insert. Recreate the table (new " +
                        "deployments get COLLATE Latin1_General_100_BIN2 automatically), or ALTER the column to a _BIN2 collation " +
                        "after dropping the keys and indexes that reference it.");

                // A default the store RELIES on (it never names the column on insert) must exist
                // and must compute what the store expects: a missing one fails every insert with
                // error 515, and a different one silently changes behavior — a shifted created_at
                // moves every watermark comparison, a future available_at strands the job forever.
                // A default this login may not read is there, so only its text goes unchecked:
                // reported as missing, it would stop every operation of a runtime login that has
                // just the data permissions the store needs.
                if (column.DefaultExpression is { } expectedDefault
                    && !found.DefaultHidden
                    && !string.Equals(found.Default, expectedDefault, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's column '{schemaName}.{table.Name}.{column.Name}' " +
                        $"{(found.Default.Length == 0 ? "has no default" : $"defaults to {found.Default}")}, but the store never names " +
                        $"it on insert and depends on the default {expectedDefault}. " +
                        (found.Default.Length == 0
                            ? "Every insert would fail with error 515. "
                            : "The rows would carry values the store's own time and visibility logic does not expect. ") +
                        CollisionGuidance);
                }
            }

            // Extra columns are fine only when inserts that do not name them can still succeed.
            var expectedNames = table.Columns!.Select(c => c.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
            foreach (var ((tableName, columnName), found) in actual)
            {
                if (!string.Equals(tableName, table.Name, StringComparison.OrdinalIgnoreCase) || expectedNames.Contains(columnName))
                    continue;

                if (!found.Nullable && !found.Writable)
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's table '{schemaName}.{table.Name}' has an extra column '{columnName}' " +
                        "that is NOT NULL without a default: every insert the store issues would fail with error 515, because the " +
                        "store cannot know to supply a value for it. " + CollisionGuidance);
            }
        }
    }

    /// <summary>
    /// The primary key is load-bearing, not decoration: the transport's insert-if-absent publish
    /// and the flow store's per-id upsert both rely on it to reject a duplicate. A same-name table
    /// carrying the right columns but no key (or a key over different columns) passes every other
    /// check here and then silently accepts duplicate rows.
    /// </summary>
    private static async Task VerifyPrimaryKeysAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
    {
        var keyed = expected.Where(e => e.PrimaryKey is not null).ToArray();
        if (keyed.Length == 0)
            return;

        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            SELECT o.name, col.name, ic.key_ordinal
            FROM sys.indexes i
            JOIN sys.objects o ON o.object_id = i.object_id
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0
            JOIN sys.columns col ON col.object_id = i.object_id AND col.column_id = ic.column_id
            WHERE i.is_primary_key = 1 AND i.is_disabled = 0 AND s.name = @schema
              AND o.name IN ({NameParameters(command, keyed.Select(e => e.Name))});
            """;
        command.Parameters.AddWithValue("@schema", schemaName);

        // OrdinalIgnoreCase for the same reason as the column dictionary above: the IN list
        // matched case-insensitively, so an ordinal key would misreport a case-variant table as
        // "has no primary key" regardless of its real key.
        var actual = new Dictionary<string, List<(byte Ordinal, string Column)>>(StringComparer.OrdinalIgnoreCase);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (!actual.TryGetValue(reader.GetString(0), out var columns))
                    actual[reader.GetString(0)] = columns = [];
                columns.Add((reader.GetByte(2), reader.GetString(1)));
            }
        }

        EvaluatePrimaryKeys(schemaName, componentName, keyed, actual);
    }

    /// <summary>
    /// The pure primary-key decision over loaded catalog rows, split out (like
    /// <see cref="EvaluateIndexes"/>) so the unit suite can run it without a server. Only KEY
    /// columns take part — belt and braces with the query's <c>key_ordinal &gt; 0</c> filter:
    /// SQL Server lists a nonclustered primary key's clustering key at ordinal 0, and it is not
    /// part of the key. Counting it would refuse the standard random-GUID layout (nonclustered
    /// PK over a clustered timestamp index) as "a primary key over (created_at, id)".
    /// </summary>
    internal static void EvaluatePrimaryKeys(
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> keyed,
        Dictionary<string, List<(byte Ordinal, string Column)>> actual)
    {
        foreach (var table in keyed)
        {
            var found = actual.TryGetValue(table.Name, out var columns)
                ? columns.Where(c => c.Ordinal > 0).OrderBy(c => c.Ordinal).Select(c => c.Column).ToArray()
                : [];

            if (!found.AsSpan().SequenceEqual(table.PrimaryKey!, StringComparer.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    $"The SQL Server {componentName} store's table '{schemaName}.{table.Name}' " +
                    $"{(found.Length == 0 ? "has no primary key, or only a disabled one" : $"has a primary key over ({string.Join(", ", found)})")}, " +
                    $"but the store's idempotent writes rely on a primary key over ({string.Join(", ", table.PrimaryKey!)}) to reject " +
                    "duplicates. Without it a retried publish or a concurrent create is accepted twice instead of deduplicated. " +
                    CollisionGuidance);
            }
        }
    }

    /// <summary>
    /// Looks for enabled triggers on the tables that may have none (see <see cref="ExpectedObject.NoTriggersFor"/>):
    /// on such a table the store starts, and then none of its statements with an <c>OUTPUT</c> clause works.
    /// </summary>
    private static async Task VerifyTriggersAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        CancellationToken cancellationToken)
    {
        var tables = expected.Where(e => e.NoTriggersFor != SqlServerTriggerActions.None).ToArray();
        if (tables.Length == 0)
            return;

        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            SELECT o.name, tr.name, te.type_desc
            FROM sys.triggers tr
            JOIN sys.trigger_events te ON te.object_id = tr.object_id
            JOIN sys.objects o ON o.object_id = tr.parent_id
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE tr.is_disabled = 0 AND s.name = @schema AND o.name IN ({NameParameters(command, tables.Select(e => e.Name))});
            """;
        command.Parameters.AddWithValue("@schema", schemaName);

        var triggers = new List<(string Table, string Trigger, string Action)>();
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                triggers.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
        }

        EvaluateTriggers(schemaName, componentName, tables, triggers);
    }

    /// <summary>The pure trigger decision over loaded <c>sys.trigger_events</c> rows, split out like the others.</summary>
    internal static void EvaluateTriggers(
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> tables,
        IReadOnlyList<(string Table, string Trigger, string Action)> triggers)
    {
        foreach (var table in tables)
        {
            foreach (var (tableName, trigger, action) in triggers)
            {
                if (string.Equals(tableName, table.Name, StringComparison.OrdinalIgnoreCase)
                    && Enum.TryParse<SqlServerTriggerActions>(action, ignoreCase: true, out var fires)
                    && (table.NoTriggersFor & fires) != 0)
                {
                    throw new InvalidOperationException(
                        $"The SQL Server {componentName} store's table '{schemaName}.{table.Name}' has the enabled trigger '{trigger}' for " +
                        $"{action}. The store reads what such a statement has changed from its OUTPUT clause, which SQL Server refuses on a " +
                        "table with a trigger (error 334). Drop the trigger or disable it; change data capture records the same without one.");
                }
            }
        }
    }

    /// <summary>
    /// Index verification: the stores' index guard is name-only
    /// (<c>sys.indexes WHERE name = N'…' AND object_id = OBJECT_ID(…)</c>), so it accepts a
    /// same-name index with the WRONG definition — an operator-provisioned index keyed on other
    /// columns silently costs the store its seek, and every poll tick table-scans. The PostgreSQL
    /// sibling's 'i' checks, in the form SQL Server expresses them: rowstore (clustered or
    /// nonclustered both serve the seek), non-unique, unfiltered, enabled, and exactly the key
    /// columns in order. Included columns are extra capacity, not a shape change — the
    /// <c>key_ordinal &gt; 0</c> filter ignores them.
    /// </summary>
    private static async Task VerifyIndexesAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> expected,
        bool reportAbsence,
        CancellationToken cancellationToken)
    {
        var indexes = expected.Where(e => e.Kind == SqlServerObjectKind.Index).ToArray();
        if (indexes.Length == 0)
            return;

        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            SELECT i.name, o.name, i.type, i.is_unique, i.has_filter, i.is_disabled, ic.key_ordinal, col.name
            FROM sys.indexes i
            JOIN sys.objects o ON o.object_id = i.object_id
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            LEFT JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0
            LEFT JOIN sys.columns col ON col.object_id = i.object_id AND col.column_id = ic.column_id
            WHERE s.name = @schema AND i.name IN ({NameParameters(command, indexes.Select(e => e.Name))});
            """;
        command.Parameters.AddWithValue("@schema", schemaName);

        // Keyed by (index, owning table): SQL Server index names are per-table, so a same-name
        // index on an UNRELATED table is not the expected index and not a collision either.
        // OrdinalIgnoreCase tuple comparer for the usual catalog-collation reason.
        var actual = new Dictionary<(string Table, string Column), ActualIndex>(TableColumnComparer.Instance);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var key = (reader.GetString(0), reader.GetString(1));
                if (!actual.TryGetValue(key, out var index))
                {
                    actual[key] = index = new ActualIndex(
                        Type: reader.GetByte(2),
                        IsUnique: reader.GetBoolean(3),
                        HasFilter: reader.GetBoolean(4),
                        IsDisabled: reader.GetBoolean(5),
                        KeyColumns: []);
                }

                if (!await reader.IsDBNullAsync(6, cancellationToken).ConfigureAwait(false))
                    index.KeyColumns.Add((reader.GetByte(6), reader.GetString(7)));
            }
        }

        EvaluateIndexes(schemaName, componentName, indexes, actual, reportAbsence);
    }

    /// <summary>
    /// The pure index decision, over catalog rows already loaded (server-free, like
    /// <see cref="EvaluateTableColumns"/>). Shape first, absence last: a present-but-wrong index
    /// is the culprit an absent sibling would otherwise mask.
    /// </summary>
    internal static void EvaluateIndexes(
        string schemaName,
        string componentName,
        IReadOnlyList<ExpectedObject> indexes,
        Dictionary<(string Table, string Column), ActualIndex> actual,
        bool reportAbsence)
    {
        foreach (var index in indexes)
        {
            if (!actual.TryGetValue((index.Name, index.OwningTable!), out var found))
                continue;

            var foundColumns = found.KeyColumns.OrderBy(c => c.Ordinal).Select(c => c.Column).ToArray();
            if (found.Type is not (1 or 2) || found.IsUnique || found.HasFilter || found.IsDisabled
                || !foundColumns.AsSpan().SequenceEqual(index.KeyColumns!, StringComparer.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    $"The SQL Server {componentName} store's index '{schemaName}.{index.OwningTable}.{index.Name}' exists but does not " +
                    $"match the expected definition: expected a non-unique, unfiltered rowstore index over " +
                    $"({string.Join(", ", index.KeyColumns!)}); found {(found.IsDisabled ? "a disabled" : found.IsUnique ? "a UNIQUE" : "a")}" +
                    $"{(found.HasFilter ? " filtered" : "")} {DescribeIndexType(found.Type)} index over ({string.Join(", ", foundColumns)}). " +
                    "The store's existence guard only asks whether an index with this name exists on the table and guarantees nothing " +
                    "about its shape — drop or rename the existing index so the store can create the correct one.");
            }
        }

        if (!reportAbsence)
            return;

        foreach (var index in indexes)
        {
            if (!actual.ContainsKey((index.Name, index.OwningTable!)))
                throw new InvalidOperationException(
                    $"The SQL Server {componentName} store expected index '{schemaName}.{index.OwningTable}.{index.Name}' to exist " +
                    "after schema creation, but it does not.");
        }
    }

    private static string DescribeIndexType(byte type) => type switch
    {
        1 => "clustered",
        2 => "nonclustered",
        5 or 6 => "columnstore",
        7 => "hash",
        _ => $"type-{type}"
    };

    internal sealed record ActualIndex(
        byte Type,
        bool IsUnique,
        bool HasFilter,
        bool IsDisabled,
        List<(byte Ordinal, string Column)> KeyColumns);

    /// <summary>
    /// Renders a <c>sys.types</c> row the way the DDL declares it. <c>max_length</c> is in bytes,
    /// so the Unicode types halve it, and -1 is the <c>(max)</c> sentinel. The fractional-seconds
    /// types render their SCALE instead: a bare <c>datetime2</c> is <c>datetime2(7)</c>, and
    /// without the digits a reduced-scale column would look like a full-precision one. SQL Server
    /// ROUNDS on store, so <c>datetime2(0)</c> is not a coarser view of the same instant but a
    /// different one, which reorders the timestamps the stores compare.
    /// </summary>
    internal static string RenderType(string typeName, short maxLength, byte scale) => typeName switch
    {
        "nvarchar" or "nchar" => maxLength < 0 ? $"{typeName}(max)" : $"{typeName}({maxLength / 2})",
        "varchar" or "char" or "varbinary" or "binary" => maxLength < 0 ? $"{typeName}(max)" : $"{typeName}({maxLength})",
        "datetime2" or "datetimeoffset" or "time" => $"{typeName}({scale})",
        _ => typeName
    };

    private static bool TypeMatches(string found, string expected, bool minimumWidth)
    {
        if (string.Equals(found, expected, StringComparison.OrdinalIgnoreCase))
            return true;

        return minimumWidth
            && VariableWidth(expected) is ({ } expectedBase, var expectedWidth)
            && VariableWidth(found) is ({ } foundBase, var foundWidth)
            && string.Equals(expectedBase, foundBase, StringComparison.OrdinalIgnoreCase)
            && foundWidth >= expectedWidth;
    }

    // "nvarchar(400)" → ("nvarchar", 400); "(max)" is the widest. Only the variable-width
    // character types: a fixed-width nchar pads its values, which is a different column.
    private static (string? BaseType, int Width) VariableWidth(string type)
    {
        var open = type.IndexOf('(');
        if (open <= 0 || !type.EndsWith(')'))
            return (null, 0);

        var baseType = type[..open];
        if (!baseType.Equals("nvarchar", StringComparison.OrdinalIgnoreCase) && !baseType.Equals("varchar", StringComparison.OrdinalIgnoreCase))
            return (null, 0);

        var width = type[(open + 1)..^1];
        if (width.Equals("max", StringComparison.OrdinalIgnoreCase))
            return (baseType, int.MaxValue);
        return int.TryParse(width, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var value)
            ? (baseType, value)
            : (null, 0);
    }

    private static string Shape(string? type, bool nullable)
        => $"{(type is null ? "" : type + " ")}{(nullable ? "NULL" : "NOT NULL")}";

    // ONLY a binary collation compares by code point, which is what an ordinal contract requires.
    // A merely case-SENSITIVE collation is not enough: _CS_AI still folds accents ('cafe' =
    // 'café'), and even _CS_AS is width-insensitive unless it also carries _WS ('ab' = the
    // full-width 'ａｂ'). Two ids the engine considers different would still collide on the key.
    private static bool IsOrdinalCollation(string collation)
        => collation.Contains("_BIN", StringComparison.OrdinalIgnoreCase);

    private static string NameParameters(SqlCommand command, IEnumerable<string> names)
    {
        // sys.objects.name is sysname (an identifier), so the names are bound as parameters rather
        // than interpolated — the store's configured table names reach this method verbatim.
        var builder = new StringBuilder();
        var index = 0;
        foreach (var name in names)
        {
            if (index > 0)
                builder.Append(", ");

            var parameter = $"@name{index.ToString(CultureInfo.InvariantCulture)}";
            builder.Append(parameter);
            command.Parameters.AddWithValue(parameter, name);
            index++;
        }

        return index == 0 ? "NULL" : builder.ToString();
    }

    private static string Describe(string type) => type switch
    {
        "U" => "a user table",
        "SO" => "a sequence",
        "V" => "a view",
        "SN" => "a synonym",
        "P" => "a stored procedure",
        "IF" or "TF" or "FN" => "a function",
        _ => $"an object of type '{type}'"
    };

    private const string CollisionGuidance =
        "Give this component its own object names (or its own schema) so two AsyncResponse components cannot share one name.";

    internal readonly record struct ActualColumn(string Type, bool Nullable, string Collation, bool Writable, string Default)
    {
        /// <summary>
        /// The server fills the column in and refuses any other value: a computed one, an identity, or a period column
        /// of a temporal table. Harmless for an extra column, fatal for one the store writes.
        /// </summary>
        public bool TakesNoValue { get; init; }

        /// <summary>
        /// The column has a default whose text this login may not read:
        /// <c>sys.default_constraints.definition</c> is NULL without VIEW DEFINITION (or ALTER,
        /// CONTROL, TAKE OWNERSHIP) on the table, while <c>sys.columns.default_object_id</c>, visible
        /// with any permission on it, still says that a default exists. <see cref="Default"/> is
        /// empty then, as it is for a column without a default.
        /// </summary>
        public bool DefaultHidden { get; init; }
    }

    /// <summary>Case-insensitive (table, column) tuple comparer — catalog name matching is
    /// case-insensitive under the common catalog collations, so the keys must be too.</summary>
    internal sealed class TableColumnComparer : IEqualityComparer<(string Table, string Column)>
    {
        public static readonly TableColumnComparer Instance = new();

        public bool Equals((string Table, string Column) x, (string Table, string Column) y)
            => string.Equals(x.Table, y.Table, StringComparison.OrdinalIgnoreCase)
                && string.Equals(x.Column, y.Column, StringComparison.OrdinalIgnoreCase);

        public int GetHashCode((string Table, string Column) value)
            => HashCode.Combine(
                StringComparer.OrdinalIgnoreCase.GetHashCode(value.Table),
                StringComparer.OrdinalIgnoreCase.GetHashCode(value.Column));
    }
}

/// <summary>The SQL Server object kinds an AsyncResponse store creates.</summary>
internal enum SqlServerObjectKind
{
    /// <summary>A user table (<c>sys.objects.type = 'U'</c>).</summary>
    Table = 0,

    /// <summary>A sequence object (<c>sys.objects.type = 'SO'</c>).</summary>
    Sequence = 1,

    /// <summary>An index, verified against <c>sys.indexes</c> (indexes are not in <c>sys.objects</c>).</summary>
    Index = 2
}

/// <summary>What a trigger fires for, named as in <c>sys.trigger_events.type_desc</c>.</summary>
[Flags]
internal enum SqlServerTriggerActions
{
    None = 0,
    Insert = 1,
    Update = 2,
    Delete = 4
}
