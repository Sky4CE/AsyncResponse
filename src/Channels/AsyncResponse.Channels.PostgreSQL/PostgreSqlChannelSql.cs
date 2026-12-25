using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using System.Data;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
using System.Text;

using AsyncResponse.Internal;

namespace AsyncResponse.Channels.PostgreSQL;

/// <summary>One stored response envelope row/document as the channel store returns it.</summary>
/// <remarks>
/// <c>EnvelopeJson</c> is the stored envelope, or <c>null</c> for a row the dispatch sweep loaded header-only (one
/// already acknowledged or claimed for recovery — see <see cref="PostgreSqlChannelSql.LoadMessagesAsync"/>); the
/// sweep hydrates the few such rows it still has to offer through
/// <see cref="PostgreSqlChannelSql.LoadMessagesByIdAsync"/> before handing them to a waiter.
/// </remarks>
internal readonly record struct PostgreSqlChannelMessage(
    Guid Id,
    string CorrelationId,
    string? EnvelopeJson,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? AckedAtUtc = null,
    long? AckedSeq = null,
    DateTimeOffset? ExpiresAtUtc = null);

/// <summary>SQL helper for the PostgreSQL channel tables and notification channel.</summary>
internal sealed class PostgreSqlChannelSql
{
    // PostgreSQL rejects a NOTIFY payload of 8000 bytes or more; stay well under it. A correlation
    // id longer than this is sent as an empty payload, which the listener treats as "scan all".
    private const int MaxNotifyPayloadBytes = 7000;

    private readonly NpgsqlDataSource _dataSource;
    private readonly PostgreSqlAsyncResponseChannelOptions _options;
    private readonly ILogger<PostgreSqlChannelSql>? _logger;
    private readonly FirstUseGate _ensureGate = new();
    private readonly PostgreSqlDdlGuard _ddl;
    private readonly PostgreSqlFormerPrimary _formerPrimary;
    private readonly string _planForTheseValues;
    private readonly Throttle _notifyWarnings = new(TimeSpan.FromMinutes(1));
    private bool _created;
    private readonly long _schemaLockKey;
    private readonly long _tableLockKey;
    private long _lastRecoveryPruneTicks;
    private long _lastMessagePruneTicks;
    private long _lastSubscriberPruneTicks;

    public PostgreSqlChannelSql(
        NpgsqlDataSource dataSource,
        Microsoft.Extensions.Options.IOptions<PostgreSqlAsyncResponseChannelOptions> options,
        ILogger<PostgreSqlChannelSql>? logger = null)
    {
        // Told nothing, a multi-host data source connects to any host, the first one first. After a
        // failover that is a standby, on which every write of the channel fails.
        _dataSource = dataSource is NpgsqlMultiHostDataSource hosts
            ? hosts.WithTargetSession(TargetSessionAttributes.Primary)
            : dataSource;
        _formerPrimary = new PostgreSqlFormerPrimary(_dataSource);
        // PostgreSQL keeps a plan only for a statement that the driver has prepared, which it does by itself where the
        // application's connection string says so. Elsewhere every execution is planned for its values anyway.
        _planForTheseValues = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString).MaxAutoPrepare > 0
            ? PostgreSqlPlans.PlanForTheseValues
            : string.Empty;
        _options = options.Value;
        _logger = logger;
        _options.Validate();

        Schema = Quote(_options.SchemaName);
        RecoveryTable = $"{Schema}.{Quote(_options.RecoveryStateTable)}";
        MessageTable = $"{Schema}.{Quote(_options.MessageTable)}";
        SubscriberTable = $"{Schema}.{Quote(_options.SubscriberTable)}";
        AckSequenceName = SequenceName(_options.MessageTable);
        AckSequence = $"{Schema}.{Quote(AckSequenceName)}";
        _schemaLockKey = SchemaAdvisoryLockKey(_options.SchemaName);
        _tableLockKey = PostgreSqlDdlGuard.TableLockKey(_options.SchemaName, _options.MessageTable);
        _ddl = new PostgreSqlDdlGuard("channel", $"the channel tables in '{_options.SchemaName}'", "docs/postgresql.md", logger);
    }

    public string Schema { get; }
    public string RecoveryTable { get; }
    public string MessageTable { get; }
    public string SubscriberTable { get; }

    /// <summary>
    /// Qualified name of the monotonic ack sequence. Delivery claims and subscription
    /// registrations draw from this ONE sequence, giving <c>acked_seq</c> and a subscription's
    /// start position a total order no pair of same-tick timestamps has.
    /// </summary>
    public string AckSequence { get; }

    /// <summary>Unquoted sequence identifier, for catalog queries.</summary>
    public string AckSequenceName { get; }
    public string NotificationChannel => _options.NotificationChannel;

    /// <summary>The clock of the startup-DDL retry-after window (test seam; see <see cref="PostgreSqlDdlGuard.RetryAfter"/>).</summary>
    internal TimeProvider Clock
    {
        get => _ddl.Clock;
        set => _ddl.Clock = value;
    }

    /// <summary>
    /// Does the first use's work once: creates what the schema lacks, or checks one that is managed by hand.
    /// Whoever comes meanwhile waits for the same attempt and shares its failure (see <see cref="FirstUseGate"/>).
    /// </summary>
    public async Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
    {
        if (_created)
            return;

        if (!_options.AutoCreateSchema)
        {
            // A schema that is managed by hand is checked instead. Without that, one that lacks a table, a
            // column or the sequence fails in the middle of some operation with PostgreSQL's own "does not
            // exist"; the check names what is missing and the statements that add it.
            await _ensureGate.RunAsync(
                () => _created,
                token => OnConnectionAsync(connection => ValidateManagedSchemaAsync(connection, token), token),
                cancellationToken).ConfigureAwait(false);
            return;
        }

        ThrowIfDdlBackingOff();
        await _ensureGate.RunAsync(
            () => _created,
            token =>
            {
                // Again under the gate: a caller that came here just as another attempt failed, and
                // latched the retry-after window, fails as well instead of starting the next one.
                ThrowIfDdlBackingOff();
                return OnConnectionAsync(connection => EnsureCreatedCoreAsync(connection, token), token);
            },
            cancellationToken).ConfigureAwait(false);
    }

    private async Task EnsureCreatedCoreAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        // The ordinary start: nothing is missing, and the catalog alone says so. The script below
        // would find nothing to do either, but only once it had the lock every starting host
        // queues for, and only for a role that may create: PostgreSQL asks for that right before
        // it looks whether IF NOT EXISTS finds the object there.
        var found = await ReadObjectsAsync(connection, cancellationToken).ConfigureAwait(false);
        if (found.IsComplete && (await ReadTableWorkAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false)).Length == 0)
        {
            await VerifyRelationsAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false);
            _created = true;
            return;
        }

        // Alters and builds only what the catalog shows missing. ALTER TABLE … ADD COLUMN IF NOT EXISTS
        // takes its ACCESS EXCLUSIVE lock, and CREATE INDEX IF NOT EXISTS its SHARE lock, BEFORE it
        // finds the object there. While such a statement waits behind another holder (pg_dump, an
        // idle-in-transaction reader, an anti-wraparound vacuum), every later statement on the table,
        // from every host, queues behind it. So every DDL transaction also bounds its lock waits, the
        // advisory key's first, with a lock_timeout (see PostgreSqlDdlGuard).
        try
        {
            // 1. The schema-shared DDL, under the schema's advisory key (shared with the
            //    transport and durable-flow stores): creates only, none of which locks a table
            //    that already exists. Serializes creation across processes — CREATE ... IF NOT
            //    EXISTS is not atomic against a concurrent create of the same object: two
            //    instances starting together both pass the existence check and collide on the
            //    system catalog ("duplicate key ... pg_type_typname_nsp_index").
            await using (var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _schemaLockKey, cancellationToken).ConfigureAwait(false))
            {
                var createSchema = await PostgreSqlDdlGuard.SchemaExistsAsync(connection, transaction, _options.SchemaName, cancellationToken).ConfigureAwait(false)
                    ? string.Empty
                    : $"CREATE SCHEMA IF NOT EXISTS {Schema};";
                await using (var command = connection.CreateCommand())
                {
                    command.Transaction = transaction;
                    command.CommandText =
                        $"""
                        {createSchema}
                        CREATE TABLE IF NOT EXISTS {RecoveryTable} (
                            correlation_id text NOT NULL,
                            registration_id uuid NOT NULL,
                            state_json text NOT NULL,
                            expires_at timestamptz NOT NULL,
                            registered_at timestamptz NOT NULL DEFAULT now(),
                            PRIMARY KEY (correlation_id, registration_id)
                        );

                        CREATE TABLE IF NOT EXISTS {MessageTable} (
                            id uuid PRIMARY KEY,
                            correlation_id text NOT NULL,
                            envelope_json text NOT NULL,
                            created_at timestamptz NOT NULL DEFAULT now(),
                            expires_at timestamptz NOT NULL,
                            acked_at timestamptz NULL,
                            acked_seq bigint NULL,
                            recovery_claimed boolean NOT NULL DEFAULT false
                        );
                        CREATE SEQUENCE IF NOT EXISTS {AckSequence} AS bigint;

                        CREATE TABLE IF NOT EXISTS {SubscriberTable} (
                            correlation_id text NOT NULL,
                            registration_id uuid NOT NULL,
                            instance_id text NOT NULL,
                            expires_at timestamptz NOT NULL,
                            PRIMARY KEY (correlation_id, registration_id)
                        );
                        """;
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                var work = await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                if (work.Length == 0)
                {
                    await VerifyRelationsAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    _created = true;
                    return;
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            // 2. The table work — columns an older build's table lacks, the one-time jsonb
            //    rewrite, index builds on existing tables — in a transaction of its own under a
            //    key scoped to this channel's tables: a rewrite held for up to an hour under the
            //    schema-wide key would stop every host starting meanwhile from initializing ANY
            //    AsyncResponse store on the schema. Re-read under the key: another host may have
            //    done the work while this one waited for it.
            await using (var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _tableLockKey, cancellationToken).ConfigureAwait(false))
            {
                var work = await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                if (work.Length > 0)
                    await _ddl.ExecuteLongRunningAsync(work, connection, transaction, cancellationToken).ConfigureAwait(false);

                // Options-level ValidateNamePlan keeps THIS component's names distinct, but the
                // channel can share a schema with the transport and durable-flow stores (and
                // unrelated objects), whose derived names it cannot see — and IF NOT EXISTS also
                // accepts a same-name index with the WRONG definition. Verify against the
                // catalog, in the DDL transaction, that every relation actually IS what the DDL
                // intended, definitions included.
                await VerifyRelationsAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                _created = true;
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.WrongObjectType or PostgresErrorCodes.UndefinedColumn)
        {
            // E.g. CREATE INDEX ... ON a name that is really another component's index:
            // IF NOT EXISTS skipped the table create, and the dependent statement then hits
            // the wrong relation kind — surface the namespace collision instead of the raw
            // "cannot open relation".
            throw new InvalidOperationException(PostgreSqlRelationVerifier.DdlCollisionMessage("channel", _options.SchemaName), ex);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.InsufficientPrivilege)
        {
            // PostgreSQL names only the first right it missed ("permission denied for schema …").
            throw new InvalidOperationException(
                found.AbsentTables.Count > 0
                    ? $"The PostgreSQL channel tables {string.Join(", ", found.AbsentTables)} do not exist, and this role may not create them. " +
                      "Run the script in docs/postgresql.md, section 'Creating the channel tables yourself', or give the role the rights a first " +
                      "start needs (section 'Rights of the runtime role')."
                    : $"The PostgreSQL channel schema '{_options.SchemaName}' lacks columns, indexes or the sequence this version needs, and this role " +
                      "may not add them. Run the statements in docs/postgresql.md, section 'Upgrading a manually managed schema', or give the role the " +
                      "rights an upgrade needs (section 'Rights of the runtime role').",
                ex);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.LockNotAvailable)
        {
            // A lock wait lost anywhere in the DDL — the advisory key's included — latches the
            // retry-after window (a failed table-work step latched it already).
            _ddl.BackOff(ex);
            throw;
        }
    }

    /// <summary>
    /// Refuses the operation while the startup DDL's retry-after window is open. Marked as an outage of
    /// the channel (see <see cref="ChannelOutage"/>): this host can reach none of its tables until the
    /// window ends, whatever the DDL failed on, and that is no fault of the response being published.
    /// </summary>
    private void ThrowIfDdlBackingOff()
    {
        try
        {
            _ddl.ThrowIfBackingOff();
        }
        catch (InvalidOperationException ex) when (ChannelOutage.Mark(ex))
        {
            throw;
        }
    }

    /// <summary>What the catalog has of the objects the first statement of every operation needs.</summary>
    private readonly record struct FoundObjects(bool HasAckedSeq, bool HasAckSequence, IReadOnlyList<string> AbsentTables)
    {
        public bool IsComplete => HasAckedSeq && HasAckSequence && AbsentTables.Count == 0;
    }

    /// <summary>
    /// Looks the channel's tables, the <c>acked_seq</c> column and the ack sequence up, without a lock.
    /// In <c>pg_catalog</c>, like the verification: <c>information_schema</c> shows a role only the
    /// columns it has a right on, so a forgotten GRANT would look like a missing column.
    /// </summary>
    private async Task<FoundObjects> ReadObjectsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        // relkind = 'S' precisely: to_regclass matches ANY relation, so a table that has the sequence's
        // name would pass this check and fail at the first nextval instead.
        command.CommandText =
            """
            SELECT
              EXISTS (SELECT 1 FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = @schema AND c.relname = @table AND a.attname = 'acked_seq' AND a.attnum > 0 AND NOT a.attisdropped),
              EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = @schema AND c.relname = @sequence AND c.relkind = 'S'),
              EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = @schema AND c.relname = @recovery),
              EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = @schema AND c.relname = @table),
              EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = @schema AND c.relname = @subscribers);
            """;
        command.Parameters.AddWithValue("schema", _options.SchemaName);
        command.Parameters.AddWithValue("table", _options.MessageTable);
        command.Parameters.AddWithValue("sequence", AckSequenceName);
        command.Parameters.AddWithValue("recovery", _options.RecoveryStateTable);
        command.Parameters.AddWithValue("subscribers", _options.SubscriberTable);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        var absentTables = new List<string>();
        if (!reader.GetBoolean(2))
            absentTables.Add(RecoveryTable);
        if (!reader.GetBoolean(3))
            absentTables.Add(MessageTable);
        if (!reader.GetBoolean(4))
            absentTables.Add(SubscriberTable);
        return new FoundObjects(reader.GetBoolean(0), reader.GetBoolean(1), absentTables);
    }

    /// <summary>
    /// The table work the auto-create DDL still owes, as one script (empty when there is none): the two
    /// message-table columns an older build's table lacks, the one-time jsonb → text conversion of the
    /// two document columns, and the indexes that do not exist yet. Each is included only when the
    /// catalog shows it missing: the statements take their table lock before any IF NOT EXISTS check,
    /// so a script with all of them would lock every table on every process start.
    /// </summary>
    /// <remarks>
    /// jsonb REJECTS the \u0000 escape that System.Text.Json emits for U+0000 (SQLSTATE 22P05). In a
    /// jsonb column, a payload, exception message, propagated context value or callback argument with a
    /// NUL in it could not be published, on PostgreSQL alone of all channels. Nothing here ever queries
    /// INSIDE the document (both columns are read back with ::text), so text costs nothing and accepts
    /// the whole contract.
    /// </remarks>
    private async Task<string> ReadTableWorkAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        bool hasRecoveryClaimed, hasAckedSeq, envelopeJsonb, stateJsonb;
        await using (var command = connection.CreateCommand())
        {
            command.Transaction = transaction;
            // Not information_schema.columns, which hides what the role has no right on (see ReadObjectsAsync).
            command.CommandText =
                """
                WITH channel_columns AS (
                    SELECT c.relname AS table_name, a.attname AS column_name, format_type(a.atttypid, NULL) AS data_type
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema AND c.relname IN (@messages, @recovery) AND a.attnum > 0 AND NOT a.attisdropped
                )
                SELECT
                  EXISTS (SELECT 1 FROM channel_columns WHERE table_name = @messages AND column_name = 'recovery_claimed'),
                  EXISTS (SELECT 1 FROM channel_columns WHERE table_name = @messages AND column_name = 'acked_seq'),
                  EXISTS (SELECT 1 FROM channel_columns WHERE table_name = @messages AND column_name = 'envelope_json' AND data_type = 'jsonb'),
                  EXISTS (SELECT 1 FROM channel_columns WHERE table_name = @recovery AND column_name = 'state_json' AND data_type = 'jsonb');
                """;
            command.Parameters.AddWithValue("schema", _options.SchemaName);
            command.Parameters.AddWithValue("messages", _options.MessageTable);
            command.Parameters.AddWithValue("recovery", _options.RecoveryStateTable);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            hasRecoveryClaimed = reader.GetBoolean(0);
            hasAckedSeq = reader.GetBoolean(1);
            envelopeJsonb = reader.GetBoolean(2);
            stateJsonb = reader.GetBoolean(3);
        }

        var work = new StringBuilder();
        if (!hasRecoveryClaimed)
            work.Append($"ALTER TABLE {MessageTable} ADD COLUMN IF NOT EXISTS recovery_claimed boolean NOT NULL DEFAULT false;\n");
        if (!hasAckedSeq)
            work.Append($"ALTER TABLE {MessageTable} ADD COLUMN IF NOT EXISTS acked_seq bigint NULL;\n");
        if (envelopeJsonb)
            work.Append($"ALTER TABLE {MessageTable} ALTER COLUMN envelope_json TYPE text USING envelope_json::text;\n");
        if (stateJsonb)
            work.Append($"ALTER TABLE {RecoveryTable} ALTER COLUMN state_json TYPE text USING state_json::text;\n");

        foreach (var (index, table, keys) in Indexes())
        {
            if (await PostgreSqlDdlGuard.GetIndexStateAsync(connection, transaction, _options.SchemaName, index, cancellationToken).ConfigureAwait(false)
                is PostgreSqlDdlGuard.IndexState.Absent)
            {
                work.Append($"CREATE INDEX IF NOT EXISTS {Quote(index)} ON {Schema}.{Quote(table)} ({keys});\n");
            }
        }

        return work.ToString();
    }

    /// <summary>The channel's indexes: name, owning table, key columns.</summary>
    private (string Index, string Table, string Keys)[] Indexes() =>
    [
        (IndexName(_options.RecoveryStateTable, "expires"), _options.RecoveryStateTable, "expires_at"),
        (IndexName(_options.MessageTable, "correlation_created"), _options.MessageTable, "correlation_id, created_at"),
        (IndexName(_options.MessageTable, "expires"), _options.MessageTable, "expires_at"),
        (IndexName(_options.SubscriberTable, "expires"), _options.SubscriberTable, "expires_at"),
    ];

    private Task VerifyRelationsAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
        => PostgreSqlRelationVerifier.VerifyAsync(
            connection,
            transaction,
            _options.SchemaName,
            "channel",
            [
                new(_options.RecoveryStateTable, 'r', Columns:
                    [
                        new("correlation_id", "text", Nullable: false, RequiresDeterministicCollation: true),
                        new("registration_id", "uuid", Nullable: false, RequiresDeterministicCollation: true),
                        new("state_json", "text", Nullable: false),
                        new("expires_at", "timestamp with time zone", Nullable: false),
                        // No default required: the one insert into this table names the column.
                        new("registered_at", "timestamp with time zone", Nullable: false),
                    ], PrimaryKey: ["correlation_id", "registration_id"]),
                new(_options.MessageTable, 'r', Columns:
                    [
                        new("id", "uuid", Nullable: false),
                        new("correlation_id", "text", Nullable: false, RequiresDeterministicCollation: true),
                        new("envelope_json", "text", Nullable: false),
                        // This version's insert names created_at, but an instance of an older
                        // version sharing the table during a rolling upgrade relies on the default.
                        new("created_at", "timestamp with time zone", Nullable: false, DefaultExpression: "now()"),
                        new("expires_at", "timestamp with time zone", Nullable: false),
                        new("acked_at", "timestamp with time zone", Nullable: true),
                        new("acked_seq", "bigint", Nullable: true),
                        new("recovery_claimed", "boolean", Nullable: false, DefaultExpression: "false"),
                    ], PrimaryKey: ["id"]),
                new(_options.SubscriberTable, 'r', Columns:
                    [
                        new("correlation_id", "text", Nullable: false, RequiresDeterministicCollation: true),
                        new("registration_id", "uuid", Nullable: false, RequiresDeterministicCollation: true),
                        new("instance_id", "text", Nullable: false),
                        new("expires_at", "timestamp with time zone", Nullable: false),
                    ], PrimaryKey: ["correlation_id", "registration_id"]),
                new(AckSequenceName, 'S'),
                new(IndexName(_options.RecoveryStateTable, "expires"), 'i', _options.RecoveryStateTable, ["expires_at"]),
                new(IndexName(_options.MessageTable, "correlation_created"), 'i', _options.MessageTable, ["correlation_id", "created_at"]),
                new(IndexName(_options.MessageTable, "expires"), 'i', _options.MessageTable, ["expires_at"]),
                new(IndexName(_options.SubscriberTable, "expires"), 'i', _options.SubscriberTable, ["expires_at"]),
            ],
            cancellationToken);


    private async Task ValidateManagedSchemaAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var found = await ReadObjectsAsync(connection, cancellationToken).ConfigureAwait(false);
        // Before the upgrade message below: the schema was not created yet (or only in part),
        // and that message's ALTER TABLE cannot run on a table that does not exist.
        if (found.AbsentTables.Count > 0)
        {
            throw new InvalidOperationException(
                "The PostgreSQL channel schema is managed manually (AutoCreateSchema = false), but these channel tables do not exist: " +
                $"{string.Join(", ", found.AbsentTables)}. Create the channel's tables, sequence and indexes with the script in " +
                "docs/postgresql.md, section 'Creating the channel tables yourself'. The next channel operation checks again.");
        }

        if (!found.IsComplete)
        {
            var (hasColumn, hasSequence) = (found.HasAckedSeq, found.HasAckSequence);
            throw new InvalidOperationException(
                $"The PostgreSQL channel schema is managed manually (AutoCreateSchema = false) but is missing " +
                $"objects this version requires: " +
                $"{(hasColumn ? "" : $"column {MessageTable}.acked_seq")}{(!hasColumn && !hasSequence ? " and " : "")}{(hasSequence ? "" : $"sequence {AckSequence}")}. " +
                $"Apply the migration and restart: " +
                $"ALTER TABLE {MessageTable} ADD COLUMN IF NOT EXISTS acked_seq bigint NULL; " +
                $"CREATE SEQUENCE IF NOT EXISTS {AckSequence} AS bigint; " +
                "See docs/postgresql.md, section 'Upgrading a manually managed schema'.");
        }

        // Full relation verification on the managed path too, as in the transport and the flow stores:
        // a hand-made table with the wrong shape (a nondeterministic correlation_id collation above
        // all) would otherwise pass startup here and misroute silently at run time.
        await VerifyRelationsAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false);

        _created = true;
    }

    public async Task SaveRecoveryStateAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastRecoveryPruneTicks))
            await PruneExpiredRecoveryAsync(cancellationToken).ConfigureAwait(false);

        await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    INSERT INTO {RecoveryTable} (correlation_id, registration_id, state_json, expires_at, registered_at)
                    VALUES (@correlation_id, @registration_id, @state_json, now() + @ttl, now())
                    ON CONFLICT (correlation_id, registration_id)
                    DO UPDATE SET state_json = EXCLUDED.state_json,
                                  expires_at = EXCLUDED.expires_at,
                                  registered_at = EXCLUDED.registered_at;
                    """;
                command.Parameters.AddWithValue("correlation_id", correlationId);
                command.Parameters.AddWithValue("registration_id", state.RegistrationId);
                command.Parameters.Add("state_json", NpgsqlDbType.Text).Value = AsyncResponseJson.Serialize(state);
                command.Parameters.AddWithValue("ttl", ttl);
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<string>> LoadRecoveryStatesAsync(string correlationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastRecoveryPruneTicks))
            await PruneExpiredRecoveryAsync(cancellationToken).ConfigureAwait(false);

        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(
                    connection,
                    $"""
                    SELECT state_json::text
                    FROM {RecoveryTable}
                    WHERE correlation_id = @correlation_id AND {HasNotExpired}
                    ORDER BY registered_at;
                    {PostgreSqlFormerPrimary.IsReadOnlySql}
                    """);
                command.Parameters.AddWithValue("correlation_id", correlationId);

                var states = new List<string>();
                await using var reader = await ReadAsync(command, cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    states.Add(reader.GetString(0));

                // Also when there are some: a wait that registered last may be the one that is missing.
                await EnsureThePrimaryAnsweredAsync(reader, "Which waits are registered", cancellationToken).ConfigureAwait(false);
                return states;
            },
            cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> DeleteRecoveryStateAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
        => DeleteRowAsync(RecoveryTable, correlationId, registrationId, cancellationToken);

    /// <summary>
    /// Deletes the row of one wait from <paramref name="table"/> and says whether it was there. Nobody repeats such a
    /// delete, and a registration that stays is reported as stuck until it expires, seven days later by default. So
    /// one that a former primary has refused is run once more here: the pool is empty by then, and the next connection
    /// leads to where the server's name does. PostgreSQL refuses the statement as such, whether or not the row is
    /// there, so a "no" always comes from a server that takes writes.
    /// </summary>
    private async Task<bool> DeleteRowAsync(string table, string correlationId, Guid registrationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await DeleteAsync().ConfigureAwait(false);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.ReadOnlySqlTransaction)
        {
            return await DeleteAsync().ConfigureAwait(false);
        }

        Task<bool> DeleteAsync()
            => OnConnectionAsync(
                async connection =>
                {
                    await using var command = LookUp(connection, $"DELETE FROM {table} WHERE correlation_id = @correlation_id AND registration_id = @registration_id;");
                    command.Parameters.AddWithValue("correlation_id", correlationId);
                    command.Parameters.AddWithValue("registration_id", registrationId);
                    return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) > 0;
                },
                cancellationToken);
    }

    public async IAsyncEnumerable<string> ScanRecoveryStateJsonAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await PruneExpiredRecoveryAsync(cancellationToken).ConfigureAwait(false);

        // Not in OnConnectionAsync, which an iterator cannot use. A former primary refuses no read; the
        // prune in front of this one is a write and has left it.
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"""
            SELECT state_json::text
            FROM {RecoveryTable}
            WHERE expires_at > now()
            ORDER BY registered_at;
            """;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            yield return reader.GetString(0);
    }

    /// <summary>
    /// Inserts a response envelope row and notifies listeners. The caller supplies the message id so
    /// the insert is idempotent under retry (<c>ON CONFLICT DO NOTHING</c>); the NOTIFY still fires so
    /// a retried publish never strands an active waiter. Returns the same-process fast-path message
    /// with the row's server-stamped <c>created_at</c> and, on a duplicate, the ORIGINAL row's
    /// settlement columns, so the fast path compares against subscription watermarks exactly as the
    /// sweep does. With a null <c>acked_at</c> in their place, a waiter that registered after the ack
    /// would be given the consumed response again.
    /// </summary>
    public Task<PostgreSqlChannelMessage> InsertMessageAsync(Guid id, string correlationId, string envelopeJson, TimeSpan retention, CancellationToken cancellationToken)
        => AsyncResponseRetry.ExecuteAsync(
            token => InsertMessageOnceAsync(id, correlationId, envelopeJson, retention, token),
            IsTransient,
            _options.PublishMaxAttempts,
            _options.PublishRetryBaseDelay,
            _options.PublishRetryMaxDelay,
            cancellationToken);

    private async Task<PostgreSqlChannelMessage> InsertMessageOnceAsync(Guid id, string correlationId, string envelopeJson, TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastMessagePruneTicks))
            await PruneExpiredMessagesAsync(cancellationToken).ConfigureAwait(false);

        return await OnConnectionAsync(
            async connection =>
            {
                var (createdAt, refused) = await InsertAndNotifyAsync(connection, id, correlationId, envelopeJson, retention, cancellationToken).ConfigureAwait(false);
                if (createdAt is { } stamped && refused is null)
                    return new PostgreSqlChannelMessage(id, correlationId, envelopeJson, stamped, ExpiresAtUtc: stamped + retention);

                // Something was refused, and only the row says whether that was the insert. Or a
                // duplicate: a publish retry, or a CONCURRENT idempotent publish (ON CONFLICT detects
                // the other transaction's row against latest data, while a same-statement subquery
                // would read under this statement's older snapshot). A fresh statement gets a fresh
                // read-committed snapshot and resolves both deterministically, and it reads the
                // original row's settlement columns for the fast-path watermark.
                await using var lookup = LookUp(connection, $"SELECT created_at, acked_at, acked_seq FROM {MessageTable} WHERE id = @id;");
                lookup.Parameters.AddWithValue("id", id);
                await using var existing = await ReadAsync(lookup, cancellationToken).ConfigureAwait(false);
                if (await existing.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    if (refused is not null)
                        WarnThatNobodyWasNotified(refused);
                    return new PostgreSqlChannelMessage(
                        id,
                        correlationId,
                        envelopeJson,
                        existing.GetFieldValue<DateTimeOffset>(0),
                        existing.IsDBNull(1) ? null : existing.GetFieldValue<DateTimeOffset>(1),
                        existing.IsDBNull(2) ? null : existing.GetInt64(2));
                }

                if (refused is not null)
                    ExceptionDispatchInfo.Throw(refused);

                // Only reachable when the duplicate's original row is genuinely gone (pruned
                // mid-publish): the message is not persisted, and reporting success with a fabricated
                // app-clock timestamp would both lie about persistence and feed a client clock into
                // the server-clock watermark.
                throw new InvalidOperationException(
                    $"PostgreSQL response insert for message {id} found no row after a duplicate: the original no longer exists (pruned). The response is not persisted.");
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Sends the insert and, behind it, the NOTIFY in a transaction of its own, both in one round trip. PostgreSQL
    /// commits the transactions that notify one after the other for the whole server, and each holds up the next until
    /// its commit is on disk: together with the insert, a server whose flush takes 2 ms would store a few hundred
    /// responses per second. A transaction that only notifies has nothing to flush. A notification that is lost in
    /// between is what the sweep is for.
    /// </summary>
    /// <returns>
    /// The fresh row's server-stamped <c>created_at</c>, or <c>null</c> when the insert hit a duplicate. And what the
    /// server refused after that, if anything: the commit of the insert or the NOTIFY, which the driver does not tell apart.
    /// </returns>
    private async Task<(DateTimeOffset? CreatedAt, PostgresException? Refused)> InsertAndNotifyAsync(
        NpgsqlConnection connection,
        Guid id,
        string correlationId,
        string envelopeJson,
        TimeSpan retention,
        CancellationToken cancellationToken)
    {
        await using var batch = connection.CreateBatch();
        batch.EnableErrorBarriers = true;

        // created_at is clock_timestamp(), not the column's now() default: now() is the start
        // of the implicit transaction, which the server opens on the statement's text — before
        // the parameters, the envelope among them, have finished uploading. A large envelope on
        // a slow link would be stamped seconds before it can commit, and become visible BEHIND
        // the sweep cursor of a waiter that has read a later row meanwhile. expires_at counts
        // from the same clock, so the upload does not shorten the retention.
        var insert = new NpgsqlBatchCommand(
            $"""
            WITH inserted AS (
                INSERT INTO {MessageTable} (id, correlation_id, envelope_json, created_at, expires_at)
                VALUES (@id, @correlation_id, @envelope_json, clock_timestamp(), clock_timestamp() + @retention)
                ON CONFLICT (id) DO NOTHING
                RETURNING created_at
            )
            SELECT (SELECT created_at FROM inserted) AS created_at
            """);
        insert.Parameters.AddWithValue("id", id);
        insert.Parameters.AddWithValue("correlation_id", correlationId);
        insert.Parameters.Add("envelope_json", NpgsqlDbType.Text).Value = envelopeJson;
        insert.Parameters.AddWithValue("retention", retention);
        batch.BatchCommands.Add(insert);

        var notify = new NpgsqlBatchCommand("SELECT pg_notify(@channel, @payload)");
        notify.Parameters.AddWithValue("channel", NotificationChannel);
        notify.Parameters.AddWithValue("payload", NotifyPayload(correlationId));
        batch.BatchCommands.Add(notify);

        DateTimeOffset? createdAt = null;
        var (answered, committed) = (false, false);
        try
        {
            await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            createdAt = reader.IsDBNull(0) ? null : reader.GetFieldValue<DateTimeOffset>(0);
            answered = true;

            // The row comes ahead of its commit, which has succeeded once the answer to the NOTIFY begins. (Not
            // ReadAsync: the driver would leave that answer behind on the connection if the commit fails.)
            await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
            committed = true;
            await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (NpgsqlException ex) when (!committed && ex.InnerException is AggregateException { InnerExceptions: [PostgresException first, ..] })
        {
            // Both were refused, which the driver reports as one failure without a code. The insert's comes first.
            ExceptionDispatchInfo.Throw(first);
        }
        catch (PostgresException ex) when (answered && !committed && connection.State is ConnectionState.Open)
        {
            return (createdAt, ex);
        }
        catch (Exception ex) when (committed)
        {
            // The response is stored, whatever has become of the NOTIFY or of the caller's patience.
            if (ex is PostgresException refused)
                WarnThatNobodyWasNotified(refused);
        }

        return (createdAt, null);
    }

    /// <summary>
    /// Says, once a minute at most, that the server takes responses but no NOTIFY, for instance because a listener that
    /// stands still in a transaction has let the server's queue of notifications fill up.
    /// </summary>
    private void WarnThatNobodyWasNotified(PostgresException refused)
    {
        if (_logger is { } logger && _notifyWarnings.TryPass())
        {
            SafeLog.Try((Logger: logger, Error: refused), static state => state.Logger.LogWarning(
                state.Error,
                "PostgreSQL refused the NOTIFY for a response that it has stored. Waiters in other processes get such responses with their next sweep, " +
                "seconds later, until the server takes notifications again. Further refusals within a minute are not logged."));
        }
    }

    public async Task<IReadOnlyList<PostgreSqlChannelMessage>> LoadMessagesAsync(
        string correlationId,
        DateTimeOffset sinceUtc,
        int batchSize,
        DateTimeOffset? afterCreatedAtUtc,
        Guid? afterId,
        CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                // The envelope travels only for rows that are still open: neither acknowledged nor
                // claimed for recovery. Acknowledged rows are the consumed history that the sweep keeps
                // re-reading (they stay in the result set so a fan-out waiter in ANOTHER process still
                // receives them): with their bodies in it, the cost of a long-lived progress
                // subscription would grow with its whole retained history. A recovery-claimed row never
                // gets an acked_at, so it stays in that re-read for good, although no waiter can be
                // given it any more. The shared sweep fetches the envelope by id for the rare such row
                // a live subscription has not seen.
                //
                // One lower bound on created_at, the later of the wait's start and the cursor. The
                // cursor is a disjunction, from which no index range starts, so with the wait's start
                // alone every poll would read all the rows the id has kept since then to find the new
                // one behind them.
                await using var command = LookUp(
                    connection,
                    $"""
                    SELECT id, correlation_id, CASE WHEN acked_at IS NULL AND NOT recovery_claimed THEN envelope_json::text END, created_at, acked_at, acked_seq, expires_at
                    FROM {MessageTable}
                    WHERE correlation_id = @correlation_id
                      AND created_at >= @since
                      AND {HasNotExpired}
                      {(afterCreatedAtUtc is null ? "" : "AND (created_at > @after_created_at OR (created_at = @after_created_at AND id > @after_id))")}
                    ORDER BY created_at, id
                    LIMIT @limit;
                    """);
                command.Parameters.AddWithValue("correlation_id", correlationId);
                command.Parameters.AddWithValue("since", afterCreatedAtUtc > sinceUtc ? afterCreatedAtUtc.Value : sinceUtc);
                command.Parameters.AddWithValue("limit", batchSize);
                if (afterCreatedAtUtc is not null)
                {
                    command.Parameters.AddWithValue("after_created_at", afterCreatedAtUtc.Value);
                    command.Parameters.AddWithValue("after_id", afterId ?? throw new ArgumentNullException(nameof(afterId)));
                }

                return await ReadMessagesAsync(command, batchSize, cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The full rows (envelope included) for <paramref name="ids"/> under
    /// <paramref name="correlationId"/>, in sweep order — how the dispatch sweep hydrates the
    /// header-only rows (acknowledged or claimed for recovery) it still has to offer to a waiter.
    /// A row pruned between the sweep's page and this read is simply absent.
    /// </summary>
    public async Task<IReadOnlyList<PostgreSqlChannelMessage>> LoadMessagesByIdAsync(
        string correlationId,
        IReadOnlyList<Guid> ids,
        CancellationToken cancellationToken)
    {
        if (ids.Count == 0)
            return [];

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                // By id alone. Asked for the correlation id or for an order as well, the planner may read everything
                // that the correlation id has kept instead of looking the few ids up.
                await using var command = LookUp(
                    connection,
                    $"""
                    SELECT id, correlation_id, envelope_json::text, created_at, acked_at, acked_seq, expires_at
                    FROM {MessageTable}
                    WHERE id = ANY(@ids) AND {HasNotExpired};
                    """);
                command.Parameters.AddWithValue("ids", ids is Guid[] array ? array : [.. ids]);
                var messages = await ReadMessagesAsync(command, ids.Count, cancellationToken).ConfigureAwait(false);
                messages.RemoveAll(message => !string.Equals(message.CorrelationId, correlationId, StringComparison.Ordinal));
                messages.Sort(static (one, other) => (one.CreatedAtUtc, one.Id).CompareTo((other.CreatedAtUtc, other.Id)));
                return messages;
            },
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<List<PostgreSqlChannelMessage>> ReadMessagesAsync(NpgsqlCommand command, int capacity, CancellationToken cancellationToken)
    {
        var messages = new List<PostgreSqlChannelMessage>(capacity);
        await using var reader = await ReadAsync(command, cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            messages.Add(new PostgreSqlChannelMessage(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetFieldValue<DateTimeOffset>(3),
                reader.IsDBNull(4) ? null : reader.GetFieldValue<DateTimeOffset>(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.GetFieldValue<DateTimeOffset>(6)));
        return messages;
    }

    /// <summary>
    /// The first page of each of many correlation ids in one statement, without the envelopes: the rows created after
    /// <c>AfterUtc</c>, in sweep order, at most <paramref name="pageSize"/> of an id. How the dispatch sweep finds the few
    /// waits that have something new (<see cref="LoadMessagesByIdAsync"/> brings the envelopes).
    /// </summary>
    /// <returns>One page per request, in the order of the requests.</returns>
    public async Task<IReadOnlyList<PostgreSqlChannelMessage>?[]> LoadFirstPagesAsync(
        IReadOnlyList<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)> requests,
        int pageSize,
        CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(
                    connection,
                    $"""
                    SELECT asked.n, page.id, page.correlation_id, page.created_at, page.acked_at, page.acked_seq, page.expires_at
                    FROM unnest(@correlation_ids, @afters) WITH ORDINALITY AS asked (correlation_id, after_created_at, n)
                    CROSS JOIN LATERAL (
                        SELECT id, correlation_id, created_at, acked_at, acked_seq, expires_at
                        FROM {MessageTable}
                        WHERE correlation_id = asked.correlation_id
                          AND created_at > asked.after_created_at
                          AND {HasNotExpired}
                        ORDER BY created_at, id
                        LIMIT @limit
                    ) AS page
                    ORDER BY asked.n, page.created_at, page.id;
                    """);
                command.Parameters.AddWithValue("correlation_ids", NpgsqlDbType.Array | NpgsqlDbType.Text, requests.Select(static request => request.CorrelationId).ToArray());
                command.Parameters.AddWithValue("afters", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, requests.Select(static request => request.AfterUtc).ToArray());
                command.Parameters.AddWithValue("limit", pageSize);

                var pages = Enumerable.Range(0, requests.Count).Select(static _ => new List<PostgreSqlChannelMessage>()).ToArray();
                await using var reader = await ReadAsync(command, cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    pages[(int)reader.GetInt64(0) - 1].Add(new PostgreSqlChannelMessage(
                        reader.GetGuid(1),
                        reader.GetString(2),
                        EnvelopeJson: null,
                        reader.GetFieldValue<DateTimeOffset>(3),
                        reader.IsDBNull(4) ? null : reader.GetFieldValue<DateTimeOffset>(4),
                        reader.IsDBNull(5) ? null : reader.GetInt64(5),
                        reader.GetFieldValue<DateTimeOffset>(6)));
                }

                return pages;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Atomically claims a message for live delivery: sets <c>acked_at</c> unless the publisher has
    /// already routed it to the lost-subscriber path (<c>recovery_claimed</c>). Returns <c>false</c>
    /// when recovery owns the message, so a slow-but-live waiter does not deliver a response the
    /// recovery callback already handled. Multiple processes may each win this claim, preserving
    /// cross-process fan-out, because it gates only on <c>recovery_claimed</c>, not on <c>acked_at</c>.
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
        return await OnConnectionAsync(
            async connection =>
            {
                // The sequence is stamped ONLY when this same update transitions acked_at from null
                // (SET expressions read the pre-update row): a row acked by a version without the
                // sequence must stay unsequenced. Back-filling it on a later fan-out re-claim would
                // pair an OLD acked_at with a FRESH sequence value, and a waiter that registered in the
                // original ack's tick would then read the tie as post-registration fan-out — replaying
                // a response its predecessor consumed.
                await using var command = LookUp(
                    connection,
                    $"""
                    UPDATE {MessageTable}
                    SET acked_at = COALESCE(acked_at, now()),
                        acked_seq = CASE WHEN acked_at IS NULL THEN nextval('{AckSequence}') ELSE acked_seq END
                    WHERE id = @id AND NOT recovery_claimed AND {HasNotExpired}
                    RETURNING id;
                    """);
                command.Parameters.AddWithValue("id", messageId);
                onSending?.Invoke();
                return await ReadScalarAsync(command, givenUp).ConfigureAwait(false) is not null;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Atomically claims a message for the lost-subscriber path: sets <c>recovery_claimed</c> only
    /// while no waiter has delivered (<c>acked_at IS NULL</c>). Returns <c>true</c> when recovery wins;
    /// <c>false</c> means a live waiter already took the message, so the publisher must not also fire
    /// the recovery callback. Row-level locking serializes this against <see cref="TryClaimForDeliveryAsync"/>.
    /// </summary>
    public async Task<bool> TryClaimForRecoveryAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(
                    connection,
                    $"""
                    UPDATE {MessageTable}
                    SET recovery_claimed = true
                    WHERE id = @id AND acked_at IS NULL
                    RETURNING id;
                    """);
                command.Parameters.AddWithValue("id", messageId);
                return await ReadScalarAsync(command, cancellationToken).ConfigureAwait(false) is not null;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether the message is still stored, taken or not: tells a claim that matched no row because a
    /// waiter was faster from one whose message is gone.
    /// </summary>
    public async Task<bool> MessageExistsAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(connection, $"SELECT 1 FROM {MessageTable} WHERE id = @id; {PostgreSqlFormerPrimary.IsReadOnlySql}");
                command.Parameters.AddWithValue("id", messageId);
                await using var reader = await ReadAsync(command, cancellationToken).ConfigureAwait(false);
                var exists = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);

                // Also when it is: a former primary keeps rows that never reached the new one.
                await EnsureThePrimaryAnsweredAsync(reader, "Whether a response is still stored", cancellationToken).ConfigureAwait(false);
                return exists;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// One round trip for a subscription's registration watermark: the server's UTC clock (for
    /// the created-at bound) and a fresh position in the monotonic ack sequence (for the exact
    /// acked-history bound — see the watermark in the shared channel base).
    /// </summary>
    public async Task<(DateTimeOffset ServerTimeUtc, long StartSeq)> GetSubscriptionStartAsync(CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText = $"SELECT now(), nextval('{AckSequence}');";
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                return (reader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime(), reader.GetInt64(1));
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Returns the database server's current UTC time, used as a clock-safe delivery watermark.</summary>
    public async Task<DateTimeOffset> GetServerTimeUtcAsync(CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText = "SELECT now();";
                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                return result switch
                {
                    DateTimeOffset dto => dto.ToUniversalTime(),
                    DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
                    _ => DateTimeOffset.UtcNow
                };
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<bool> IsMessageAcknowledgedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(connection, $"SELECT acked_at IS NOT NULL FROM {MessageTable} WHERE id = @id AND {HasNotExpired};");
                command.Parameters.AddWithValue("id", messageId);
                return await ReadScalarAsync(command, cancellationToken).ConfigureAwait(false) is true;
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task UpsertSubscriberAsync(string correlationId, Guid registrationId, string instanceId, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastSubscriberPruneTicks))
            await PruneExpiredSubscribersAsync(cancellationToken).ConfigureAwait(false);

        await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    INSERT INTO {SubscriberTable} (correlation_id, registration_id, instance_id, expires_at)
                    VALUES (@correlation_id, @registration_id, @instance_id, now() + @ttl)
                    ON CONFLICT (correlation_id, registration_id)
                    DO UPDATE SET instance_id = EXCLUDED.instance_id,
                                  expires_at = EXCLUDED.expires_at;
                    """;
                command.Parameters.AddWithValue("correlation_id", correlationId);
                command.Parameters.AddWithValue("registration_id", registrationId);
                command.Parameters.AddWithValue("instance_id", instanceId);
                command.Parameters.AddWithValue("ttl", ttl);
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task HeartbeatSubscribersAsync(
        string instanceId,
        IReadOnlyCollection<(string CorrelationId, Guid RegistrationId)> registrations,
        TimeSpan ttl,
        CancellationToken cancellationToken)
    {
        if (registrations.Count == 0)
            return;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();

                // UPSERT rather than a bare UPDATE: the caller only heartbeats registrations that are live
                // in this process, so a missing row means the pruner deleted it (e.g. after a >timeout
                // stall) — re-creating it here is what brings the waiter back from "permanently invisible".
                var correlationIds = new string[registrations.Count];
                var registrationIds = new Guid[registrations.Count];
                var index = 0;
                foreach (var (correlationId, registrationId) in registrations)
                {
                    correlationIds[index] = correlationId;
                    registrationIds[index] = registrationId;
                    index++;
                }

                command.CommandText =
                    $"""
                    INSERT INTO {SubscriberTable} (correlation_id, registration_id, instance_id, expires_at)
                    SELECT correlation_id, registration_id, @instance_id, now() + @ttl
                    FROM unnest(@correlation_ids, @registration_ids) AS live (correlation_id, registration_id)
                    ON CONFLICT (correlation_id, registration_id)
                    DO UPDATE SET instance_id = EXCLUDED.instance_id,
                                  expires_at = EXCLUDED.expires_at;
                    """;
                command.Parameters.AddWithValue("instance_id", instanceId);
                command.Parameters.AddWithValue("correlation_ids", NpgsqlDbType.Array | NpgsqlDbType.Text, correlationIds);
                command.Parameters.AddWithValue("registration_ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid, registrationIds);
                command.Parameters.AddWithValue("ttl", ttl);
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public Task DeleteSubscriberAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
        => DeleteRowAsync(SubscriberTable, correlationId, registrationId, cancellationToken);

    public async Task<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastSubscriberPruneTicks))
            await PruneExpiredSubscribersAsync(cancellationToken).ConfigureAwait(false);

        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(
                    connection,
                    $"""
                    SELECT count(*)::bigint
                    FROM {SubscriberTable}
                    WHERE correlation_id = @correlation_id AND {HasNotExpired};
                    {PostgreSqlFormerPrimary.IsReadOnlySql}
                    """);
                command.Parameters.AddWithValue("correlation_id", correlationId);
                await using var reader = await ReadAsync(command, cancellationToken).ConfigureAwait(false);
                var count = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? reader.GetInt64(0) : 0L;

                // Somebody who was counted needs no proof: the insert that follows is refused by itself.
                if (count == 0)
                    await EnsureThePrimaryAnsweredAsync(reader, "Whether anybody waits", cancellationToken).ConfigureAwait(false);
                return count;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// LISTENs on the notification channel and invokes <paramref name="onNotification"/> with every
    /// NOTIFY payload until cancellation or a connection failure; <paramref name="onListening"/>
    /// runs once the LISTEN is established and a delivery probe has arrived on it, and
    /// <paramref name="onAnswered"/> whenever the server has shown that it is there: with its answer to
    /// the LISTEN, and with every notification. A connection that is quiet gets that of a probe.
    /// </summary>
    public async Task ExecuteListenAsync(Func<string?, Task> onNotification, CancellationToken cancellationToken, Action? onListening = null, Action? onAnswered = null)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        // Not `await using`: the release below owns disposal, and may finish it after this returns.
        var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var listening = false;
        var probe = new ListenProbe();
        try
        {
            // The probe's own notification is consumed here, never handed on as a wake. Other
            // processes' probes are handed on like any payload and dropped by the channel, which
            // holds no waiter under a probe payload.
            connection.Notification += (_, args) =>
            {
                if (!probe.TryComplete(args.Payload))
                    _ = onNotification(args.Payload);
            };
            await using (var command = connection.CreateCommand())
            {
                command.CommandText = $"LISTEN {Quote(NotificationChannel)};";
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            listening = true;
            onAnswered?.Invoke();

            // A LISTEN that succeeded proves the command ran, not that notifications will arrive on
            // THIS connection: behind a transaction-mode pooler (PgBouncer pool_mode=transaction or
            // statement) the LISTEN ran on a server connection that went straight back to the pool, and
            // nothing published afterwards reaches it. The channel would then trust a push wake that
            // never comes and keep the full-sweep throttle, whose 5 s default equals the publisher's
            // confirmation budget: responses from other processes would go to lost-subscriber recovery
            // under live waiters. Only a notification that arrives here, sent as theirs are, proves
            // delivery.
            await ProbeListenDeliveryAsync(connection, probe, cancellationToken).ConfigureAwait(false);
            onListening?.Invoke();

            // A BOUNDED wait with a probe on every quiet interval. On a half-open socket (a NAT or load
            // balancer silently dropping an idle LISTEN connection; Npgsql's keepalive is off by
            // default) an unbounded WaitAsync blocks forever, while the channel goes on trusting a push
            // wake that will not come. A failed, timed-out or undelivered probe throws into the listen
            // loop's reconnect path. A SELECT 1 is no substitute: it proves the socket, not delivery.
            while (!cancellationToken.IsCancellationRequested)
            {
                if (!await connection.WaitAsync(ListenLivenessInterval, cancellationToken).ConfigureAwait(false))
                    await ProbeListenDeliveryAsync(connection, probe, cancellationToken).ConfigureAwait(false);
                onAnswered?.Invoke();
            }
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex)) // A standby refuses LISTEN like a write.
        {
            throw; // Not reached: LeaveOn returns false.
        }
        finally
        {
            // UNLISTEN before the pool gets it back, bounded so a half-open socket cannot hold
            // disposal (see PostgreSqlListenConnection).
            await PostgreSqlListenConnection.ReleaseAsync(_dataSource, connection, listening, _logger).ConfigureAwait(false);
        }
    }

    /// <summary>How long the LISTEN connection may stay silent before it is probed. Settable only so a test can shorten it.</summary>
    internal TimeSpan ListenLivenessInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a delivery probe — the <c>NOTIFY</c> and the arrival of its notification — may take
    /// before the listen connection is treated as not delivering. Settable only so a test can
    /// shorten it.
    /// </summary>
    internal TimeSpan ListenProbeTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Has a <c>NOTIFY</c> with a fresh payload sent and waits for it on the listen connection. Throws when it does not
    /// arrive within <see cref="ListenProbeTimeout"/>.
    /// <para>
    /// It is sent over another connection of the data source, like the notifications of other processes. Sent over
    /// this one it would prove nothing behind a transaction-mode pooler, which gives the client the server connection of
    /// its last statement back as a rule: the one that has the LISTEN, and that delivers to whoever is linked to it.
    /// </para>
    /// <para>
    /// Where no other connection is to be had within half of the time (an exhausted pool, or one of a single
    /// connection), this one has to do. It still tells a dead connection from one that works, and the next probe tries
    /// again.
    /// </para>
    /// </summary>
    private async Task ProbeListenDeliveryAsync(NpgsqlConnection connection, ListenProbe probe, CancellationToken cancellationToken)
    {
        var startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
        // A literal, not a parameter: NOTIFY is a utility statement. The payload is a fixed
        // prefix and a hex GUID (no quote can occur in it), the channel a validated identifier.
        var notify = $"NOTIFY {Quote(NotificationChannel)}, '{probe.Arm()}';";
        var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var sending = OnConnectionAsync(
            async other =>
            {
                await using var command = other.CreateCommand();
                command.CommandText = notify;
                await command.ExecuteNonQueryAsync(cancellation.Token).ConfigureAwait(false);
            },
            cancellation.Token);
        var sentHere = false;
        try
        {
            while (!probe.Delivered)
            {
                // Listening all the while: notifications of others must not wait for a connection that is not to be had.
                var sent = sentHere || sending.IsCompletedSuccessfully;
                var remaining = (sent ? ListenProbeTimeout : ListenProbeTimeout / 2) - System.Diagnostics.Stopwatch.GetElapsedTime(startedAt);
                if (!ProbeBudgetSpent(remaining) && await connection.WaitAsync(remaining, cancellationToken).ConfigureAwait(false))
                    continue;

                if (probe.Delivered)
                    break;
                if (sent)
                    throw new TimeoutException(
                        $"The PostgreSQL LISTEN connection did not receive the delivery-probe notification on channel '{NotificationChannel}' within {ListenProbeTimeout}: " +
                        "notifications are not reaching it. The channel needs a session-pooled or direct connection for LISTEN — a transaction- or statement-mode pooler " +
                        "(PgBouncer pool_mode=transaction) never delivers them — or the connection is dead. Reconnecting; meanwhile the sweep is the only cross-process wake.");
                if (sending.IsCompletedSuccessfully)
                    continue; // Just now. Its notification has the rest of the time.

                sentHere = true;
                await using var command = connection.CreateCommand();
                command.CommandText = notify;
                command.CommandTimeout = Math.Max(1, (int)Math.Ceiling(ListenProbeTimeout.TotalSeconds));
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _ = EndAsync(); // By itself: the driver may need seconds to give an attempt up.
        }

        async Task EndAsync()
        {
            // Not one whose notification has arrived: its answer is on the way.
            if (!sending.IsCompleted && (sentHere || !probe.Delivered))
                await cancellation.CancelAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await sending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            cancellation.Dispose();
        }
    }

    /// <summary>
    /// Whether the probe's <paramref name="remaining"/> budget is spent. Under a millisecond counts:
    /// Npgsql's <c>WaitAsync(TimeSpan)</c> truncates to whole milliseconds, and a 0 ms timeout means
    /// wait FOREVER, the very wait on a half-open socket that the probe exists to prevent.
    /// </summary>
    internal static bool ProbeBudgetSpent(TimeSpan remaining) => remaining < TimeSpan.FromMilliseconds(1);

    /// <summary>
    /// The pending delivery probe of one listen connection: the payload it waits for and whether
    /// it came back. Completed from Npgsql's notification callback, armed and read by the listen
    /// loop.
    /// </summary>
    private sealed class ListenProbe
    {
        private const string PayloadPrefix = "asyncresponse:listen-probe:";

        // One object per probe, swapped whole: a callback completing an earlier probe can never
        // mark a later one delivered.
        private Pending? _pending;

        public bool Delivered => Volatile.Read(ref _pending)?.Delivered == true;

        public string Arm()
        {
            var pending = new Pending(PayloadPrefix + Guid.NewGuid().ToString("N"));
            Volatile.Write(ref _pending, pending);
            return pending.Payload;
        }

        /// <summary>Whether <paramref name="payload"/> is the pending probe's; completes it if so.</summary>
        public bool TryComplete(string? payload)
        {
            if (Volatile.Read(ref _pending) is not { } pending || !string.Equals(payload, pending.Payload, StringComparison.Ordinal))
                return false;

            pending.Delivered = true;
            return true;
        }

        private sealed class Pending(string payload)
        {
            public string Payload { get; } = payload;
            public volatile bool Delivered;
        }
    }

    // Every prune below is opportunistic housekeeping riding on a publish, a waiter registration, a
    // liveness probe, or a recovery load/scan, and goes through OpportunisticPrune: bounded batches
    // drained under a budget, and every failure logged and swallowed. Awaited bare, a prune that loses
    // a lock wait or a connection would fail the operation it rides on (a waiter that cannot register,
    // a publish that fails), with the interval already used up in ShouldPrune. And one unbounded
    // table-wide DELETE over a large expired backlog would hold the publish for the whole command
    // timeout, roll back, and never shrink the backlog. Reads filter on expires_at, so a skipped prune
    // costs only disk until the next window.
    //
    // Each prunes its whole table, not the caller's correlation id: correlation ids are rarely reused,
    // so that would never reach the rows of a process that crashed with waiters in flight. Those
    // orphans, the registrations with their callback arguments and captured context among them, would
    // stay long after they have expired.

    private Task PruneExpiredRecoveryAsync(CancellationToken cancellationToken)
        => OpportunisticPrune.DrainQuietlyAsync(
            token => PruneExpiredBatchAsync(RecoveryTable, token),
            _logger,
            "PostgreSQL channel recovery-state prune",
            cancellationToken);

    private Task PruneExpiredMessagesAsync(CancellationToken cancellationToken)
        => OpportunisticPrune.DrainQuietlyAsync(
            token => PruneExpiredBatchAsync(MessageTable, token),
            _logger,
            "PostgreSQL channel message prune",
            cancellationToken);

    private Task PruneExpiredSubscribersAsync(CancellationToken cancellationToken)
        => OpportunisticPrune.DrainQuietlyAsync(
            token => PruneExpiredBatchAsync(SubscriberTable, token),
            _logger,
            "PostgreSQL channel subscriber prune",
            cancellationToken);

    private Task<int> PruneExpiredBatchAsync(string table, CancellationToken cancellationToken)
        => OnConnectionAsync(
            async connection =>
            {
                await using var command = LookUp(connection, ExpiredPruneSql(table));
                command.Parameters.AddWithValue("batch_size", (long)OpportunisticPrune.BatchSize);
                return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            },
            cancellationToken);

    /// <summary>
    /// One bounded batch of a table-wide expiry prune for <paramref name="table"/> (the durable-flow
    /// stores' <c>ctid … LIMIT</c> shape, SQL Server channel <c>TOP (1000)</c> parity).
    /// <para>
    /// It locks the rows it picks and leaves out those another session holds. Waiting for one would
    /// keep the publish the prune rides on waiting too, up to the command timeout. And a row renewed
    /// meanwhile stays: before its minor releases of November 2025 PostgreSQL deleted by ctid, after
    /// such a wait, whatever the row had become.
    /// </para>
    /// <para>
    /// The size of the batch is a parameter because PostgreSQL plans a statement without one once and for all, whatever
    /// <see cref="PostgreSqlPlans"/> asks for: there would be no values to plan it for.
    /// </para>
    /// </summary>
    internal static string ExpiredPruneSql(string table)
        => $"DELETE FROM {table} WHERE ctid IN (SELECT ctid FROM {table} WHERE expires_at <= now() LIMIT @batch_size FOR UPDATE SKIP LOCKED);";

    /// <summary>
    /// Runs <paramref name="statement"/> on a connection of its own. Every statement of the store runs here,
    /// because any of them may be the first that a former primary refuses, and the pool goes on handing that
    /// server out until it is emptied (see <see cref="PostgreSqlFormerPrimary"/>).
    /// <para>
    /// What the server has rolled back as a whole is run again, a few times at once: a serialization failure (40001) or
    /// a deadlock (40P01). Nothing of it was applied. Where the role or the database raises
    /// <c>default_transaction_isolation</c>, claims of the same response that meet end that way instead of waiting for
    /// each other, and taken for a claim whose outcome is unknown one would hold its waiter's response back.
    /// </para>
    /// <para>
    /// Nothing else is repeated here: a publish has its own retries, the heartbeat comes back within a second, and the
    /// caller of a registration learns of the failure before anything has been sent. A delete, which nobody else
    /// repeats, has a second attempt of its own (<see cref="DeleteRowAsync"/>).
    /// </para>
    /// </summary>
    private Task<T> OnConnectionAsync<T>(Func<NpgsqlConnection, Task<T>> statement, CancellationToken cancellationToken)
        => AsyncResponseRetry.ExecuteAsync(
            token => OnceOnConnectionAsync(statement, token),
            static failure => failure is PostgresException { SqlState: PostgresErrorCodes.SerializationFailure or PostgresErrorCodes.DeadlockDetected },
            maxAttempts: 8, // A claim loses at most once to each of the others: enough for a response that eight hosts wait for.
            baseDelay: TimeSpan.FromMilliseconds(10),
            maxDelay: TimeSpan.FromMilliseconds(200),
            cancellationToken);

    private async Task<T> OnceOnConnectionAsync<T>(Func<NpgsqlConnection, Task<T>> statement, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await statement(connection).ConfigureAwait(false);
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex))
        {
            throw; // Not reached: LeaveOn returns false.
        }
    }

    private Task OnConnectionAsync(Func<NpgsqlConnection, Task> statement, CancellationToken cancellationToken)
        => OnConnectionAsync(
            async connection =>
            {
                await statement(connection).ConfigureAwait(false);
                return true;
            },
            cancellationToken);

    /// <summary>
    /// "Has not expired", for a statement that finds its rows by their key: written so that the index on the expiry cannot serve
    /// it. A table that has been busy keeps its pages, and analysed in a quiet hour it has hardly a row by the statistics, however
    /// many come afterwards. Every index costs the same then, and by that one the statement would read what is there for all others.
    /// </summary>
    private const string HasNotExpired = "expires_at + interval '0' > now()";

    /// <summary>
    /// A command for a statement that looks rows up: planned for its values and the table as it is (see
    /// <see cref="PostgreSqlPlans"/>). Read with <see cref="ReadAsync"/>. An insert needs none of that, with or without
    /// <c>ON CONFLICT</c>: there is one way to run it.
    /// </summary>
    private NpgsqlCommand LookUp(NpgsqlConnection connection, string sql)
    {
        var command = connection.CreateCommand();
        command.CommandText = _planForTheseValues + sql;
        return command;
    }

    /// <summary>Runs a command of <see cref="LookUp"/> and goes on to the statement's own answer.</summary>
    private async Task<NpgsqlDataReader> ReadAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (_planForTheseValues.Length == 0)
            return reader;

        try
        {
            await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
            return reader;
        }
        catch
        {
            await reader.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// The value a command of <see cref="LookUp"/> answers with, <c>null</c> without a row. Read on to the end: the
    /// row of a write comes ahead of its commit, which can still fail.
    /// </summary>
    private async Task<object?> ReadScalarAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await ReadAsync(command, cancellationToken).ConfigureAwait(false);
        var value = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? reader.GetValue(0) : null;
        while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
        {
        }

        return value;
    }

    /// <summary>
    /// Fails a question that a server without writes has answered (see <see cref="PostgreSqlFormerPrimary.Refuse"/>).
    /// <paramref name="reader"/> is at the answer, and <see cref="PostgreSqlFormerPrimary.IsReadOnlySql"/> was sent
    /// behind it: one transaction, which stays read-only to its end even when the server is promoted meanwhile.
    /// <para>
    /// For questions whose answer ends a publish: a standby may lack the newest rows. The poll for an
    /// acknowledgement and the pages of the dispatch loop are asked again and again, and the claims behind them
    /// are writes, so they take what they get.
    /// </para>
    /// </summary>
    private async Task EnsureThePrimaryAnsweredAsync(NpgsqlDataReader reader, string question, CancellationToken cancellationToken)
    {
        if (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false)
            && await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            && reader.GetBoolean(0))
        {
            throw _formerPrimary.Refuse(question);
        }
    }

    /// <summary>
    /// Opens a connection that never enlists in an ambient <see cref="System.Transactions.Transaction"/>.
    /// <para>
    /// Every channel statement is its own autocommit by design: a delivery claim, a recovery claim, a
    /// subscriber row and a published response must be visible to other processes the moment they run,
    /// and the publish protocol (insert, then wait for another process to claim it) cannot work inside
    /// a transaction that only commits later. The data source is the application's (shared, so its
    /// <c>Enlist</c> setting is not ours to change), and Npgsql enlists a connection opened while a
    /// <see cref="System.Transactions.TransactionScope"/> is current. A response published inside a
    /// unit-of-work scope, or a waiter registered inside one, would then belong to the caller's
    /// transaction: invisible to other processes until commit, so that a live waiter's response is
    /// claimed for recovery by its own publisher, and undone by a rollback after the waiter has been
    /// handed the response. Enlistment happens only when the connection opens, so suppressing the
    /// ambient transaction for the open alone keeps every later command on it out of the transaction.
    /// </para>
    /// <para>
    /// An error of the open itself is marked as an outage of the channel (<see cref="ChannelOutage"/>),
    /// whatever its code: the server was not reached or let nobody in, and the statement behind the
    /// open never ran.
    /// </para>
    /// </summary>
    private async ValueTask<NpgsqlConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await (System.Transactions.Transaction.Current is null
                ? _dataSource.OpenConnectionAsync(cancellationToken)
                : OpenOutsideAmbientTransactionAsync(cancellationToken)).ConfigureAwait(false);
        }
        catch (NpgsqlException ex) when (!cancellationToken.IsCancellationRequested && ChannelOutage.Mark(ex))
        {
            throw;
        }
    }

    private async ValueTask<NpgsqlConnection> OpenOutsideAmbientTransactionAsync(CancellationToken cancellationToken)
    {
        // Async-flow suppression, disposed in this same method: it hides the caller's transaction
        // from the open (whichever thread its continuation lands on) and nothing outside it.
        using var suppress = new System.Transactions.TransactionScope(
            System.Transactions.TransactionScopeOption.Suppress,
            System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
        return await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
    }

    public static void ValidateIdentifier(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new InvalidOperationException($"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{name} must be configured.");
        if (!IsIdentifier(value))
            throw new InvalidOperationException(
                $"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{name} '{value}' must be a simple PostgreSQL identifier (letters, digits, and underscores; not starting with a digit).");
        // PostgreSQL TRUNCATES over-limit identifiers silently (a NOTICE, not an error), so an
        // over-limit configured name would create/address an object under a different name.
        if (value.Length > IdentifierCap)
            throw new InvalidOperationException(
                $"{nameof(PostgreSqlAsyncResponseChannelOptions)}.{name} '{value}' is {value.Length} characters; PostgreSQL identifiers are limited to {IdentifierCap} and longer names are silently truncated.");
    }

    private static bool IsIdentifier(string value)
    {
        if (value.Length == 0 || !(char.IsAsciiLetter(value[0]) || value[0] == '_'))
            return false;

        foreach (var c in value)
        {
            if (!(char.IsAsciiLetterOrDigit(c) || c == '_'))
                return false;
        }

        return true;
    }

    private static string Quote(string identifier) => "\"" + identifier + "\"";

    /// <summary>PostgreSQL's identifier length cap (NAMEDATALEN - 1); longer names are silently truncated server-side.</summary>
    internal const int IdentifierCap = 63;

    // Suffix space is RESERVED before capping in BOTH derived-name helpers (see
    // RelationalNamePlan.DerivedName, the shared implementation). Were the whole "{table}{suffix}"
    // truncated, a maximum-length table name would yield exactly the table's own name. Indexes,
    // sequences and tables share one relation namespace, so CREATE ... IF NOT EXISTS would silently
    // skip the derived object, and the store would run with a missing sequence (runtime failure) or
    // missing indexes (silent full scans).
    private static string IndexName(string table, string suffix)
        => RelationalNamePlan.DerivedName(table, $"_{suffix}_idx", IdentifierCap);

    private static string SequenceName(string table)
        => RelationalNamePlan.DerivedName(table, "_ack_seq", IdentifierCap);

    /// <summary>
    /// The notification channel of a schema whose user has not named one. Notification channels belong to the
    /// database, not to a schema, and no right is needed to listen to one, so the applications of two schemas get
    /// one each: the name of the schema stands behind the name that <c>public</c> has. A schema name that does not
    /// fit is cut, and the hash of the whole name tells it from another one that begins the same way.
    /// <para>
    /// Hosts of different versions share a schema and have to arrive at the same name, so this must not change.
    /// </para>
    /// </summary>
    /// <returns>A new object each time: the options tell the default from a name somebody has set by it.</returns>
    internal static string DefaultNotificationChannel(string? schemaName)
    {
        const string ofPublic = "asyncresponse_channel_notify";
        if (schemaName is null or "public")
            return new string(ofPublic.AsSpan());

        var name = $"{ofPublic}_{schemaName}";
        if (name.Length <= IdentifierCap)
            return name;

        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(schemaName)))[..8].ToLowerInvariant();
        return $"{name[..(IdentifierCap - hash.Length - 1)]}_{hash}";
    }

    /// <summary>
    /// Validates the complete effective object-name plan — configured tables plus every derived
    /// index and sequence name — for pairwise distinctness. Suffix reservation makes one table's
    /// derived names collision-free, but two long tables whose reserved stems truncate identically
    /// still derive the same index name, and a configured table can occupy a derived name outright;
    /// either way <c>CREATE ... IF NOT EXISTS</c> silently skips the object. Comparison is
    /// case-insensitive: the DDL quotes identifiers (case-sensitive to PostgreSQL), but a plan
    /// distinct only by letter case is a misconfiguration magnet and is rejected for parity with
    /// SQL Server's case-insensitive catalogs.
    /// </summary>
    public static void ValidateNamePlan(PostgreSqlAsyncResponseChannelOptions options)
    {
        (string Role, string Name)[] plan =
        [
            ($"{nameof(options.RecoveryStateTable)} table", options.RecoveryStateTable),
            ($"{nameof(options.MessageTable)} table", options.MessageTable),
            ($"{nameof(options.SubscriberTable)} table", options.SubscriberTable),
            ("ack sequence (derived from MessageTable)", SequenceName(options.MessageTable)),
            ("RecoveryStateTable expiry index", IndexName(options.RecoveryStateTable, "expires")),
            ("MessageTable correlation index", IndexName(options.MessageTable, "correlation_created")),
            ("MessageTable expiry index", IndexName(options.MessageTable, "expires")),
            ("SubscriberTable expiry index", IndexName(options.SubscriberTable, "expires")),
        ];
        RelationalNamePlan.RequireDistinct(
            plan,
            nameof(PostgreSqlAsyncResponseChannelOptions),
            ". All tables and the index/sequence names derived from them share one namespace and must be distinct " +
            "(long names reserve suffix space by truncating the table stem, which can make distinct tables derive " +
            "the same name). Shorten or de-overlap the configured table names.");
    }

    /// <summary>NOTIFY payload for a publish: the correlation id, or empty when it is too long to carry.</summary>
    private static string NotifyPayload(string correlationId)
        => Encoding.UTF8.GetByteCount(correlationId) <= MaxNotifyPayloadBytes ? correlationId : string.Empty;

    /// <summary>
    /// The fault classification the shared channel base goes by: the retryable errors of a statement,
    /// and whatever kept this host from its store altogether (marked where that is noticed).
    /// </summary>
    internal static bool IsTransient(Exception exception)
        => PostgreSqlTransientFaults.IsTransient(exception) || ChannelOutage.IsMarked(exception);

    /// <summary>
    /// Stable 64-bit advisory-lock key for serializing schema creation. Uses FNV-1a over a
    /// schema-scoped discriminator: it must be deterministic across processes (so
    /// <see cref="string.GetHashCode()"/>, which is per-process randomized, is unusable) and identical
    /// to the transport store's key for the same schema so both serialize their shared CREATE SCHEMA.
    /// </summary>
    internal static long SchemaAdvisoryLockKey(string schemaName) => PostgreSqlDdlGuard.SchemaLockKey(schemaName);

    /// <summary>
    /// Time-gates opportunistic pruning so the housekeeping DELETE runs at most once per
    /// <see cref="PostgreSqlAsyncResponseChannelOptions.PruneInterval"/> instead of on every operation.
    /// Read queries already filter on <c>expires_at</c>, so throttling pruning never affects correctness.
    /// Monotonic (see <see cref="OpportunisticPrune.ShouldRun"/>): by the wall clock, a backward step
    /// would suspend the housekeeping for the size of the step.
    /// </summary>
    private bool ShouldPrune(ref long lastTicks)
        => OpportunisticPrune.ShouldRun(ref lastTicks, _options.PruneInterval);
}
