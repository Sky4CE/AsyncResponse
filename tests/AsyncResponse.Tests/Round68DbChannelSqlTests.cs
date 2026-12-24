using System.Collections;
using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using SqlServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68, the PostgreSQL and SQL Server channel stores: what a manually managed schema has to
/// provide (and what the store says while it does not), a runtime login that may not read column
/// defaults, a recovery delete under a server-wide NOCOUNT, which rows the sweep's page carries an
/// envelope for, and when PostgreSQL stamps a response. The stores run against scripted wire
/// servers; <c>Round68DbChannelSqlIntegrationTests</c> proves the same against real ones.
/// </summary>
public sealed class Round68DbChannelSqlTests
{
    private const string ClosedPostgres = "Host=localhost;Port=1;Database=unused;Username=unused;Password=unused;Timeout=1;Pooling=false";
    private const string ClosedSqlServer = "Server=localhost,1;Database=unused;User Id=sa;Password=unused;Encrypt=False;Connect Timeout=1";

    private static readonly (string, int)[] PgMessageColumns =
    [
        ("id", PgServer.Uuid), ("correlation_id", PgServer.Text), ("envelope_json", PgServer.Text),
        ("created_at", PgServer.TimestampTz), ("acked_at", PgServer.TimestampTz), ("acked_seq", PgServer.Int8)
    ];

    private static readonly (string, SqlServer.Type)[] SqlMessageColumns =
    [
        ("id", SqlServer.Type.Guid), ("correlation_id", SqlServer.Type.NVarChar), ("envelope_json", SqlServer.Type.NVarCharMax),
        ("created_at", SqlServer.Type.DateTime2), ("acked_at", SqlServer.Type.DateTime2), ("acked_seq", SqlServer.Type.BigInt)
    ];

    public static TheoryData<Type> SqlServerAnchors =>
    [
        typeof(SqlServerAsyncResponseChannelOptions),
        typeof(SqlServerAsyncResponseTransportOptions),
        typeof(SqlServerDurableFlowOptions)
    ];

    // ---------------------------------------------------------------------------------------
    // SQL Server: column defaults
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// SQL Server hides a default's text from a login without VIEW DEFINITION but still says that
    /// the default exists. Before: the hidden text read as "has no default", so a login with just
    /// the data rights the store needs could not run a single operation.
    /// </summary>
    [Theory]
    [MemberData(nameof(SqlServerAnchors))]
    public void SqlServer_ADefaultTheLoginMayNotRead_IsAccepted_WhileAMissingOneIsNot(Type anchor)
    {
        var verifier = new SqlServerVerifier(anchor);
        var expected = verifier.Table("jobs", verifier.Column("created_at", "datetime2(7)", defaultExpression: "(sysutcdatetime())"));

        Assert.Null(verifier.Evaluate(expected, [("jobs", "created_at", verifier.Row("datetime2(7)", hasDefault: true, defaultHidden: true))]));

        // The rest of the column is still checked…
        var wrongType = verifier.Evaluate(expected, [("jobs", "created_at", verifier.Row("datetime2(3)", hasDefault: true, defaultHidden: true))]);
        Assert.Contains("datetime2(3)", wrongType!.Message, StringComparison.Ordinal);
        // …and a column that has no default at all is still refused.
        var missing = verifier.Evaluate(expected, [("jobs", "created_at", verifier.Row("datetime2(7)", hasDefault: false))]);
        Assert.Contains("has no default", missing!.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The one statement that writes the recovery table names <c>registered_at</c>, so a table
    /// created without that column's default works. Before: verification refused it with "Every
    /// insert would fail", which was not true of this column.
    /// </summary>
    [Fact]
    public void SqlServer_ARecoveryTableWithoutTheRegisteredAtDefault_IsAccepted()
    {
        var verifier = new SqlServerVerifier(typeof(SqlServerAsyncResponseChannelOptions));
        var tables = verifier.TablesOf(SqlServerExpectedObjects());

        Assert.Null(verifier.Evaluate(tables, verifier.RowsOf(tables, withoutTheDefaultOf: "registered_at")));

        // Control: the defaults the store does rely on are still required.
        var missing = verifier.Evaluate(tables, verifier.RowsOf(tables, withoutTheDefaultOf: "created_at"));
        Assert.Contains("has no default", missing!.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------
    // A manually managed schema whose tables are not there (yet)
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Before: absent tables were reported as a schema to upgrade, with an ALTER TABLE that cannot
    /// run on a table that does not exist — or, with only some of them absent, as missing "after
    /// schema creation", which this mode never does.
    /// </summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    public async Task PostgreSql_ManualSchema_NamesTheAbsentTables_AndChecksAgain(bool recovery, bool messages, bool subscribers)
    {
        await using var server = new PgServer();
        server.Respond = statement => Task.FromResult(statement.Contains("c.relkind = 'S'")
            ? PgServer.Reply.Rows(
                [("acked_seq", PgServer.Bool), ("ack_sequence", PgServer.Bool), ("recovery", PgServer.Bool), ("messages", PgServer.Bool), ("subscribers", PgServer.Bool)],
                [messages, messages, recovery, messages, subscribers])
            : PgServer.Reply.Rows([("unused", PgServer.Text)]));
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { AutoCreateSchema = false }));

        for (var operation = 1; operation <= 2; operation++)
        {
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => sql.GetSubscriptionStartAsync(CancellationToken.None));

            AssertNamesExactlyTheAbsentTables(failure.Message, "docs/postgresql.md", (sql.RecoveryTable, recovery), (sql.MessageTable, messages), (sql.SubscriberTable, subscribers));
            // Nothing latched: the next operation looks again, so creating the tables is enough.
            Assert.Equal(operation, server.Statements.Count(statement => statement.Contains("c.relkind = 'S'")));
        }
    }

    /// <inheritdoc cref="PostgreSql_ManualSchema_NamesTheAbsentTables_AndChecksAgain"/>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    public async Task SqlServer_ManualSchema_NamesTheAbsentTables_AndChecksAgain(bool recovery, bool messages, bool subscribers)
    {
        static int Flag(bool value) => value ? 1 : 0;
        await using var server = new SqlServer();
        server.Respond = statement => Task.FromResult(statement.Contains("COL_LENGTH")
            ? SqlServer.Reply.Rows(
                [("acked_seq", SqlServer.Type.Int), ("ack_sequence", SqlServer.Type.Int), ("recovery", SqlServer.Type.Int), ("messages", SqlServer.Type.Int), ("subscribers", SqlServer.Type.Int)],
                [Flag(messages), Flag(messages), Flag(recovery), Flag(messages), Flag(subscribers)])
            : SqlServer.Reply.Affected(0));
        var sql = new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString(), AutoCreateSchema = false }));

        for (var operation = 1; operation <= 2; operation++)
        {
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => sql.GetSubscriptionStartAsync(CancellationToken.None));

            AssertNamesExactlyTheAbsentTables(failure.Message, "docs/sqlserver.md", (sql.RecoveryTable, recovery), (sql.MessageTable, messages), (sql.SubscriberTable, subscribers));
            // SQL Server hides an object from a login without rights on it, so that is said too.
            Assert.Contains("no permission", failure.Message, StringComparison.Ordinal);
            Assert.Equal(operation, server.Statements.Count(statement => statement.Contains("COL_LENGTH")));
        }
    }

    private static void AssertNamesExactlyTheAbsentTables(string message, string page, params (string Table, bool Present)[] tables)
    {
        Assert.Contains("do not exist", message, StringComparison.Ordinal);
        Assert.Contains(page, message, StringComparison.Ordinal);
        Assert.Contains("'Creating the channel tables yourself'", message, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER TABLE", message, StringComparison.Ordinal);
        foreach (var (table, present) in tables)
        {
            if (present)
                Assert.DoesNotContain(table, message, StringComparison.Ordinal);
            else
                Assert.Contains(table, message, StringComparison.Ordinal);
        }
    }

    // ---------------------------------------------------------------------------------------
    // The documented scripts
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The script the message above points at creates exactly what the store's own DDL creates:
    /// column by column, the sequence, and every index by name. Before: the page had no such script.
    /// </summary>
    [Fact]
    public async Task PostgreSql_TheDocumentedChannelScript_MatchesTheStoresDdl()
    {
        var options = new PostgreSqlAsyncResponseChannelOptions();
        await using var dataSource = NpgsqlDataSource.Create(ClosedPostgres);
        var store = new PostgreSqlChannelSql(dataSource, Options.Create(options));
        var indexes = ((string Index, string Table, string Keys)[])typeof(PostgreSqlChannelSql)
            .GetMethod("Indexes", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(store, null)!;

        AssertScriptMatches(
            DocumentedChannelScript("postgresql.md"),
            StoreDdl("AsyncResponse.Channels.PostgreSQL", "PostgreSqlChannelSql.cs", "public", options.RecoveryStateTable, options.MessageTable, options.SubscriberTable),
            indexes.Select(index => $"{index.Index} ON {index.Table} ({index.Keys})"));
    }

    /// <inheritdoc cref="PostgreSql_TheDocumentedChannelScript_MatchesTheStoresDdl"/>
    [Fact]
    public void SqlServer_TheDocumentedChannelScript_MatchesTheStoresDdl()
    {
        var options = new SqlServerAsyncResponseChannelOptions();
        var indexes = SqlServerExpectedObjects().Cast<object>()
            .Where(expected => Property(expected, "KeyColumns") is not null)
            .Select(expected => $"{Property(expected, "Name")} ON {Property(expected, "OwningTable")} ({string.Join(", ", (string[])Property(expected, "KeyColumns")!)})");

        AssertScriptMatches(
            DocumentedChannelScript("sqlserver.md"),
            StoreDdl("AsyncResponse.Channels.SqlServer", "SqlServerChannelSql.cs", "dbo", options.RecoveryStateTable, options.MessageTable, options.SubscriberTable),
            indexes);
    }

    private static void AssertScriptMatches(string script, string ddl, IEnumerable<string> indexes)
    {
        const string CreateTable = @"CREATE TABLE (?:IF NOT EXISTS )?\w+\.\w+ \([^;]*\)(?=;)";
        const string CreateSequence = @"CREATE SEQUENCE (?:IF NOT EXISTS )?\w+\.\w+[^;]*(?=;)";
        const string CreateIndex = @"(?<=CREATE INDEX )\w+\s+ON \w+\.\w+ \([^;]*\)(?=;)";

        Assert.Equal(3, Statements(script, CreateTable).Length);
        Assert.Equal(Statements(ddl, CreateTable), Statements(script, CreateTable));
        Assert.Single(Statements(script, CreateSequence));
        Assert.Equal(Statements(ddl, CreateSequence), Statements(script, CreateSequence));
        Assert.Equal(
            indexes.Order(StringComparer.Ordinal),
            Statements(script, CreateIndex).Select(index => Regex.Replace(index, @" ON \w+\.", " ON ")).Order(StringComparer.Ordinal));

        // One spelling per statement: whitespace folded, and without the store's IF NOT EXISTS.
        static string[] Statements(string sql, string pattern)
            => [.. Regex.Matches(sql, pattern)
                .Select(match => Regex.Replace(match.Value.Replace("IF NOT EXISTS ", "", StringComparison.Ordinal), @"\s+", " "))
                .Distinct(StringComparer.Ordinal)
                .Order(StringComparer.Ordinal)];
    }

    /// <summary>The SQL block of a docs page's section "Creating the channel tables yourself".</summary>
    private static string DocumentedChannelScript(string page)
    {
        var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "docs", page));
        var section = text.IndexOf("### Creating the channel tables yourself", StringComparison.Ordinal);
        Assert.True(section >= 0, $"docs/{page} has no section 'Creating the channel tables yourself'.");
        var start = text.IndexOf("```sql", section, StringComparison.Ordinal) + "```sql".Length;
        return text[start..text.IndexOf("```", start, StringComparison.Ordinal)];
    }

    /// <summary>The store's source with the object names it interpolates into its DDL filled in.</summary>
    private static string StoreDdl(string package, string file, string schema, string recovery, string messages, string subscribers)
        => File.ReadAllText(Path.Combine(FindRepoRoot(), "src", "Channels", package, file))
            .Replace("{RecoveryTable}", $"{schema}.{recovery}", StringComparison.Ordinal)
            .Replace("{MessageTable}", $"{schema}.{messages}", StringComparison.Ordinal)
            .Replace("{SubscriberTable}", $"{schema}.{subscribers}", StringComparison.Ordinal)
            .Replace("{AckSequence}", $"{schema}.{messages}_ack_seq", StringComparison.Ordinal);

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
                return directory.FullName;
            directory = directory.Parent!;
        }

        throw new InvalidOperationException("Repository root (AsyncResponse.slnx) not found above the test base directory.");
    }

    // ---------------------------------------------------------------------------------------
    // Statements
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A server whose sessions start with NOCOUNT on (<c>sp_configure 'user options', 512</c>)
    /// tells the driver no row count, so a registration that has been deleted would be reported as not
    /// there. <c>@@ROWCOUNT</c> is not affected by the option, and the delete asks for that.
    /// </summary>
    [Fact]
    public async Task SqlServer_DeletingARecoveryRegistration_IsReportedAsDeleted_UnderAServerWideNoCount()
    {
        await using var server = new SqlServer();
        server.Respond = statement => Task.FromResult(statement.Contains("SELECT @@ROWCOUNT;")
            ? SqlServer.Reply.Rows([("", SqlServer.Type.Int)], [1])
            : SqlServer.Reply.Affected(-1));
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString(), AutoCreateSchema = false })));

        Assert.True(await sql.DeleteRecoveryStateAsync("corr", Guid.NewGuid(), CancellationToken.None));
    }

    /// <summary>
    /// The page the sweep re-reads on every pass carries the envelope of open rows only; the by-id
    /// read carries it for any row, which is how a waiter that has not seen one is still served.
    /// Before: a recovery-claimed row, which never gets an <c>acked_at</c>, shipped its whole
    /// envelope on each of those passes.
    /// </summary>
    [Fact]
    public async Task PostgreSql_TheSweepsPage_CarriesNoEnvelopeForARecoveryClaimedRow()
    {
        await using var server = new PgServer();
        server.Respond = _ => Task.FromResult(PgServer.Reply.Rows(PgMessageColumns));
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { AutoCreateSchema = false })));

        Assert.Empty(await sql.LoadMessagesAsync("corr", DateTimeOffset.UnixEpoch, 16, null, null, CancellationToken.None));
        Assert.Empty(await sql.LoadMessagesByIdAsync("corr", [Guid.NewGuid()], CancellationToken.None));

        Assert.Equal(2, server.Statements.Count);
        Assert.Contains("CASE WHEN acked_at IS NULL AND NOT recovery_claimed THEN envelope_json::text END", server.Statements[0].Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("CASE WHEN", server.Statements[1].Sql, StringComparison.Ordinal);
    }

    /// <inheritdoc cref="PostgreSql_TheSweepsPage_CarriesNoEnvelopeForARecoveryClaimedRow"/>
    [Fact]
    public async Task SqlServer_TheSweepsPage_CarriesNoEnvelopeForARecoveryClaimedRow()
    {
        await using var server = new SqlServer();
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Rows(SqlMessageColumns));
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString(), AutoCreateSchema = false })));

        Assert.Empty(await sql.LoadMessagesAsync("corr", DateTimeOffset.UnixEpoch, 16, null, null, CancellationToken.None));
        Assert.Empty(await sql.LoadMessagesByIdAsync("corr", [Guid.NewGuid()], CancellationToken.None));

        Assert.Equal(2, server.Statements.Count);
        Assert.Contains("CASE WHEN acked_at IS NULL AND recovery_claimed = 0 THEN envelope_json END", server.Statements[0].Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("CASE WHEN", server.Statements[1].Sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// PostgreSQL's <c>now()</c> is the start of the transaction, which for this statement is
    /// before its envelope has finished uploading. Before: the row was stamped with it, so a large
    /// response could become visible behind the cursor of a waiter that had read a later row.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AResponse_IsStampedWhenItsRowIsWritten()
    {
        var stamped = new DateTimeOffset(2026, 9, 1, 12, 0, 0, TimeSpan.Zero);
        await using var server = new PgServer();
        server.Respond = statement => Task.FromResult(statement.Contains("WITH inserted AS")
            ? PgServer.Reply.Rows([("created_at", PgServer.TimestampTz), ("pg_notify", PgServer.Text)], [stamped, null])
            : PgServer.Reply.Command(statement.Sql));
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { AutoCreateSchema = false })));

        var message = await sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", TimeSpan.FromMinutes(5), CancellationToken.None);

        Assert.Equal(stamped, message.CreatedAtUtc);
        var insert = Assert.Single(server.Statements, statement => statement.Contains("WITH inserted AS")).Sql;
        Assert.Contains("envelope_json, created_at, expires_at)", insert, StringComparison.Ordinal);
        // Both from one clock, so the upload does not shorten the retention either.
        Assert.Contains("clock_timestamp(), clock_timestamp() + ", insert, StringComparison.Ordinal);
        Assert.DoesNotContain("now()", insert, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    /// <summary>Marks a store's one-time schema work as done, so the scripted server sees only the statement under test.</summary>
    private static T Created<T>(T store) where T : class
    {
        typeof(T).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);
        return store;
    }

    /// <summary>What the SQL Server channel store expects in the catalog under its default names.</summary>
    private static Array SqlServerExpectedObjects()
        => (Array)typeof(SqlServerChannelSql)
            .GetMethod("ExpectedObjects", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = ClosedSqlServer })), null)!;

    private static object? Property(object target, string name) => target.GetType().GetProperty(name)!.GetValue(target);

    /// <summary>
    /// The column check of the SQL Server verifier copy compiled into one package, reached by
    /// reflection because three assemblies define the type.
    /// </summary>
    private sealed class SqlServerVerifier
    {
        private readonly Type _expectedColumn;
        private readonly Type _expectedObject;
        private readonly Type _actualColumn;
        private readonly object _table;
        private readonly object _comparer;
        private readonly MethodInfo _evaluate;

        public SqlServerVerifier(Type anchor)
        {
            var verifier = anchor.Assembly.GetType("AsyncResponse.Internal.SqlServerRelationVerifier", throwOnError: true)!;
            _expectedColumn = verifier.GetNestedType("ExpectedColumn", BindingFlags.NonPublic)!;
            _expectedObject = verifier.GetNestedType("ExpectedObject", BindingFlags.NonPublic)!;
            _actualColumn = verifier.GetNestedType("ActualColumn", BindingFlags.NonPublic)!;
            _table = Enum.Parse(anchor.Assembly.GetType("AsyncResponse.Internal.SqlServerObjectKind", throwOnError: true)!, "Table");
            _comparer = verifier.GetNestedType("TableColumnComparer", BindingFlags.NonPublic)!.GetField("Instance")!.GetValue(null)!;
            _evaluate = verifier.GetMethod("EvaluateTableColumns", BindingFlags.Static | BindingFlags.NonPublic)!;
        }

        public object Column(string name, string type, string? defaultExpression)
            => Activator.CreateInstance(_expectedColumn, name, type, false, false, defaultExpression)!;

        public Array Table(string name, object column)
            => ArrayOf(_expectedObject, [Activator.CreateInstance(_expectedObject, name, _table, ArrayOf(_expectedColumn, [column]), null, null, null)!]);

        public Array TablesOf(Array expected)
            => ArrayOf(_expectedObject, [.. expected.Cast<object>().Where(item => Property(item, "Kind")!.Equals(_table))]);

        /// <summary>A NOT NULL column as the catalog query returns it.</summary>
        public object Row(string type, bool hasDefault, string definition = "", bool defaultHidden = false, bool nullable = false, string collation = "")
        {
            var row = Activator.CreateInstance(_actualColumn, type, nullable, collation, hasDefault, definition)!;
            // Without the property the row is what the query returned before: a default without a text.
            if (defaultHidden)
                _actualColumn.GetProperty("DefaultHidden")?.SetValue(row, true);
            return row;
        }

        /// <summary>The rows of tables created exactly as expected, except for one column's default.</summary>
        public (string Table, string Column, object Row)[] RowsOf(Array tables, string withoutTheDefaultOf)
        {
            var rows = new List<(string Table, string Column, object Row)>();
            foreach (var table in tables)
            {
                foreach (var column in (Array)Property(table!, "Columns")!)
                {
                    var name = (string)Property(column!, "Name")!;
                    var definition = name == withoutTheDefaultOf ? null : (string?)Property(column!, "DefaultExpression");
                    var binaryCollation = (bool)Property(column!, "RequiresBinaryCollation")!;
                    rows.Add(((string)Property(table!, "Name")!, name, Row(
                        (string)Property(column!, "Type")!,
                        hasDefault: definition is not null,
                        definition: definition ?? "",
                        nullable: (bool)Property(column!, "Nullable")!,
                        collation: binaryCollation ? "Latin1_General_100_BIN2" : "")));
                }
            }

            return [.. rows];
        }

        /// <summary>The verifier's complaint about these rows, or <c>null</c> when it accepts them.</summary>
        public Exception? Evaluate(Array tables, (string Table, string Column, object Row)[] rows)
        {
            var actual = (IDictionary)Activator.CreateInstance(
                typeof(Dictionary<,>).MakeGenericType(typeof((string, string)), _actualColumn),
                _comparer)!;
            foreach (var (table, column, row) in rows)
                actual.Add((table, column), row);

            try
            {
                _evaluate.Invoke(null, ["dbo", "channel", tables, actual]);
                return null;
            }
            catch (TargetInvocationException wrapped)
            {
                return Assert.IsType<InvalidOperationException>(wrapped.InnerException);
            }
        }

        private static Array ArrayOf(Type element, object[] items)
        {
            var array = Array.CreateInstance(element, items.Length);
            for (var i = 0; i < items.Length; i++)
                array.SetValue(items[i], i);
            return array;
        }
    }
}
