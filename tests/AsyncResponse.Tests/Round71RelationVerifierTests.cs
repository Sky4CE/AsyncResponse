using System.Buffers.Binary;
using System.Reflection;
using System.Text;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Npgsql;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using SqlServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The two shared table checks: tables on which a store could never write, or never use its index, are refused at first use by
/// name, and an index that only a clean-up reads through is reported whatever its shape. Every test runs on the copies compiled
/// into the channel, the transport and the flow store, against a scripted catalog that answers what it is asked;
/// <c>Round71DbChannelSqlIntegrationTests</c> asks real ones.
/// </summary>
public sealed class Round71RelationVerifierTests
{
    public static TheoryData<Type> PostgreSqlAnchors =>
        [typeof(PostgreSqlAsyncResponseChannelOptions), typeof(PostgreSqlAsyncResponseTransportOptions), typeof(PostgreSqlDurableFlowOptions)];

    public static TheoryData<Type> SqlServerAnchors =>
        [typeof(SqlServerAsyncResponseChannelOptions), typeof(SqlServerAsyncResponseTransportOptions), typeof(SqlServerDurableFlowOptions)];

    // ---------------------------------------------------------------------------------------
    // PostgreSQL
    // ---------------------------------------------------------------------------------------

    /// <summary>What the check is for: the documented table is fine.</summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_TheDocumentedTable_IsAccepted(Type anchor)
    {
        var (failure, _) = await VerifyAsync(anchor, Jobs());

        Assert.True(failure is null, failure?.ToString());
    }

    /// <summary><c>ON CONFLICT</c> takes no deferrable key, so every insert, registration and heartbeat would end with 55000.</summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_ADeferrablePrimaryKey_IsRefused(Type anchor)
    {
        var catalog = Jobs();
        catalog.Tables["jobs"].IsDeferrable = true;

        var (failure, _) = await VerifyAsync(anchor, catalog);

        Refusal("PostgreSQL", failure, "'s.jobs' has a DEFERRABLE primary key", "55000");
    }

    /// <summary>The server computes the column and takes no other value for it: every insert would end with 428C9.</summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_AColumnTheServerGenerates_IsRefused_UnlessTheStoreDoesNotKnowIt(Type anchor)
    {
        var catalog = Jobs();
        catalog.Tables["jobs"].Columns.Add(new("size", "integer") { IsGenerated = true });
        var (extra, _) = await VerifyAsync(anchor, catalog);
        catalog.Tables["jobs"].Column("expires_at").IsGenerated = true;
        var (failure, _) = await VerifyAsync(anchor, catalog);

        Assert.True(extra is null, extra?.ToString());
        Refusal("PostgreSQL", failure, "'s.jobs.expires_at' is GENERATED ALWAYS", "428C9", "type timestamp with time zone");
    }

    /// <summary>
    /// PostgreSQL uses an index for a comparison only under the same collation, and there is no comparison with the column under
    /// this one's: every lookup would read the whole table.
    /// </summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_AnIndexUnderAnotherCollationThanItsColumn_IsRefused(Type anchor)
    {
        var catalog = Jobs();
        catalog.Indexes["jobs_queue_idx"].Collation = "\"C\"";

        var (failure, _) = await VerifyAsync(anchor, catalog);

        Refusal("PostgreSQL", failure, "'s.jobs_queue_idx'", "over (queue, expires_at)", "found a btree index over (queue COLLATE \"C\", expires_at)");
    }

    /// <summary>An index that begins with an expression serves no lookup by the columns behind it.</summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_AnIndexOverAnExpression_IsRefused(Type anchor)
    {
        var catalog = Jobs();
        catalog.Indexes["jobs_queue_idx"].BeginsWithAnExpression = true;

        var (failure, _) = await VerifyAsync(anchor, catalog);

        Refusal("PostgreSQL", failure, "'s.jobs_queue_idx'", "found a btree index over ((expression), queue, expires_at)");
    }

    /// <summary>
    /// The flow store's index on the expiry serves the clean-up alone. One of the operator's own that has its name, and another
    /// column or a condition besides, is reported and stops no host. An index that turns rows away is a different matter.
    /// </summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_AnIndexForTheCleanUpAlone_IsReported_WhateverItsShape(Type anchor)
    {
        var catalog = Jobs();
        catalog.Indexes["jobs_expires_idx"] = new("jobs", ["expires_at", "id"]) { ServesACleanUpOnly = true };
        var (wider, reportedWider) = await VerifyAsync(anchor, catalog);
        catalog.Indexes["jobs_expires_idx"] = new("jobs", ["expires_at"]) { ServesACleanUpOnly = true, IsPartial = true };
        var (partial, reportedPartial) = await VerifyAsync(anchor, catalog);
        catalog.Indexes["jobs_expires_idx"] = new("jobs", ["expires_at"]) { ServesACleanUpOnly = true };
        var (asExpected, reportedAsExpected) = await VerifyAsync(anchor, catalog);
        catalog.Indexes["jobs_expires_idx"] = new("jobs", ["expires_at"]) { ServesACleanUpOnly = true, IsUnique = true };
        var (unique, _) = await VerifyAsync(anchor, catalog);

        Assert.True(wider is null, wider?.Message);
        Assert.Equal([("jobs_expires_idx", "a btree index over (expires_at, id)")], reportedWider);
        Assert.True(partial is null, partial?.Message);
        Assert.Equal([("jobs_expires_idx", "a partial btree index over (expires_at)")], reportedPartial);
        Assert.True(asExpected is null, asExpected?.Message);
        Assert.Empty(reportedAsExpected);
        Refusal("PostgreSQL", unique, "'s.jobs_expires_idx'", "found a UNIQUE btree index over (expires_at)");
    }

    /// <summary>
    /// <c>NpgsqlSlimDataSourceBuilder</c>, made for native AOT, leaves arrays out. The check is the first to use one, and the
    /// driver's own message does not say what to do.
    /// </summary>
    [Theory]
    [MemberData(nameof(PostgreSqlAnchors))]
    public async Task PostgreSql_ADataSourceWithoutArrays_IsRefusedWithTheWayOut(Type anchor)
    {
        var (without, _) = await VerifyAsync(anchor, Jobs(), arrays: false);
        var (with, _) = await VerifyAsync(anchor, Jobs(), arrays: true);

        Refusal("PostgreSQL", without, "EnableArrays()", "NpgsqlSlimDataSourceBuilder");
        Assert.IsType<InvalidCastException>(without!.InnerException);
        Assert.True(with is null, with?.ToString());
    }

    /// <summary>A table and two indexes, as a store declares them and as they are.</summary>
    private static ScriptedPostgreSqlCatalog Jobs() => new()
    {
        Tables =
        {
            ["jobs"] = new(["id"])
            {
                Columns = { new("id", "uuid"), new("queue", "text") { IsIdentity = true }, new("expires_at", "timestamp with time zone") }
            }
        },
        Indexes = { ["jobs_queue_idx"] = new("jobs", ["queue", "expires_at"]), ["jobs_expires_idx"] = new("jobs", ["expires_at"]) }
    };

    /// <summary>Runs the check of <paramref name="anchor"/>'s package: what it threw, and the indexes of another shape it reported.</summary>
    private static async Task<(Exception? Failure, (string Name, string Found)[] OtherShape)> VerifyAsync(
        Type anchor, ScriptedPostgreSqlCatalog catalog, bool? arrays = null)
    {
        await using var server = new PgServer
        {
            Respond = statement => Task.FromResult(catalog.Answer(statement) ?? PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = arrays is null ? NpgsqlDataSource.Create(server.ConnectionString()) : Slim(server.ConnectionString(), arrays.Value);
        await using var connection = await dataSource.OpenConnectionAsync();

        var verifier = anchor.Assembly.GetType("AsyncResponse.Internal.PostgreSqlRelationVerifier", throwOnError: true)!;
        var check = (Task)verifier.GetMethod("VerifyAsync")!.Invoke(
            null, [connection, null, "s", "test", catalog.AsExpectedBy(verifier), CancellationToken.None])!;
        if (await Record.ExceptionAsync(() => check.WaitAsync(TimeSpan.FromSeconds(30))) is { } failure)
            return (failure, []);

        var found = check.GetType().GetProperty("Result")!.GetValue(check)!;
        return (null, [.. (IEnumerable<(string, string)>?)found.GetType().GetProperty("OtherShape")?.GetValue(found) ?? []]);

        static NpgsqlDataSource Slim(string connectionString, bool arrays)
        {
            var builder = new NpgsqlSlimDataSourceBuilder(connectionString);
            if (arrays)
                builder.EnableArrays();
            return builder.Build();
        }
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server
    // ---------------------------------------------------------------------------------------

    /// <summary>What the check is for: the documented table is fine.</summary>
    [Theory]
    [MemberData(nameof(SqlServerAnchors))]
    public async Task SqlServer_TheDocumentedTable_IsAccepted(Type anchor)
    {
        var failure = await VerifyAsync(anchor, Orders());

        Assert.True(failure is null, failure?.ToString());
    }

    /// <summary>
    /// A statement that returns rows from its <c>OUTPUT</c> clause is refused on a table with an enabled trigger for the same
    /// action (334), so the store names those actions. Triggers for others, on other tables, or on a table whose statements get
    /// along with them, are the operator's own business.
    /// </summary>
    [Theory]
    [MemberData(nameof(SqlServerAnchors))]
    public async Task SqlServer_ATriggerForWhatTheStoreReadsFromItsOutput_IsRefused(Type anchor)
    {
        foreach (var (table, action, readsItsOutput, isRefused) in new[]
        {
            ("orders", "INSERT", true, true),
            ("orders", "UPDATE", true, true),
            ("orders", "DELETE", true, false),
            ("orders", "UPDATE", false, false),
            ("invoices", "UPDATE", true, false)
        })
        {
            var catalog = Orders();
            catalog.Tables["orders"].NoTriggersFor = readsItsOutput ? "Insert, Update" : "None";
            catalog.Triggers.Add((table, "audit_rows", action));

            var failure = await VerifyAsync(anchor, catalog);

            if (isRefused)
                Refusal("SQL Server", failure, "'s.orders' has the enabled trigger 'audit_rows'", action, "334");
            else
                Assert.True(failure is null, $"{table} {action}: {failure?.Message}");
        }
    }

    /// <summary>
    /// The server fills a computed column, an identity or a period column in by itself and refuses any other value: every insert
    /// would fail (271, 544, 13536). An extra column of that kind does no harm.
    /// </summary>
    [Theory]
    [MemberData(nameof(SqlServerAnchors))]
    public async Task SqlServer_AColumnTheServerFillsIn_IsRefused_UnlessTheStoreDoesNotKnowIt(Type anchor)
    {
        var catalog = Orders();
        catalog.Tables["orders"].Columns.Add(new("size", "bigint") { IsFilledInByTheServer = true });
        var extra = await VerifyAsync(anchor, catalog);
        catalog.Tables["orders"].Column("expires_at").IsFilledInByTheServer = true;
        var failure = await VerifyAsync(anchor, catalog);

        Assert.True(extra is null, extra?.ToString());
        Refusal("SQL Server", failure, "'s.orders.expires_at' is computed, an identity or generated by the server", "271", "type datetime2(7)");
    }

    /// <summary>A disabled primary key rejects no duplicate and serves no lookup, like one that is not there.</summary>
    [Theory]
    [MemberData(nameof(SqlServerAnchors))]
    public async Task SqlServer_ADisabledPrimaryKey_CountsAsNone(Type anchor)
    {
        var catalog = Orders();
        catalog.Tables["orders"].IsKeyDisabled = true;

        Refusal("SQL Server", await VerifyAsync(anchor, catalog), "'s.orders' has no primary key, or only a disabled one");
    }

    private static ScriptedSqlServerCatalog Orders() => new()
    {
        Tables =
        {
            ["orders"] = new(["id"])
            {
                Columns = { new("id", "uniqueidentifier"), new("queue", "nvarchar(200)") { IsIdentity = true }, new("expires_at", "datetime2(7)") }
            }
        },
        Indexes = { ["orders_queue_idx"] = ("orders", ["queue", "expires_at"]) }
    };

    private static async Task<Exception?> VerifyAsync(Type anchor, ScriptedSqlServerCatalog catalog)
    {
        await using var server = new SqlServer
        {
            Respond = statement => Task.FromResult(catalog.Answer(statement) ?? SqlServer.Reply.Affected(0))
        };
        await using var connection = new SqlConnection(server.ConnectionString());
        await connection.OpenAsync();

        var verifier = anchor.Assembly.GetType("AsyncResponse.Internal.SqlServerRelationVerifier", throwOnError: true)!;
        var check = (Task)verifier.GetMethod("VerifyAsync")!.Invoke(
            null, [connection, null, "s", "test", catalog.AsExpectedBy(verifier), CancellationToken.None])!;
        return await Record.ExceptionAsync(() => check.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    /// <summary>A refusal of the check: it begins with the store, by which the host start knows it, and says <paramref name="what"/>.</summary>
    private static void Refusal(string provider, Exception? failure, params string[] what)
    {
        Assert.True(failure is not null, $"The table was accepted, where the check should have said: {string.Join(" … ", what)}.");
        Assert.True(failure is InvalidOperationException, failure.ToString());
        Assert.StartsWith($"The {provider} test store", failure.Message, StringComparison.Ordinal);
        Assert.All(what, part => Assert.Contains(part, failure.Message, StringComparison.Ordinal));
    }
}

/// <summary>
/// The catalog of a PostgreSQL schema with the relations a store expects, which a test then changes. It answers the questions of
/// <c>PostgreSqlRelationVerifier</c> as a server does, that is, only what the query asks for.
/// </summary>
internal sealed class ScriptedPostgreSqlCatalog
{
    private const int TextArray = 1009;

    public Dictionary<string, Table> Tables { get; } = [];

    public Dictionary<string, Index> Indexes { get; } = [];

    public List<string> Sequences { get; } = [];

    public sealed class Table(string[] primaryKey)
    {
        public string[] PrimaryKey => primaryKey;
        public List<Column> Columns { get; } = [];
        public bool IsDeferrable { get; set; }

        public Column Column(string name) => Columns.Single(column => column.Name == name);
    }

    public sealed class Column(string name, string type)
    {
        public string Name => name;
        public string Type => type;
        public bool IsNullable { get; init; }
        public string? Default { get; init; }

        /// <summary>It holds ids, which the store compares by code point.</summary>
        public bool IsIdentity { get; init; }

        public bool IsGenerated { get; set; }
    }

    public sealed class Index(string table, string[] keys)
    {
        public string Table => table;
        public string[] Keys => keys;
        public bool IsUnique { get; init; }
        public bool IsPartial { get; init; }

        /// <summary>The collation of the first key column where it is not the column's own.</summary>
        public string? Collation { get; set; }

        public bool BeginsWithAnExpression { get; set; }

        /// <summary>The store asks for it with <c>AnyShape</c>, and with the documented shape: the first of its columns alone.</summary>
        public bool ServesACleanUpOnly { get; init; }
    }

    /// <summary>The answer to a question for the catalog; <c>null</c> for any other statement.</summary>
    public PgServer.Reply? Answer(PgServer.Statement statement)
    {
        if (statement.Contains("COALESCE(am.amname"))
        {
            var rows = new List<object?[]>();
            foreach (var (name, table) in Tables)
            {
                var suffix = table.IsDeferrable && statement.Contains("pi.indimmediate") ? " DEFERRABLE" : "";
                rows.Add([name, "r", "p", "", "heap", false, false, true, Texts([]), "", 1L, 1L, false, long.MaxValue, Texts([.. table.PrimaryKey.Select(key => key + suffix)])]);
            }

            foreach (var (name, index) in Indexes)
            {
                string[] keys = [.. index.Keys];
                if (index.Collation is { } collation && statement.Contains("indcollation"))
                    keys[0] += $" COLLATE {collation}";
                if (index.BeginsWithAnExpression && statement.Contains("(expression)"))
                    keys = ["(expression)", .. keys];
                rows.Add([name, "i", "p", index.Table, "btree", index.IsUnique, index.IsPartial, true, Texts(keys), "", 1L, 1L, false, long.MaxValue, Texts([])]);
            }

            rows.AddRange(Sequences.Select(name => new object?[] { name, "S", "p", "", "", false, false, true, Texts([]), "bigint", 1L, 1L, false, long.MaxValue, Texts([]) }));
            return PgServer.Reply.Rows(
                [
                    ("relname", PgServer.Text), ("relkind", PgServer.Text), ("relpersistence", PgServer.Text), ("table", PgServer.Text), ("amname", PgServer.Text),
                    ("unique", PgServer.Bool), ("partial", PgServer.Bool), ("ready", PgServer.Bool), ("keys", TextArray), ("seqtype", PgServer.Text),
                    ("seqincrement", PgServer.Int8), ("seqcache", PgServer.Int8), ("seqcycle", PgServer.Bool), ("seqmax", PgServer.Int8), ("primary", TextArray)
                ],
                [.. rows]);
        }

        if (statement.Contains("a.attnotnull"))
        {
            var says = statement.Contains("GENERATED ALWAYS");
            return PgServer.Reply.Rows(
                [
                    ("relname", PgServer.Text), ("attname", PgServer.Text), ("type", PgServer.Text), ("notnull", PgServer.Bool),
                    ("default", PgServer.Text), ("writable", PgServer.Bool), ("collname", PgServer.Text), ("deterministic", PgServer.Bool)
                ],
                [.. Tables.SelectMany(table => table.Value.Columns.Select(column => new object?[]
                {
                    table.Key, column.Name, column.Type + (says && column.IsGenerated ? " GENERATED ALWAYS" : ""), !column.IsNullable,
                    column.Default ?? "", column.Default is not null || column.IsGenerated, "", true
                }))]);
        }

        return null;
    }

    /// <summary>These relations as the store of <paramref name="verifier"/>'s package declares them: each as it should be.</summary>
    public Array AsExpectedBy(Type verifier)
    {
        var relation = verifier.GetNestedType("ExpectedRelation", BindingFlags.NonPublic)!;
        var column = verifier.GetNestedType("ExpectedColumn", BindingFlags.NonPublic)!;
        var expected = new List<object>();
        foreach (var (name, table) in Tables)
        {
            var columns = table.Columns.Where(static known => known.Name != "size")
                .Select(known => Activator.CreateInstance(column, known.Name, known.Type, known.IsNullable, known.IsIdentity, known.Default)!);
            expected.Add(Activator.CreateInstance(relation, name, 'r', null, null, ArrayOf(column, [.. columns]), table.PrimaryKey)!);
        }

        foreach (var (name, index) in Indexes)
        {
            var declared = Activator.CreateInstance(relation, name, 'i', index.Table, index.ServesACleanUpOnly ? index.Keys[..1] : index.Keys, null, null)!;
            if (index.ServesACleanUpOnly)
                relation.GetProperty("AnyShape")?.SetValue(declared, true);
            expected.Add(declared);
        }

        expected.AddRange(Sequences.Select(name => Activator.CreateInstance(relation, name, 'S', null, null, null, null)!));
        return ArrayOf(relation, [.. expected]);
    }

    internal static Array ArrayOf(Type element, object[] items)
    {
        var array = Array.CreateInstance(element, items.Length);
        for (var i = 0; i < items.Length; i++)
            array.SetValue(items[i], i);
        return array;
    }

    /// <summary>A <c>text[]</c> in the server's binary format. All of it is ASCII, so it survives the scripted server's text encoding.</summary>
    private static string Texts(string[] items)
    {
        var binary = new MemoryStream();
        Write(items.Length == 0 ? 0 : 1); // dimensions
        Write(0);                         // no nulls
        Write(PgServer.Text);
        if (items.Length > 0)
        {
            Write(items.Length);
            Write(1);                     // lower bound
            foreach (var item in items)
            {
                Write(item.Length);
                binary.Write(Encoding.ASCII.GetBytes(item));
            }
        }

        return Encoding.ASCII.GetString(binary.ToArray());

        void Write(int value)
        {
            var bytes = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(bytes, value);
            binary.Write(bytes);
        }
    }
}

/// <summary>
/// The catalog of a SQL Server schema with the objects a store expects, which a test then changes. It answers the questions of
/// <c>SqlServerRelationVerifier</c> as a server does, that is, only what the query asks for.
/// </summary>
internal sealed class ScriptedSqlServerCatalog
{
    public Dictionary<string, Table> Tables { get; } = [];

    public Dictionary<string, (string Table, string[] Keys)> Indexes { get; } = [];

    public List<string> Sequences { get; } = [];

    /// <summary>The enabled triggers, with what they fire for.</summary>
    public List<(string Table, string Trigger, string Action)> Triggers { get; } = [];

    public sealed class Table(string[] primaryKey)
    {
        public string[] PrimaryKey => primaryKey;
        public List<Column> Columns { get; } = [];
        public bool IsKeyDisabled { get; set; }

        /// <summary>What the store declares about it: <c>SqlServerTriggerActions</c> by name.</summary>
        public string NoTriggersFor { get; set; } = "None";

        public Column Column(string name) => Columns.Single(column => column.Name == name);
    }

    public sealed class Column(string name, string type)
    {
        public string Name => name;
        public string Type => type;
        public bool IsNullable { get; init; }
        public string? Default { get; init; }

        /// <summary>It holds ids, which the store compares by code point.</summary>
        public bool IsIdentity { get; init; }

        public bool IsFilledInByTheServer { get; set; }
    }

    /// <summary>The objects that a store declares (its <c>ExpectedObjects</c>), each of them as it should be.</summary>
    public static ScriptedSqlServerCatalog With(Array expectedObjects)
    {
        var catalog = new ScriptedSqlServerCatalog();
        foreach (var expected in expectedObjects)
        {
            var name = (string)Read(expected, "Name")!;
            switch (Read(expected, "Kind")!.ToString())
            {
                case "Table":
                    var table = new Table((string[])Read(expected, "PrimaryKey")!);
                    foreach (var column in (Array)Read(expected, "Columns")!)
                    {
                        table.Columns.Add(new((string)Read(column, "Name")!, (string)Read(column, "Type")!)
                        {
                            IsNullable = (bool)Read(column, "Nullable")!,
                            Default = (string?)Read(column, "DefaultExpression"),
                            IsIdentity = (bool)Read(column, "RequiresBinaryCollation")!
                        });
                    }

                    catalog.Tables.Add(name, table);
                    break;
                case "Sequence":
                    catalog.Sequences.Add(name);
                    break;
                default:
                    catalog.Indexes.Add(name, ((string)Read(expected, "OwningTable")!, (string[])Read(expected, "KeyColumns")!));
                    break;
            }
        }

        return catalog;

        static object? Read(object? instance, string property) => instance!.GetType().GetProperty(property)!.GetValue(instance);
    }

    /// <summary>The answer to a question for the catalog; <c>null</c> for any other statement.</summary>
    public SqlServer.Reply? Answer(SqlServer.Statement statement)
    {
        const SqlServer.Type name = SqlServer.Type.NVarChar;
        if (statement.Contains("RTRIM(o.type)"))
        {
            return SqlServer.Reply.Rows(
                [("name", name), ("type", name)],
                [.. Tables.Keys.Select(static table => new object?[] { table, "U" }), .. Sequences.Select(static sequence => new object?[] { sequence, "SO" })]);
        }

        if (statement.Contains("FROM sys.sequences sq"))
        {
            return SqlServer.Reply.Rows(
                [("name", name), ("type", name), ("increment", SqlServer.Type.BigInt), ("cycles", SqlServer.Type.Bit), ("maximum", SqlServer.Type.BigInt)],
                [.. Sequences.Select(static sequence => new object?[] { sequence, "bigint", 1L, false, long.MaxValue })]);
        }

        if (statement.Contains("c.max_length"))
        {
            // The query that asks only whether an insert may leave the column out has one answer for both.
            var filledIn = statement.Contains("THEN 2") ? 2 : 1;
            return SqlServer.Reply.Rows(
                [
                    ("table", name), ("name", name), ("type", name), ("max_length", SqlServer.Type.SmallInt), ("scale", SqlServer.Type.TinyInt),
                    ("is_nullable", SqlServer.Type.Bit), ("collation", name), ("writable", SqlServer.Type.Int), ("definition", name), ("hidden", SqlServer.Type.Int)
                ],
                [.. Tables.SelectMany(table => table.Value.Columns.Select(column =>
                {
                    var (type, length, scale) = Stored(column.Type);
                    return new object?[]
                    {
                        table.Key, column.Name, type, length, scale, column.IsNullable, column.IsIdentity ? "Latin1_General_100_BIN2" : "",
                        column.IsFilledInByTheServer ? filledIn : column.Default is null ? 0 : 1, column.Default ?? "", 0
                    };
                }))]);
        }

        if (statement.Contains("i.is_primary_key = 1"))
        {
            var leavesDisabledOut = statement.Contains("i.is_disabled = 0");
            return SqlServer.Reply.Rows(
                [("table", name), ("column", name), ("ordinal", SqlServer.Type.TinyInt)],
                [.. Tables.Where(table => !(table.Value.IsKeyDisabled && leavesDisabledOut))
                    .SelectMany(static table => table.Value.PrimaryKey.Select((column, i) => new object?[] { table.Key, column, i + 1 }))]);
        }

        if (statement.Contains("sys.triggers"))
        {
            return SqlServer.Reply.Rows(
                [("table", name), ("trigger", name), ("type_desc", name)],
                [.. Triggers.Where(trigger => statement.Parameters.Values.Contains(trigger.Table))
                    .Select(static trigger => new object?[] { trigger.Table, trigger.Trigger, trigger.Action })]);
        }

        if (statement.Contains("i.has_filter"))
        {
            return SqlServer.Reply.Rows(
                [
                    ("index", name), ("table", name), ("type", SqlServer.Type.TinyInt), ("is_unique", SqlServer.Type.Bit), ("has_filter", SqlServer.Type.Bit),
                    ("is_disabled", SqlServer.Type.Bit), ("ordinal", SqlServer.Type.TinyInt), ("column", name)
                ],
                [.. Indexes.SelectMany(static index => index.Value.Keys.Select((column, i) =>
                    new object?[] { index.Key, index.Value.Table, 2, false, false, false, i + 1, column }))]);
        }

        return null;
    }

    /// <summary>These objects as the store of <paramref name="verifier"/>'s package declares them.</summary>
    public Array AsExpectedBy(Type verifier)
    {
        var expectedObject = verifier.GetNestedType("ExpectedObject", BindingFlags.NonPublic)!;
        var expectedColumn = verifier.GetNestedType("ExpectedColumn", BindingFlags.NonPublic)!;
        var kind = verifier.Assembly.GetType("AsyncResponse.Internal.SqlServerObjectKind", throwOnError: true)!;
        var expected = new List<object>();
        foreach (var (name, table) in Tables)
        {
            var columns = table.Columns.Where(static known => known.Name != "size")
                .Select(known => Activator.CreateInstance(expectedColumn, known.Name, known.Type, known.IsNullable, known.IsIdentity, known.Default)!);
            var declared = Activator.CreateInstance(
                expectedObject, name, Enum.Parse(kind, "Table"), ScriptedPostgreSqlCatalog.ArrayOf(expectedColumn, [.. columns]), table.PrimaryKey, null, null)!;
            if (expectedObject.GetProperty("NoTriggersFor") is { } noTriggersFor)
                noTriggersFor.SetValue(declared, Enum.Parse(noTriggersFor.PropertyType, table.NoTriggersFor));
            expected.Add(declared);
        }

        expected.AddRange(Sequences.Select(name => Activator.CreateInstance(expectedObject, name, Enum.Parse(kind, "Sequence"), null, null, null, null)!));
        expected.AddRange(Indexes.Select(index => Activator.CreateInstance(
            expectedObject, index.Key, Enum.Parse(kind, "Index"), null, null, index.Value.Table, index.Value.Keys)!));
        return ScriptedPostgreSqlCatalog.ArrayOf(expectedObject, [.. expected]);
    }

    /// <summary>A declared type as <c>sys.columns</c> keeps it: the name, the length in bytes and the scale.</summary>
    private static (string Type, int Length, int Scale) Stored(string declared)
    {
        var open = declared.IndexOf('(');
        if (open < 0)
            return (declared, 8, 0);

        var (type, size) = (declared[..open], declared[(open + 1)..^1]);
        return type == "datetime2" ? (type, 8, int.Parse(size, System.Globalization.CultureInfo.InvariantCulture))
            : size == "max" ? (type, -1, 0)
            : (type, 2 * int.Parse(size, System.Globalization.CultureInfo.InvariantCulture), 0);
    }
}
