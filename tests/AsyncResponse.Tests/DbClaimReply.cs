using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// A row of a transport's queue table, as a claim finds it. <c>Attempts</c> counts the claim already, and <c>Now</c> is what the
/// server's clock says.
/// </summary>
internal sealed record ClaimedRow(Guid Id, string Payload, string Headers = "{}", int Attempts = 1, DateTimeOffset AvailableAt = default, DateTimeOffset Now = default);

/// <summary>
/// What a scripted server answers the claim of a relational transport with: the row in the columns that the statement
/// asks for, each worked out from the statement's own expression and its parameters. So a column that comes only under a
/// condition comes under that condition here as well, and an expression that nobody has taught it fails the test.
/// </summary>
internal static partial class DbClaimReply
{
    /// <summary>The answer to a claim by the PostgreSQL store; without a row, that nothing is due.</summary>
    public static PgServer.Reply PostgreSql(PgServer.Statement claim, ClaimedRow? row, out bool sendsThePayload)
    {
        var sent = false;
        var columns = Columns(PostgreSqlColumns().Match(claim.Sql).Groups[1].Value, "message.").Select(expression =>
        {
            var (type, value) = PostgreSqlValue(expression);
            return (Column: (Name: "c", type), Value: value);
        }).ToArray();
        sendsThePayload = sent;
        (string, int)[] described = [.. columns.Select(static column => column.Column)];
        return row is null ? PgServer.Reply.Rows(described) : PgServer.Reply.Rows(described, [.. columns.Select(static column => column.Value)]);

        (int Type, object? Value) PostgreSqlValue(string expression) => expression switch
        {
            "id" => (PgServer.Uuid, row?.Id),
            "queue" => (PgServer.Text, "worker"),
            "attempts" => (PgServer.Int4, row?.Attempts),
            "now()" => (PgServer.TimestampTz, row?.Now),
            "available_at" or "GREATEST(available_at, 'epoch')" => (PgServer.TimestampTz, row?.AvailableAt),
            "octet_length(headers_json)" => (PgServer.Int4, row is null ? null : Bytes("headers_json")),
            "octet_length(payload_json)" => (PgServer.Int4, row is null ? null : Bytes("payload_json")),
            "headers_json::text" => (PgServer.Text, row?.Headers),
            "payload_json::text" => (PgServer.Text, Payload()),
            _ when Conditional().Match(expression) is { Success: true } conditional => row is null || !Holds(conditional.Groups[1].Value, Term)
                ? (PgServer.Text, null)
                : PostgreSqlValue(conditional.Groups[2].Value),
            _ => throw new InvalidOperationException($"The scripted server does not know the expression '{expression}'.")
        };

        string? Payload()
        {
            sent |= row is not null;
            return row?.Payload;
        }

        long Bytes(string column) => Encoding.UTF8.GetByteCount(column == "headers_json" ? row!.Headers : row!.Payload);

        bool Term(string term)
            => Regex.Match(term, @"^octet_length\((\w+)\) <= \$(\d+)$") is { Success: true } size ? Bytes(size.Groups[1].Value) <= Number(size.Groups[2].Value)
                : Regex.Match(term, @"^\(\$(\d+) = 0 OR attempts <= \$(\d+)\)$") is { Success: true } attempts
                    ? Number(attempts.Groups[1].Value) == 0 || row!.Attempts <= Number(attempts.Groups[2].Value)
                : throw new InvalidOperationException($"The scripted server does not know the condition '{term}'.");

        long Number(string parameter)
            => claim.Parameters[int.Parse(parameter, CultureInfo.InvariantCulture) - 1] switch
            {
                { Length: 4 } bytes => BinaryPrimitives.ReadInt32BigEndian(bytes),
                { Length: 8 } bytes => BinaryPrimitives.ReadInt64BigEndian(bytes),
                _ => throw new InvalidOperationException($"${parameter} is no number.")
            };
    }

    /// <inheritdoc cref="PostgreSql(PgServer.Statement, ClaimedRow?, out bool)"/>
    public static PgServer.Reply PostgreSql(PgServer.Statement claim, ClaimedRow? row) => PostgreSql(claim, row, out _);

    /// <summary>The answer to a claim by the SQL Server store; without a row, that nothing is due.</summary>
    /// <param name="claim">The statement.</param>
    /// <param name="row">The row that it takes.</param>
    /// <param name="sendsThePayload">Whether the payload is part of the answer.</param>
    /// <param name="readOnly">What the server says of itself behind a claim that finds nothing.</param>
    public static TdsServer.Reply SqlServer(TdsServer.Statement claim, ClaimedRow? row, out bool sendsThePayload, bool readOnly = false)
    {
        var sent = false;
        var columns = Columns(SqlServerColumns().Match(claim.Sql).Groups[1].Value, "inserted.").Select(expression =>
        {
            var (type, value) = SqlServerValue(expression);
            return (Column: ("c", type), Value: value);
        }).ToArray();
        sendsThePayload = sent;
        (string, TdsServer.Type)[] described = [.. columns.Select(static column => column.Column)];
        return row is not null
            ? TdsServer.Reply.Rows(described, [.. columns.Select(static column => column.Value)])
            : new TdsServer.Reply(TdsServer.ReplyKind.Results) { Results = [new(described, [], 0), new([("read_only", TdsServer.Type.Bit)], [[readOnly]], 1)] };

        (TdsServer.Type Type, object? Value) SqlServerValue(string expression) => expression switch
        {
            "id" => (TdsServer.Type.Guid, row?.Id),
            "attempts" => (TdsServer.Type.Int, row?.Attempts),
            "SYSUTCDATETIME()" => (TdsServer.Type.DateTime2, row?.Now),
            "available_at" => (TdsServer.Type.DateTime2, row?.AvailableAt),
            "DATALENGTH(headers_json)" => (TdsServer.Type.BigInt, row is null ? null : Bytes("headers_json")),
            "DATALENGTH(payload_json)" => (TdsServer.Type.BigInt, row is null ? null : Bytes("payload_json")),
            "headers_json" => (TdsServer.Type.NVarCharMax, row?.Headers),
            "payload_json" => (TdsServer.Type.NVarCharMax, Payload()),
            _ when Conditional().Match(expression) is { Success: true } conditional => row is null || !Holds(conditional.Groups[1].Value, Term)
                ? (TdsServer.Type.NVarCharMax, null)
                : SqlServerValue(conditional.Groups[2].Value),
            _ => throw new InvalidOperationException($"The scripted server does not know the expression '{expression}'.")
        };

        string? Payload()
        {
            sent |= row is not null;
            return row?.Payload;
        }

        long Bytes(string column) => 2L * (column == "headers_json" ? row!.Headers : row!.Payload).Length;

        bool Term(string term)
            => Regex.Match(term, @"^DATALENGTH\((\w+)\) <= @(\w+)$") is { Success: true } size ? Bytes(size.Groups[1].Value) <= Number(size.Groups[2].Value)
                : Regex.Match(term, @"^\(@(\w+) = 0 OR attempts <= @(\w+)\)$") is { Success: true } attempts
                    ? Number(attempts.Groups[1].Value) == 0 || row!.Attempts <= Number(attempts.Groups[2].Value)
                : throw new InvalidOperationException($"The scripted server does not know the condition '{term}'.");

        long Number(string parameter) => Convert.ToInt64(claim[parameter], CultureInfo.InvariantCulture);
    }

    /// <inheritdoc cref="SqlServer(TdsServer.Statement, ClaimedRow?, out bool, bool)"/>
    public static TdsServer.Reply SqlServer(TdsServer.Statement claim, ClaimedRow? row) => SqlServer(claim, row, out _);

    private static bool Holds(string condition, Func<string, bool> term) => condition.Split(" AND ").All(part => term(part.Trim()));

    /// <summary>The expressions of a list, without the name of the row they belong to and with single spaces.</summary>
    private static List<string> Columns(string list, string qualifier)
    {
        var columns = new List<string>();
        var (depth, begins) = (0, 0);
        for (var at = 0; at <= list.Length; at++)
        {
            if (at == list.Length || (list[at] == ',' && depth == 0))
            {
                columns.Add(Spaces().Replace(list[begins..at], " ").Trim().Replace(qualifier, "", StringComparison.Ordinal));
                begins = at + 1;
            }
            else if (list[at] is '(' or ')')
            {
                depth += list[at] == '(' ? 1 : -1;
            }
        }

        return columns;
    }

    [GeneratedRegex(@"RETURNING\s+(.+?)\s*;?\s*$", RegexOptions.Singleline)]
    private static partial Regex PostgreSqlColumns();

    [GeneratedRegex(@"OUTPUT\s+(.+?);", RegexOptions.Singleline)]
    private static partial Regex SqlServerColumns();

    [GeneratedRegex("^CASE WHEN (.+) THEN (.+) END$")]
    private static partial Regex Conditional();

    [GeneratedRegex(@"\s+")]
    private static partial Regex Spaces();
}
