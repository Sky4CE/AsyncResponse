using System.Text.RegularExpressions;
using AsyncResponse.DurableFlows.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69: an operator who creates the durable-flow table by hand can copy it from
/// docs/durable-flow-state-stores.md for every relational store, and gets the table the store would
/// have created. The refusals of a wrong table point at that page.
/// </summary>
public sealed class Round69FlowStoreDocsTests
{
    private const string Page = "durable-flow-state-stores.md";

    [Theory]
    [InlineData("SQL Server", "AsyncResponse.DurableFlows.SqlServer/SqlServerDurableFlows.cs", "dbo.asyncresponse_flow_state", "asyncresponse_flow_state_expires_idx")]
    [InlineData("PostgreSQL", "AsyncResponse.DurableFlows.PostgreSQL/PostgreSqlDurableFlows.cs", "public.asyncresponse_flow_state", "asyncresponse_flow_state_expires_idx")]
    [InlineData("MySQL or MariaDB", "AsyncResponse.DurableFlows.MySql/MySqlDurableFlows.cs", "asyncresponse_flow_state", "asyncresponse_flow_state_expires_idx")]
    [InlineData("SQLite", "AsyncResponse.DurableFlows.Sqlite/SqliteDurableFlows.cs", "asyncresponse_flow_state", "asyncresponse_flow_state_expires_idx")]
    [InlineData("Oracle", "AsyncResponse.DurableFlows.Oracle/OracleDurableFlows.cs", "ASYNCRESPONSE_FLOW_STATE", "ASYNCRESPONSE_FLOW_STATE_EXPIRES_IDX")]
    public void TheDocumentedTable_IsTheOneTheStoreCreates(string section, string source, string table, string index)
    {
        var script = DocumentedScript(section);
        var store = File.ReadAllText(Path.Combine(FindRepoRoot(), "src", "DurableFlows", source)).Replace("{IndexName}", index, StringComparison.Ordinal);

        Assert.Contains($"CREATE TABLE {table} (", script, StringComparison.Ordinal);
        Assert.Equal(ColumnsOf(store), ColumnsOf(script));
        // MySQL declares the index inside the table; the others beside it.
        if (!ColumnsOf(script).Any(column => column.StartsWith("INDEX ", StringComparison.Ordinal)))
            Assert.Contains($"CREATE INDEX {index} ON {table} (expires_at_utc);", script, StringComparison.Ordinal);
    }

    /// <summary>The one server the unit suite has: the printed script is all a manually managed database needs.</summary>
    [Fact]
    public async Task Sqlite_TheDocumentedScript_IsAllAManualDatabaseNeeds()
    {
        var path = Path.Combine(Path.GetTempPath(), $"ar-r69-docs-{Guid.NewGuid():N}.db");
        try
        {
            await using (var connection = new SqliteConnection($"Data Source={path};Pooling=False"))
            {
                await connection.OpenAsync();
                await using var create = connection.CreateCommand();
                create.CommandText = DocumentedScript("SQLite");
                await create.ExecuteNonQueryAsync();
            }

            IFlowStateStore store = new SqliteFlowStateStore(Options.Create(new SqliteDurableFlowOptions
            {
                ConnectionString = $"Data Source={path};Pooling=False",
                AutoCreateSchema = false
            }));
            Assert.True(await store.TryCreateAsync("flow", new FlowState { FlowId = "flow", Status = FlowRunStatus.Running }, TimeSpan.FromMinutes(5)));
            Assert.Equal("flow", (await store.LoadAsync("flow"))?.FlowId);
        }
        finally
        {
            foreach (var file in new[] { path, path + "-wal", path + "-shm" })
                File.Delete(file);
        }
    }

    /// <summary>The first SQL block that creates the table in a provider's section.</summary>
    private static string DocumentedScript(string section)
    {
        var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "docs", Page));
        var start = text.IndexOf($"\n### {section}\n", StringComparison.Ordinal);
        Assert.True(start >= 0, $"docs/{Page} has no section '{section}'.");
        var end = text.IndexOf("\n### ", start + 1, StringComparison.Ordinal);
        var block = Regex.Matches(text[start..end], "```sql\n(?<sql>.*?)```", RegexOptions.Singleline)
            .Select(match => match.Groups["sql"].Value)
            .FirstOrDefault(sql => sql.Contains("CREATE TABLE", StringComparison.Ordinal));
        Assert.True(block is not null, $"docs/{Page} prints no CREATE TABLE in its section '{section}'.");
        return block;
    }

    /// <summary>What stands between the parentheses of the first CREATE TABLE: one entry per column, without comments and in one spelling.</summary>
    private static string[] ColumnsOf(string sql)
    {
        var create = Regex.Match(sql, @"CREATE TABLE (IF NOT EXISTS )?[^\s(]+ \(");
        Assert.True(create.Success, "No CREATE TABLE.");
        var columns = new List<string>();
        var start = create.Index + create.Length;
        var body = Regex.Replace(sql[start..], @"--[^\n]*", "");
        for (int depth = 0, column = 0, i = 0; ; i++)
        {
            if (body[i] is '(')
                depth++;
            if ((body[i] is ',' && depth == 0) || (body[i] is ')' && depth == 0))
            {
                columns.Add(Regex.Replace(body[column..i].Trim(), @"\s+", " "));
                column = i + 1;
                if (body[i] is ')')
                    return [.. columns];
            }
            else if (body[i] is ')')
            {
                depth--;
            }
        }
    }

    internal static string FindRepoRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
                return directory.FullName;
        }

        throw new InvalidOperationException("Repository root (AsyncResponse.slnx) not found above the test base directory.");
    }
}
