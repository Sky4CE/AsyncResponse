namespace AsyncResponse.Internal;

// Shared source for the PostgreSQL channel, transport and flow store: each csproj pulls this file in via
// <Compile Include="..\..\Shared\PostgreSqlPlans.cs" />, so it compiles INTO each of them.

/// <summary>Keeps PostgreSQL from going on with a plan that was made for an empty table.</summary>
internal static class PostgreSqlPlans
{
    /// <summary>
    /// Goes in front of a statement, in the same command text. With automatic preparation on in the application's connection
    /// string (<c>Max Auto Prepare</c>), PostgreSQL settles for one plan per session after a few uses. These tables are
    /// empty most of the time, and the best plan for an empty table reads all of it: after a burst each claim, poll or
    /// acknowledgement would do that until autoanalyze comes round. This has each execution planned for its own values and
    /// the table as it is, which is what happens without preparation anyway. It lasts until the end of the statement's own
    /// transaction, so nothing of it stays with the session.
    /// <para>
    /// It is a statement of its own with a result of one row. A reader has to go on to the next result first; a command
    /// that is only executed needs nothing. PostgreSQL 12 or later, like the rest of this library.
    /// </para>
    /// </summary>
    public const string PlanForTheseValues = "SELECT set_config('plan_cache_mode', 'force_custom_plan', true);\n";
}
