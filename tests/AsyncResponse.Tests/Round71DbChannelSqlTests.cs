using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Moq;
using Npgsql;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using SqlServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The statements of the PostgreSQL, SQL Server and MongoDB channels: how they are planned, repeated and read, how a response is
/// stored and announced, what proves that notifications arrive, and what a start asks of a finished schema. Against scripted
/// servers; <c>Round71DbChannelSqlIntegrationTests</c> uses real ones.
/// </summary>
public sealed class Round71DbChannelSqlTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly DateTimeOffset Stamp = new(2026, 12, 24, 12, 0, 0, TimeSpan.Zero);
    private static readonly Guid Id = new("6f1c0c1e-6a0e-4b52-9a0f-0d6b3f2f7a11");
    private static readonly CancellationToken None = CancellationToken.None;

    // ---------------------------------------------------------------------------------------
    // The operations of the two relational stores, each with the answer it gives on the servers below
    // ---------------------------------------------------------------------------------------

    private static readonly Dictionary<string, (Func<PostgreSqlChannelSql, Task<object>> Run, object Answer)> PostgreSqlOperations = new()
    {
        ["the registrations of an id"] = (async sql => (await sql.LoadRecoveryStatesAsync("corr", None)).Single(), "{}"),
        ["the delete of a registration"] = (async sql => await sql.DeleteRecoveryStateAsync("corr", Id, None), true),
        ["the delete of a waiter's row"] = (async sql => { await sql.DeleteSubscriberAsync("corr", Id, None); return "done"; }, "done"),
        ["a page"] = (async sql => (await sql.LoadMessagesAsync("corr", Stamp, 16, Stamp, Id, None)).Single().EnvelopeJson!, "{}"),
        ["a response by its id"] = (async sql => (await sql.LoadMessagesByIdAsync("corr", [Id], None)).Single().EnvelopeJson!, "{}"),
        ["a claim for delivery"] = (async sql => await sql.TryClaimForDeliveryAsync(Id, None), true),
        ["a claim for recovery"] = (async sql => await sql.TryClaimForRecoveryAsync(Id, None), true),
        ["whether a response is stored"] = (async sql => await sql.MessageExistsAsync(Id, None), true),
        ["whether a response is taken"] = (async sql => await sql.IsMessageAcknowledgedAsync(Id, None), true),
        ["the count of the waiters"] = (async sql => await sql.CountActiveSubscribersAsync("corr", None), 1L),
        ["a registration"] = (async sql => { await sql.SaveRecoveryStateAsync("corr", Registration(), Ttl, None); return "done"; }, "done"),
        ["a waiter's row"] = (async sql => { await sql.UpsertSubscriberAsync("corr", Id, "host", Ttl, None); return "done"; }, "done"),
        ["a heartbeat"] = (async sql => { await sql.HeartbeatSubscribersAsync("host", [("corr", Id)], Ttl, None); return "done"; }, "done"),
        ["the start of a wait"] = (async sql => (await sql.GetSubscriptionStartAsync(None)).StartSeq, 7L)
    };

    private static readonly Dictionary<string, (Func<SqlServerChannelSql, Task<object>> Run, object Answer)> SqlServerOperations = new()
    {
        ["the registrations of an id"] = (async sql => (await sql.LoadRecoveryStatesAsync("corr", None)).Single(), "{}"),
        ["the delete of a registration"] = (async sql => await sql.DeleteRecoveryStateAsync("corr", Id, None), true),
        ["the delete of a waiter's row"] = (async sql => { await sql.DeleteSubscriberAsync("corr", Id, None); return "done"; }, "done"),
        ["a page"] = (async sql => (await sql.LoadMessagesAsync("corr", Stamp, 16, Stamp, Id, None)).Single().EnvelopeJson!, "{}"),
        ["a response by its id"] = (async sql => (await sql.LoadMessagesByIdAsync("corr", [Id], None)).Single().EnvelopeJson!, "{}"),
        ["a claim for delivery"] = (async sql => await sql.TryClaimForDeliveryAsync(Id, None), true),
        ["a claim for recovery"] = (async sql => await sql.TryClaimForRecoveryAsync(Id, None), true),
        ["whether a response is stored"] = (async sql => await sql.MessageExistsAsync(Id, None), true),
        ["whether a response is taken"] = (async sql => await sql.IsMessageAcknowledgedAsync(Id, None), true),
        ["the count of the waiters"] = (async sql => await sql.CountActiveSubscribersAsync("corr", None), 1L),
        ["a registration"] = (async sql => { await sql.SaveRecoveryStateAsync("corr", Registration(), Ttl, None); return "done"; }, "done"),
        ["a waiter's row"] = (async sql => { await sql.UpsertSubscriberAsync("corr", Id, "host", Ttl, None); return "done"; }, "done"),
        ["a heartbeat"] = (async sql => { await sql.HeartbeatSubscribersAsync("host", [("corr", Id)], Ttl, None); return "done"; }, "done"),
        ["the start of a wait"] = (async sql => (await sql.GetSubscriptionStartAsync(None)).StartSeq, 7L)
    };

    public static TheoryData<string> PostgreSqlOperationNames => [.. PostgreSqlOperations.Keys];

    public static TheoryData<string> SqlServerOperationNames => [.. SqlServerOperations.Keys];

    private static readonly (string, int)[] PostgreSqlMessage =
    [
        ("id", PgServer.Uuid), ("correlation_id", PgServer.Text), ("envelope_json", PgServer.Text),
        ("created_at", PgServer.TimestampTz), ("acked_at", PgServer.TimestampTz), ("acked_seq", PgServer.Int8), ("expires_at", PgServer.TimestampTz)
    ];

    private static readonly (string, SqlServer.Type)[] SqlServerMessage =
    [
        ("id", SqlServer.Type.Guid), ("correlation_id", SqlServer.Type.NVarChar), ("envelope_json", SqlServer.Type.NVarCharMax),
        ("created_at", SqlServer.Type.DateTime2), ("acked_at", SqlServer.Type.DateTime2), ("acked_seq", SqlServer.Type.BigInt), ("expires_at", SqlServer.Type.DateTime2)
    ];

    /// <summary>A PostgreSQL server that has one open response of "corr", one waiter and one registration.</summary>
    private static PgServer.Reply Works(PgServer.Statement statement)
        => statement.Contains("WITH inserted AS") ? PgServer.Reply.Rows([("created_at", PgServer.TimestampTz)], [Stamp])
            : statement.Contains("pg_notify(") ? PgServer.Reply.Rows([("pg_notify", PgServer.Text)], [""])
            : statement.Contains("envelope_json::text") ? PgServer.Reply.Rows(PostgreSqlMessage, [Id, "corr", "{}", Stamp, null, null, Stamp + Ttl])
            : statement.Contains("RETURNING id") ? PgServer.Reply.Rows([("id", PgServer.Uuid)], [Id])
            : statement.Contains("SELECT 1 FROM") ? PgServer.Reply.Rows([("found", PgServer.Int4)], [1])
            : statement.Contains("SELECT acked_at IS NOT NULL") ? PgServer.Reply.Rows([("acked", PgServer.Bool)], [true])
            : statement.Contains("count(*)") ? PgServer.Reply.Rows([("count", PgServer.Int8)], [1L])
            : statement.Contains("SELECT state_json") ? PgServer.Reply.Rows([("state_json", PgServer.Text)], ["{}"])
            : statement.Contains("SELECT now(), nextval") ? PgServer.Reply.Rows([("now", PgServer.TimestampTz), ("nextval", PgServer.Int8)], [Stamp, 7L])
            : statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("read_only", PgServer.Bool)], [false])
            : PgServer.Reply.Command(statement.Sql);

    /// <summary>The same on SQL Server.</summary>
    private static SqlServer.Reply Works(SqlServer.Statement statement)
    {
        var reply = statement.Contains("OUTPUT inserted.created_at") ? SqlServer.Reply.Rows([("created_at", SqlServer.Type.DateTime2)], [Stamp])
            : statement.Contains("SELECT id, correlation_id, envelope_json") ? SqlServer.Reply.Rows(SqlServerMessage, [Id, "corr", "{}", Stamp, null, null, Stamp + Ttl])
            : statement.Contains("OUTPUT inserted.id") ? SqlServer.Reply.Rows([("id", SqlServer.Type.Guid)], [Id])
            : statement.Contains("SELECT 1 FROM") ? SqlServer.Reply.Rows([("found", SqlServer.Type.Int)], [1])
            : statement.Contains("acked_at IS NOT NULL THEN 1") ? SqlServer.Reply.Rows([("acked", SqlServer.Type.Bit)], [true])
            : statement.Contains("COUNT_BIG") ? SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [1L])
            : statement.Contains("SELECT state_json") ? SqlServer.Reply.Rows([("state_json", SqlServer.Type.NVarCharMax)], ["{}"])
            : statement.Contains("SELECT SYSUTCDATETIME(), NEXT VALUE") ? SqlServer.Reply.Rows([("now", SqlServer.Type.DateTime2), ("seq", SqlServer.Type.BigInt)], [Stamp, 7L])
            : statement.Contains("@@ROWCOUNT") ? SqlServer.Reply.Rows([("", SqlServer.Type.Int)], [1])
            : SqlServer.Reply.Affected(1);
        return statement.Contains("DATABASEPROPERTYEX")
            ? reply with { Results = [.. reply.Results, .. SqlServer.Reply.Rows([("read_only", SqlServer.Type.Bit)], [false]).Results] }
            : reply;
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: the plan of a statement
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// With automatic preparation in the application's connection string PostgreSQL keeps one plan per session. The channel's
    /// tables are empty most of the time, and the plan for an empty table reads all of it, also when a burst has filled it. So
    /// every statement that looks rows up has itself planned for its values, in its own transaction, and still reads its own
    /// answer.
    /// </summary>
    [Theory]
    [MemberData(nameof(PostgreSqlOperationNames))]
    public async Task PostgreSql_WithAutomaticPreparation_WhateverLooksRowsUp_IsPlannedForItsValues(string operation)
    {
        await using var server = new PgServer { Respond = static statement => Task.FromResult(Works(statement)) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + ";Max Auto Prepare=20");
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        var (run, answer) = PostgreSqlOperations[operation];

        Assert.Equal(answer, await run(sql).WaitAsync(HangGuard));

        var lookUps = server.Statements.Where(static statement => statement.Contains("WHERE ")).ToArray();
        Assert.True(lookUps.Length > 0 || operation is "a registration" or "a waiter's row" or "a heartbeat" or "the start of a wait", "No statement looks a row up.");
        Assert.All(lookUps, lookUp =>
        {
            var first = server.Statements.First(statement => statement.Session == lookUp.Session && statement.Sync == lookUp.Sync).Sql;
            Assert.StartsWith("SELECT set_config('plan_cache_mode', 'force_custom_plan', true)", first, StringComparison.Ordinal);
            // Without a parameter there is one plan whatever the setting says.
            Assert.NotEmpty(lookUp.Parameters);
        });
    }

    /// <summary>Without automatic preparation every execution is planned for its values anyway, and nothing is sent for that.</summary>
    [Fact]
    public async Task PostgreSql_WithoutAutomaticPreparation_TheStatementsAreSentAlone()
    {
        await using var server = new PgServer { Respond = static statement => Task.FromResult(Works(statement)) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        foreach (var (run, answer) in PostgreSqlOperations.Values)
            Assert.Equal(answer, await run(sql).WaitAsync(HangGuard));

        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("set_config"));
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: a response and its notification
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A transaction that notifies holds PostgreSQL's one notify lock until its commit is on disk, so with the insert in it a
    /// server stores one response after the other. Behind the insert, in a transaction of its own, the NOTIFY has nothing to
    /// write. Both go out together, so it costs no round trip.
    /// </summary>
    [Fact]
    public async Task PostgreSql_TheNotification_IsSentInATransactionOfItsOwn_BehindTheInsert()
    {
        await using var server = new PgServer { Respond = static statement => Task.FromResult(Works(statement)) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = WithoutCleanUps(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()))));

        var stored = await sql.InsertMessageAsync(Id, "corr", "\"the answer\"", Ttl, None);

        Assert.Equal((Id, "corr", "\"the answer\"", Stamp), (stored.Id, stored.CorrelationId, stored.EnvelopeJson, stored.CreatedAtUtc));
        var insert = Assert.Single(server.Statements, static statement => statement.Contains("INSERT INTO"));
        var notify = Assert.Single(server.Statements, static statement => statement.Contains("pg_notify("));
        Assert.True(insert.Session == notify.Session && insert.Sync + 1 == notify.Sync, "The insert and its NOTIFY commit together.");
        Assert.Equal(("asyncresponse_channel_notify", "corr"), (notify.Text(0), notify.Text(1)));
        Assert.Equal(2, server.Statements.Count);
    }

    /// <summary>
    /// The server takes the response and refuses the NOTIFY, as one does whose queue of notifications is full, at once or at its
    /// commit. The response is stored, and the sweep of the waiter's process finds it: that is no failed publish. The operator
    /// is told, once a minute and not for every response.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PostgreSql_ANotifyThatIsRefused_DoesNotFailThePublish(bool atItsCommit)
    {
        await using var server = new PgServer
        {
            Respond = statement => Task.FromResult(
                statement.Contains("SELECT created_at, acked_at, acked_seq") ? Original(Stamp)
                : !statement.Contains("pg_notify(") ? Works(statement)
                : atItsCommit ? Works(statement) with { CommitRefusal = "54000" }
                : PgServer.Reply.Error("54000", "too many notifications in the NOTIFY queue"))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var logs = new CollectingLogger();
        var sql = WithoutCleanUps(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()), logs.For<PostgreSqlChannelSql>())));

        var first = await sql.InsertMessageAsync(Id, "corr", "{}", Ttl, None);
        var second = await sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Ttl, None);

        Assert.Equal((Stamp, Stamp), (first.CreatedAtUtc, second.CreatedAtUtc));
        Assert.Equal(2, server.Statements.Count(static statement => statement.Contains("INSERT INTO")));
        Assert.Contains("refused the NOTIFY", Assert.Single(logs.Messages), StringComparison.Ordinal);
    }

    /// <summary>
    /// The row of an insert comes ahead of its commit, which can still be refused: by a deferred constraint, or as a
    /// serialization failure where the default isolation level is raised. Nothing is stored then, so the publish says so, or
    /// stores it once more where the server has only asked for that.
    /// </summary>
    [Theory]
    [InlineData("40001", true)]
    [InlineData("23514", false)]
    public async Task PostgreSql_AnInsertWhoseCommitIsRefused_IsNotReportedAsStored(string refusal, bool isRepeated)
    {
        var later = Stamp.AddSeconds(1);
        var inserts = 0;
        await using var server = new PgServer
        {
            Respond = statement => Task.FromResult(
                statement.Contains("SELECT created_at, acked_at, acked_seq") ? Original(null)
                : !statement.Contains("INSERT INTO") ? Works(statement)
                : Interlocked.Increment(ref inserts) == 1 ? Works(statement) with { CommitRefusal = refusal }
                : PgServer.Reply.Rows([("created_at", PgServer.TimestampTz)], [later]))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = WithoutCleanUps(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()))));

        var publish = sql.InsertMessageAsync(Id, "corr", "{}", Ttl, None).WaitAsync(HangGuard);

        if (isRepeated)
            Assert.Equal(later, (await publish).CreatedAtUtc);
        else
            Assert.Equal(refusal, (await Assert.ThrowsAsync<PostgresException>(() => publish)).SqlState);
        Assert.Equal(isRepeated ? 2 : 1, Volatile.Read(ref inserts));
        // The connection is as good as before: what the driver had not read of the batch is not left on it.
        Assert.True(await sql.MessageExistsAsync(Id, None));
    }

    /// <summary>
    /// A server that refuses the insert refuses the NOTIFY behind it for the same reason. The driver makes one failure without
    /// a code of the two; the publish has to end with the insert's, by which it is judged.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WhenTheInsertAndItsNotifyAreRefused_TheErrorOfTheInsertCounts()
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(PgServer.Reply.Error(statement.Contains("INSERT INTO") ? "22021" : "54000", "refused"))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = WithoutCleanUps(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()))));

        var refused = await Assert.ThrowsAsync<PostgresException>(() => sql.InsertMessageAsync(Id, "corr", "{}", Ttl, None));

        Assert.Equal("22021", refused.SqlState);
    }

    /// <summary>
    /// The connection is lost between the insert and its commit's answer. Nobody knows whether the response is stored, so the
    /// publish goes on as after any lost connection, with a second insert under the same id.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AConnectionThatIsLostBehindTheInsert_IsNoAnswer()
    {
        var inserts = 0;
        await using var server = new PgServer
        {
            Respond = statement => Task.FromResult(
                statement.Contains("INSERT INTO") && Interlocked.Increment(ref inserts) == 1 ? Works(statement) with { CommitRefusal = "57P01" }
                : Works(statement))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = WithoutCleanUps(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1) }))));

        var stored = await sql.InsertMessageAsync(Id, "corr", "{}", Ttl, None).WaitAsync(HangGuard);

        Assert.Equal(Stamp, stored.CreatedAtUtc);
        Assert.Equal(2, Volatile.Read(ref inserts));
        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("SELECT created_at, acked_at, acked_seq"));
    }

    private static PgServer.Reply Original(DateTimeOffset? createdAt)
        => PgServer.Reply.Rows(
            [("created_at", PgServer.TimestampTz), ("acked_at", PgServer.TimestampTz), ("acked_seq", PgServer.Int8)],
            createdAt is null ? [] : [[createdAt, null, null]]);

    // ---------------------------------------------------------------------------------------
    // A statement that the server has rolled back
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Where the role or the database raises the default isolation level, PostgreSQL ends a claim that meets another one of the
    /// same response with 40001 instead of having it wait. It has applied nothing, so the statement is run again at once. Taken
    /// for a claim whose outcome nobody knows, it would hold the response back, and a wait that ends meanwhile would fail.
    /// </summary>
    [Theory]
    [MemberData(nameof(PostgreSqlOperationNames))]
    public async Task PostgreSql_WhatTheServerHasRolledBack_IsRunAgain(string operation)
    {
        foreach (var sqlState in new[] { "40001", "40P01" })
        {
            var statements = 0;
            await using var server = new PgServer
            {
                Respond = statement => Task.FromResult(Interlocked.Increment(ref statements) <= 2
                    ? PgServer.Reply.Error(sqlState, "could not serialize access due to concurrent update")
                    : Works(statement))
            };
            await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            var sql = WithoutCleanUps(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()))));
            var (run, answer) = PostgreSqlOperations[operation];

            Assert.Equal(answer, await run(sql).WaitAsync(HangGuard));
        }
    }

    /// <summary>The same for the victim of a deadlock on SQL Server.</summary>
    [Theory]
    [MemberData(nameof(SqlServerOperationNames))]
    public async Task SqlServer_WhatTheServerHasRolledBack_IsRunAgain(string operation)
    {
        var statements = 0;
        await using var server = new SqlServer
        {
            Respond = statement => Task.FromResult(Interlocked.Increment(ref statements) <= 2
                ? SqlServer.Reply.Error(1205, "chosen as the deadlock victim", 13)
                : Works(statement))
        };
        var sql = WithoutCleanUps(Created(SqlServerStore(server)));
        var (run, answer) = SqlServerOperations[operation];

        Assert.Equal(answer, await run(sql).WaitAsync(HangGuard));
    }

    /// <summary>It is run a few times, not for ever, and any other failure not at all.</summary>
    [Fact]
    public async Task AStatementThatIsRolledBackEveryTime_FailsInTheEnd()
    {
        var sqlState = "40001";
        await using var postgreSql = new PgServer { Respond = _ => Task.FromResult(PgServer.Reply.Error(Volatile.Read(ref sqlState), "refused")) };
        await using var dataSource = NpgsqlDataSource.Create(postgreSql.ConnectionString());
        var one = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        var number = 1205;
        await using var sqlServer = new SqlServer { Respond = _ => Task.FromResult(SqlServer.Reply.Error(Volatile.Read(ref number), "refused", 13)) };
        var other = Created(SqlServerStore(sqlServer));

        Assert.Equal("40001", (await Assert.ThrowsAsync<PostgresException>(() => one.TryClaimForDeliveryAsync(Id, None).WaitAsync(HangGuard))).SqlState);
        Assert.Equal(1205, (await Assert.ThrowsAsync<SqlException>(() => other.TryClaimForDeliveryAsync(Id, None).WaitAsync(HangGuard))).Number);
        var (tried, triedThere) = (postgreSql.Statements.Count, sqlServer.Statements.Count);
        Volatile.Write(ref sqlState, "55P03");
        Volatile.Write(ref number, 1222);
        await Assert.ThrowsAsync<PostgresException>(() => one.TryClaimForDeliveryAsync(Id, None));
        await Assert.ThrowsAsync<SqlException>(() => other.TryClaimForDeliveryAsync(Id, None));

        Assert.InRange(tried, 2, 10);
        Assert.InRange(triedThere, 2, 10);
        Assert.Equal((tried + 1, triedThere + 1), (postgreSql.Statements.Count, sqlServer.Statements.Count));
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: a response by its id
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Asked for the correlation id and an order as well, the planner may read all that the correlation id has kept to find one
    /// response. So the statement asks for the ids alone, and the rest happens here: another id's response is left out, and the
    /// order is that of a page.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ResponsesAreFetchedByTheirIdsAlone()
    {
        var (first, second) = (new Guid("00000000-0000-0000-0000-000000000001"), new Guid("ffffffff-0000-0000-0000-000000000001"));
        await using var server = new PgServer
        {
            Respond = statement => Task.FromResult(!statement.Contains("envelope_json::text") ? PgServer.Reply.Command(statement.Sql) : PgServer.Reply.Rows(
                PostgreSqlMessage,
                [Id, "corr", "\"3\"", Stamp.AddSeconds(1), null, null, Stamp + Ttl],
                [second, "corr", "\"2\"", Stamp, Stamp, 4L, Stamp + Ttl],
                [Guid.NewGuid(), "Corr", "\"of another id\"", Stamp, null, null, Stamp + Ttl],
                [first, "corr", "\"1\"", Stamp, null, null, Stamp + Ttl]))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        var found = await sql.LoadMessagesByIdAsync("corr", [Id, first, second], None);

        Assert.Equal(["\"1\"", "\"2\"", "\"3\""], found.Select(static message => message.EnvelopeJson));
        Assert.Equal((Stamp, 4L), (found[1].AckedAtUtc!.Value, found[1].AckedSeq!.Value));
        var statement = Assert.Single(server.Statements).Sql;
        Assert.DoesNotMatch(@"WHERE[\s\S]*correlation_id", statement);
        Assert.DoesNotContain("ORDER BY", statement, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: what proves that notifications arrive
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A pooler in transaction mode gives a client the server connection of its last statement back, which has the LISTEN. It
    /// delivers a notification to whoever has just sent the NOTIFY, and those of other processes to nobody. A probe that the
    /// listen connection sends itself comes back as a rule, and the channel would trust a wake that never comes.
    /// </summary>
    [Fact]
    public async Task PostgreSql_BehindATransactionModePooler_TheListenIsNotEstablished()
    {
        await using var server = new FakePostgresWireServer
        {
            Respond = static (_, statement) => Task.FromResult(FakePostgresWireServer.Reply.CompleteEchoingNotify(statement) with { ToSenderOnly = true })
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        sql.ListenProbeTimeout = TimeSpan.FromSeconds(6); // Half of it is there to open the other connection.
        var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();

        var listen = sql.ExecuteListenAsync(static _ => Task.CompletedTask, stop.Token, () => established.TrySetResult());
        var first = await Task.WhenAny(listen, established.Task).WaitAsync(HangGuard);
        await stop.CancelAsync();
        var ended = await Record.ExceptionAsync(() => listen.WaitAsync(HangGuard));

        Assert.True(first == listen, "The LISTEN counts as established although no notification of another process can arrive.");
        Assert.Contains("delivery-probe notification", Assert.IsType<TimeoutException>(ended).Message, StringComparison.Ordinal);
        // It was sent as those of the others are: from another connection.
        var listener = Assert.Single(server.Statements, static statement => statement.Sql.StartsWith("LISTEN", StringComparison.Ordinal)).Connection;
        Assert.NotEqual(listener, Assert.Single(server.Statements, static statement => statement.Sql.StartsWith("NOTIFY", StringComparison.Ordinal)).Connection);
    }

    /// <summary>
    /// No other connection is to be had for the probe: the pool holds one, or all of them are in use. That says nothing about
    /// the notifications, so the listen connection sends the probe itself, and the LISTEN is not taken for one that fails.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WhereThePoolHasNoOtherConnection_TheListenConnectionProbesItself()
    {
        await using var server = new FakePostgresWireServer
        {
            Respond = static (_, statement) => Task.FromResult(FakePostgresWireServer.Reply.CompleteEchoingNotify(statement))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString("Maximum Pool Size=1"));
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();

        var listen = sql.ExecuteListenAsync(static _ => Task.CompletedTask, stop.Token, () => established.TrySetResult());
        try
        {
            Assert.Same(established.Task, await Task.WhenAny(established.Task, listen).WaitAsync(HangGuard));
        }
        finally
        {
            await stop.CancelAsync();
            await Record.ExceptionAsync(() => listen.WaitAsync(HangGuard));
        }
    }

    /// <summary>
    /// The probe waits for a connection that is not to be had. The notifications of other processes arrive meanwhile, and none
    /// of them has to wait with it.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WhileTheProbeWaitsForAConnection_TheNotificationsOfOthersAreHandedOn()
    {
        var listens = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var server = new FakePostgresWireServer
        {
            Respond = (_, statement) =>
            {
                if (statement.StartsWith("LISTEN", StringComparison.Ordinal))
                    listens.TrySetResult();
                return Task.FromResult(FakePostgresWireServer.Reply.CompleteEchoingNotify(statement));
            }
        };
        await using var host = NpgsqlDataSource.Create(server.ConnectionString("Maximum Pool Size=1"));
        var sql = Created(new PostgreSqlChannelSql(host, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        sql.ListenProbeTimeout = TimeSpan.FromMinutes(10); // It gives the other connection up long after this test.
        var woken = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();

        var listen = sql.ExecuteListenAsync(
            payload =>
            {
                woken.TrySetResult(payload);
                return Task.CompletedTask;
            },
            stop.Token);
        try
        {
            await listens.Task.WaitAsync(HangGuard);
            await using var otherHost = NpgsqlDataSource.Create(server.ConnectionString());
            while (!woken.Task.IsCompleted)
            {
                // Again until the LISTEN counts, which is a moment after the server has seen it.
                await using var publish = otherHost.CreateCommand($"NOTIFY \"{sql.NotificationChannel}\", 'corr'");
                await publish.ExecuteNonQueryAsync();
                await Task.WhenAny(woken.Task, Task.Delay(50));
                Assert.True(server.Statements.Count < 600, "The notifications wait for the probe.");
            }
        }
        finally
        {
            await stop.CancelAsync();
            await Record.ExceptionAsync(() => listen.WaitAsync(HangGuard));
        }

        Assert.Equal("corr", await woken.Task);
    }

    /// <summary>The probe takes the way of every other notification. Theirs are handed on as wakes, and its own is not.</summary>
    [Fact]
    public async Task PostgreSql_ANotificationOfAnotherProcess_IsHandedOn_AndTheProbeIsNot()
    {
        await using var server = new FakePostgresWireServer
        {
            Respond = static (_, statement) => Task.FromResult(FakePostgresWireServer.Reply.CompleteEchoingNotify(statement))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        var heard = new ConcurrentQueue<string?>();
        var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var woken = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();

        var listen = sql.ExecuteListenAsync(
            payload =>
            {
                heard.Enqueue(payload);
                woken.TrySetResult();
                return Task.CompletedTask;
            },
            stop.Token,
            () => established.TrySetResult());
        try
        {
            await established.Task.WaitAsync(HangGuard);
            await using (var publish = dataSource.CreateCommand($"NOTIFY \"{sql.NotificationChannel}\", 'corr'"))
                await publish.ExecuteNonQueryAsync();
            await woken.Task.WaitAsync(HangGuard);
        }
        finally
        {
            await stop.CancelAsync();
            await Record.ExceptionAsync(() => listen.WaitAsync(HangGuard));
        }

        Assert.Equal(["corr"], heard);
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: a large response
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Asked for a text at once, SqlClient starts over with every packet of the row, and the time grows with the square of the
    /// text's size. So envelopes and registrations are read through the shared stream reader, and each arrives whole, with the
    /// columns behind it.
    /// </summary>
    [Fact]
    public async Task SqlServer_AResponseOfManyPackets_IsReadAsAStream()
    {
        foreach (var method in new[] { "ReadMessagesAsync", "LoadRecoveryStatesAsync", "ScanRecoveryStateJsonAsync" })
            Assert.True(ReadsAStream(method), $"{method} takes the text from its row at once.");

        var large = "\"" + string.Concat(Enumerable.Range(0, 60_000).Select(static number => number + ",")) + "\"";
        await using var server = new SqlServer
        {
            Respond = statement => Task.FromResult(
                statement.Contains("SELECT id, correlation_id, envelope_json") ? SqlServer.Reply.Rows(
                    SqlServerMessage,
                    [Id, "corr", large, Stamp, Stamp.AddSeconds(1), 7L, Stamp + Ttl],
                    [Guid.NewGuid(), "corr", null, Stamp.AddSeconds(2), null, null, Stamp + Ttl])
                : statement.Contains("SELECT state_json") ? WithTheAnswerThatItTakesWrites(statement, SqlServer.Reply.Rows([("state_json", SqlServer.Type.NVarCharMax)], [large], ["{}"]))
                : Works(statement))
        };
        var sql = WithoutCleanUps(Created(SqlServerStore(server)));

        foreach (var messages in new[] { await sql.LoadMessagesAsync("corr", Stamp, 16, null, null, None), await sql.LoadMessagesByIdAsync("corr", [Id], None) })
        {
            Assert.Equal(2, messages.Count);
            Assert.Equal((Id, "corr", large, Stamp, Stamp.AddSeconds(1), 7L),
                (messages[0].Id, messages[0].CorrelationId, messages[0].EnvelopeJson, messages[0].CreatedAtUtc, messages[0].AckedAtUtc!.Value, messages[0].AckedSeq!.Value));
            Assert.Equal((null, Stamp.AddSeconds(2), null, null), (messages[1].EnvelopeJson, messages[1].CreatedAtUtc, messages[1].AckedAtUtc, messages[1].AckedSeq));
        }

        Assert.Equal([large, "{}"], await sql.LoadRecoveryStatesAsync("corr", None));
        var scanned = new List<string>();
        await foreach (var state in sql.ScanRecoveryStateJsonAsync(None))
            scanned.Add(state);
        Assert.Equal([large, "{}"], scanned);

        // The method's own code or that of a lambda in it.
        static bool ReadsAStream(string method)
            => Bodies(typeof(SqlServerChannelSql))
                .Where(body => body.DeclaringType!.FullName!.Contains(method, StringComparison.Ordinal))
                .SelectMany(SqlServerTransportStorePruneTests.Decode)
                .Any(static instruction => instruction.Operand is MethodBase { Name: "ReadAsync", DeclaringType.Name: "SqlServerLargeText" });

        static IEnumerable<MethodBase> Bodies(Type type)
        {
            const BindingFlags all = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
            return type.GetMethods(all).Where(static method => method.GetMethodBody() is not null)
                .Concat(type.GetNestedTypes(all).SelectMany(Bodies));
        }
    }

    /// <summary>SqlClient decrypts a column only for a reader that takes it as a whole, and throws for one that streams it.</summary>
    [Theory]
    [InlineData("", CommandBehavior.SequentialAccess)]
    [InlineData(";Column Encryption Setting=Enabled", CommandBehavior.Default)]
    public void SqlServer_AnEncryptedColumn_IsReadAsAWhole(string setting, CommandBehavior expected)
    {
        var sql = new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = "Server=unused;Database=unused" + setting }));

        var behavior = typeof(SqlServerChannelSql).GetFields(BindingFlags.Instance | BindingFlags.NonPublic).Where(static field => field.FieldType == typeof(CommandBehavior)).ToArray();

        Assert.Equal(expected, Assert.Single(behavior).GetValue(sql));
    }

    private static SqlServer.Reply WithTheAnswerThatItTakesWrites(SqlServer.Statement statement, SqlServer.Reply reply)
        => statement.Contains("DATABASEPROPERTYEX")
            ? reply with { Results = [.. reply.Results, .. SqlServer.Reply.Rows([("read_only", SqlServer.Type.Bit)], [false]).Results] }
            : reply;

    // ---------------------------------------------------------------------------------------
    // SQL Server: the first use of a finished schema
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The lock that serializes the creation of a schema is one for all hosts. An ordinary start finds nothing to create, and
    /// one that asked for the lock all the same would wait for a host that stands still while it holds it, until the command's
    /// limit, again and again.
    /// </summary>
    [Fact]
    public async Task SqlServer_AFinishedSchema_IsUsedWithoutItsLock()
    {
        await using var server = new SqlServer();
        var sql = SqlServerStore(server);
        var catalog = new FinishedSchema(sql);
        server.Respond = catalog.RespondAsync;

        Assert.Equal(1L, await sql.CountActiveSubscribersAsync("corr", None).WaitAsync(HangGuard));

        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("sp_getapplock"));
        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("CREATE "));
        // It is checked all the same, once.
        Assert.Single(server.Statements, static statement => statement.Contains("c.max_length"));
        await sql.CountActiveSubscribersAsync("corr", None);
        Assert.Single(server.Statements, static statement => statement.Contains("c.max_length"));
    }

    /// <summary>What is missing is created as before, under the lock: a table, a column, the sequence or one of the indexes.</summary>
    [Theory]
    [InlineData("table")]
    [InlineData("column")]
    [InlineData("sequence")]
    [InlineData("index")]
    public async Task SqlServer_ASchemaThatLacksSomething_IsCompletedUnderItsLock(string lacks)
    {
        await using var server = new SqlServer();
        var sql = SqlServerStore(server);
        var catalog = new FinishedSchema(sql) { Lacks = lacks };
        server.Respond = catalog.RespondAsync;

        Assert.Equal(1L, await sql.CountActiveSubscribersAsync("corr", None).WaitAsync(HangGuard));

        var statements = server.Statements.ToList();
        var locked = statements.FindIndex(static statement => statement.Contains("sp_getapplock"));
        var created = statements.FindIndex(static statement => statement.Contains("CREATE TABLE"));
        Assert.True(locked >= 0 && locked < created, $"The lock is statement {locked}, the script statement {created}.");
    }

    /// <summary>
    /// An audit trigger on the responses. Every insert and every claim reads what it has changed from its OUTPUT clause, which
    /// SQL Server refuses there (334): the host would start, and no response could be stored. So the first use says it, whoever
    /// manages the schema.
    /// </summary>
    [Theory]
    [InlineData("INSERT", true)]
    [InlineData("INSERT", false)]
    [InlineData("UPDATE", true)]
    [InlineData("UPDATE", false)]
    public async Task SqlServer_ATriggerOnTheResponses_IsRefusedAtTheFirstUse(string action, bool autoCreateSchema)
    {
        await using var server = new SqlServer();
        var sql = SqlServerStore(server, autoCreateSchema);
        var catalog = new FinishedSchema(sql);
        catalog.Objects.Triggers.Add(("asyncresponse_channel_messages", "audit_responses", action));
        server.Respond = catalog.RespondAsync;

        var refused = await Record.ExceptionAsync(() => sql.CountActiveSubscribersAsync("corr", None).WaitAsync(HangGuard));

        Assert.True(refused is not null, "The first use accepts the table.");
        Assert.Contains("'dbo.asyncresponse_channel_messages' has the enabled trigger 'audit_responses' for " + action, Assert.IsType<InvalidOperationException>(refused).Message, StringComparison.Ordinal);
    }

    /// <summary>Whatever fires for deletes of responses, or on the other two tables, is none of the channel's business.</summary>
    [Theory]
    [InlineData("asyncresponse_channel_messages", "DELETE")]
    [InlineData("asyncresponse_channel_subscribers", "UPDATE")]
    [InlineData("asyncresponse_recovery_state", "INSERT")]
    public async Task SqlServer_ATriggerThatDoesNoHarm_IsAccepted(string table, string action)
    {
        await using var server = new SqlServer();
        var sql = SqlServerStore(server);
        var catalog = new FinishedSchema(sql);
        catalog.Objects.Triggers.Add((table, "audit_rows", action));
        server.Respond = catalog.RespondAsync;

        Assert.Equal(1L, await sql.CountActiveSubscribersAsync("corr", None).WaitAsync(HangGuard));
    }

    /// <summary>The channel's schema as it declares it, or without one of its parts until the script has run.</summary>
    private sealed class FinishedSchema(SqlServerChannelSql sql)
    {
        public ScriptedSqlServerCatalog Objects { get; } = ScriptedSqlServerCatalog.With(
            (Array)typeof(SqlServerChannelSql).GetMethod("ExpectedObjects", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(sql, null)!);

        /// <summary>What the look finds missing.</summary>
        public string? Lacks { get; set; }

        public Task<SqlServer.Reply> RespondAsync(SqlServer.Statement statement) => Task.FromResult(Respond(statement));

        private SqlServer.Reply Respond(SqlServer.Statement statement)
        {
            if (statement.Contains("CREATE TABLE"))
            {
                Lacks = null;
                return SqlServer.Reply.Affected(0);
            }

            if (statement.Contains("COL_LENGTH("))
            {
                return SqlServer.Reply.Rows(
                    [
                        ("column", SqlServer.Type.Int), ("sequence", SqlServer.Type.Int), ("recovery", SqlServer.Type.Int),
                        ("messages", SqlServer.Type.Int), ("subscribers", SqlServer.Type.Int)
                    ],
                    [Lacks == "column" ? 0 : 1, Lacks == "sequence" ? 0 : 1, 1, 1, Lacks == "table" ? 0 : 1]);
            }

            if (statement.Contains("SELECT COUNT(*) FROM sys.indexes"))
                return SqlServer.Reply.Rows([("", SqlServer.Type.Int)], [Lacks == "index" ? Objects.Indexes.Count - 1 : Objects.Indexes.Count]);

            return Objects.Answer(statement) ?? Works(statement);
        }
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: the change stream
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The application's connection string names <c>readConcernLevel=local</c>, the server's own default. A change stream runs
    /// at majority alone: unset, the concern is raised, and named otherwise it is refused, on every attempt.
    /// </summary>
    [Fact]
    public async Task MongoDb_TheChangeStream_ReadsAtMajority_WhateverTheApplicationHasNamed()
    {
        var asConfigured = new Mock<IMongoCollection<MongoChannelMessageDocument>>(MockBehavior.Loose).SelfPinning();
        var atMajority = new Mock<IMongoCollection<MongoChannelMessageDocument>>(MockBehavior.Loose).SelfPinning();
        // After SelfPinning, so that it counts for this concern (the last setup wins).
        asConfigured.Setup(collection => collection.WithReadConcern(ReadConcern.Majority)).Returns(atMajority.Object);
        Watched(asConfigured).ThrowsAsync(new MongoException("Command aggregate does not support { readConcern: { level: \"local\" } }"));
        var ended = new Mock<IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>>>();
        ended.Setup(cursor => cursor.MoveNextAsync(It.IsAny<CancellationToken>())).ReturnsAsync(false);
        Watched(atMajority).ReturnsAsync(ended.Object);
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose);
        database.SetupGet(d => d.DatabaseNamespace).Returns(new DatabaseNamespace("r71"));
        database.SetupGet(d => d.Client).Returns(Mock.Of<IMongoClient>(client => client.Settings == MongoClientSettings.FromConnectionString("mongodb://localhost:27017")));
        database.Setup(d => d.GetCollection<MongoChannelMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>())).Returns(asConfigured.Object);
        database.Setup(d => d.GetCollection<MongoRecoveryStateDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(new Mock<IMongoCollection<MongoRecoveryStateDocument>>(MockBehavior.Loose).SelfPinning().Object);
        database.Setup(d => d.GetCollection<MongoChannelSubscriberDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(new Mock<IMongoCollection<MongoChannelSubscriberDocument>>(MockBehavior.Loose).SelfPinning().Object);
        database.Setup(d => d.GetCollection<BsonDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning().Object);
        using var store = Created(new MongoDbChannelStore(database.Object, Options.Create(new MongoDbAsyncResponseChannelOptions())));
        var opened = false;

        await store.WatchMessagesAsync(static _ => Task.CompletedTask, None, () => opened = true).WaitAsync(HangGuard);

        Assert.True(opened);

        static Moq.Language.Flow.ISetup<IMongoCollection<MongoChannelMessageDocument>, Task<IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>>>> Watched(
            Mock<IMongoCollection<MongoChannelMessageDocument>> collection)
            => collection.Setup(c => c.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()));
    }

    // ---------------------------------------------------------------------------------------
    // What the pages recommend
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// <c>No Reset On Close</c> leaves what one request has set for its session (a role, the tenant of row-level security) to
    /// the next. The data source may be the application's own, so no page and no sample puts it into a connection string, and
    /// where a page names it, it names that price.
    /// </summary>
    [Fact]
    public void NoPageRecommendsToKeepWhatARequestHasSetForItsSession()
    {
        var root = FindRepoRoot();
        // docs/archive has old texts as they were. Nobody copies from them.
        var pages = Directory.GetFiles(Path.Combine(root, "docs"), "*.md").Append(Path.Combine(root, "README.md"));
        foreach (var page in pages)
        {
            foreach (var line in File.ReadLines(page).Where(static line => Regex.IsMatch(line, "No ?Reset ?On ?Close", RegexOptions.IgnoreCase)))
            {
                Assert.DoesNotMatch("(?i)No ?Reset ?On ?Close=true;|;No ?Reset ?On ?Close", line);
                Assert.True(
                    line.Contains("session", StringComparison.OrdinalIgnoreCase) || line.Contains("Do not set", StringComparison.Ordinal),
                    $"{Path.GetFileName(page)}: {line}");
            }
        }

        Assert.DoesNotContain("NoResetOnClose = true", File.ReadAllText(Path.Combine(root, "samples", "AsyncResponse.Sample", "Program.cs")), StringComparison.Ordinal);
    }

    /// <summary>
    /// What a data source has to support for the channel, the transport and the flow store: on the slim builder made for native
    /// AOT, arrays have to be asked for.
    /// </summary>
    [Theory]
    [InlineData("postgresql.md")]
    [InlineData("aot.md")]
    public void ThePagesSayWhatASlimDataSourceNeeds(string page)
    {
        var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "docs", page));

        Assert.Contains("NpgsqlSlimDataSourceBuilder", text, StringComparison.Ordinal);
        Assert.Contains("EnableArrays()", text, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    private static RecoveryState Registration() => new() { CorrelationId = "corr", RegistrationId = Id };

    /// <summary>A pool of the test's own: SqlClient keeps one per connection string for the whole process.</summary>
    private static SqlServerChannelSql SqlServerStore(SqlServer server, bool autoCreateSchema = true)
        => new(Options.Create(new SqlServerAsyncResponseChannelOptions
        {
            ConnectionString = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round71-{Guid.NewGuid():N}" }.ConnectionString,
            AutoCreateSchema = autoCreateSchema
        }));

    /// <summary>Marks a store's one-time schema work as done, so the scripted server sees only the statements under test.</summary>
    private static T Created<T>(T store) where T : class
    {
        typeof(T).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);
        return store;
    }

    /// <summary>Marks the clean-ups that ride on a store's first operations as made just now.</summary>
    private static T WithoutCleanUps<T>(T store) where T : class
    {
        foreach (var field in typeof(T).GetFields(BindingFlags.Instance | BindingFlags.NonPublic).Where(static field => field.Name.EndsWith("PruneTicks", StringComparison.Ordinal)))
            field.SetValue(store, Stopwatch.GetTimestamp());
        return store;
    }

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
            directory = directory.Parent;
        return directory?.FullName ?? throw new InvalidOperationException("AsyncResponse.slnx is not above the test's directory.");
    }
}
