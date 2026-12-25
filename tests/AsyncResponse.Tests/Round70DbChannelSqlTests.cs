using System.Diagnostics;
using System.Reflection;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using SqlServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The stores behind the PostgreSQL and SQL Server channels: on connections that lead to a former primary, at
/// a first use that fails, how SQL Server is made to write the rows of waiters, and the notification channel of a
/// schema. They run against scripted wire servers; <c>Round70DbChannelSqlIntegrationTests</c> uses real ones.
/// </summary>
public sealed class Round70DbChannelSqlTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly DateTimeOffset Stamp = new(2026, 12, 24, 12, 0, 0, TimeSpan.Zero);

    // ---------------------------------------------------------------------------------------
    // A former primary refuses a write
    // ---------------------------------------------------------------------------------------

    private static readonly Dictionary<string, Func<PostgreSqlChannelSql, Task>> PostgreSqlOperations = new()
    {
        [nameof(PostgreSqlChannelSql.EnsureCreatedAsync)] = sql => sql.EnsureCreatedAsync(),
        [nameof(PostgreSqlChannelSql.SaveRecoveryStateAsync)] = sql => sql.SaveRecoveryStateAsync("corr", Registration(), Ttl, CancellationToken.None),
        [nameof(PostgreSqlChannelSql.LoadRecoveryStatesAsync)] = sql => sql.LoadRecoveryStatesAsync("corr", CancellationToken.None),
        [nameof(PostgreSqlChannelSql.DeleteRecoveryStateAsync)] = sql => sql.DeleteRecoveryStateAsync("corr", Guid.NewGuid(), CancellationToken.None),
        [nameof(PostgreSqlChannelSql.ScanRecoveryStateJsonAsync)] = sql => ReadThroughAsync(sql.ScanRecoveryStateJsonAsync(CancellationToken.None)),
        [nameof(PostgreSqlChannelSql.InsertMessageAsync)] = sql => sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Ttl, CancellationToken.None),
        [nameof(PostgreSqlChannelSql.LoadMessagesAsync)] = sql => sql.LoadMessagesAsync("corr", Stamp, 16, null, null, CancellationToken.None),
        [nameof(PostgreSqlChannelSql.LoadFirstPagesAsync)] = sql => sql.LoadFirstPagesAsync([("corr", Stamp, false)], 16, CancellationToken.None),
        [nameof(PostgreSqlChannelSql.LoadMessagesByIdAsync)] = sql => sql.LoadMessagesByIdAsync("corr", [Guid.NewGuid()], CancellationToken.None),
        [nameof(PostgreSqlChannelSql.TryClaimForDeliveryAsync)] = sql => sql.TryClaimForDeliveryAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(PostgreSqlChannelSql.TryClaimForRecoveryAsync)] = sql => sql.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(PostgreSqlChannelSql.MessageExistsAsync)] = sql => sql.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(PostgreSqlChannelSql.GetSubscriptionStartAsync)] = sql => sql.GetSubscriptionStartAsync(CancellationToken.None),
        [nameof(PostgreSqlChannelSql.GetServerTimeUtcAsync)] = sql => sql.GetServerTimeUtcAsync(CancellationToken.None),
        [nameof(PostgreSqlChannelSql.IsMessageAcknowledgedAsync)] = sql => sql.IsMessageAcknowledgedAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(PostgreSqlChannelSql.UpsertSubscriberAsync)] = sql => sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Ttl, CancellationToken.None),
        [nameof(PostgreSqlChannelSql.HeartbeatSubscribersAsync)] = sql => sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Ttl, CancellationToken.None),
        [nameof(PostgreSqlChannelSql.DeleteSubscriberAsync)] = sql => sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None),
        [nameof(PostgreSqlChannelSql.CountActiveSubscribersAsync)] = sql => sql.CountActiveSubscribersAsync("corr", CancellationToken.None),
        [nameof(PostgreSqlChannelSql.ExecuteListenAsync)] = sql => sql.ExecuteListenAsync(_ => Task.CompletedTask, CancellationToken.None)
    };

    private static readonly Dictionary<string, Func<SqlServerChannelSql, Task>> SqlServerOperations = new()
    {
        [nameof(SqlServerChannelSql.EnsureCreatedAsync)] = sql => sql.EnsureCreatedAsync(),
        [nameof(SqlServerChannelSql.SaveRecoveryStateAsync)] = sql => sql.SaveRecoveryStateAsync("corr", Registration(), Ttl, CancellationToken.None),
        [nameof(SqlServerChannelSql.LoadRecoveryStatesAsync)] = sql => sql.LoadRecoveryStatesAsync("corr", CancellationToken.None),
        [nameof(SqlServerChannelSql.DeleteRecoveryStateAsync)] = sql => sql.DeleteRecoveryStateAsync("corr", Guid.NewGuid(), CancellationToken.None),
        [nameof(SqlServerChannelSql.ScanRecoveryStateJsonAsync)] = sql => ReadThroughAsync(sql.ScanRecoveryStateJsonAsync(CancellationToken.None)),
        [nameof(SqlServerChannelSql.InsertMessageAsync)] = sql => sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Ttl, CancellationToken.None),
        [nameof(SqlServerChannelSql.LoadMessagesAsync)] = sql => sql.LoadMessagesAsync("corr", Stamp, 16, null, null, CancellationToken.None),
        [nameof(SqlServerChannelSql.LoadFirstPagesAsync)] = sql => sql.LoadFirstPagesAsync([("corr", Stamp, false)], 16, CancellationToken.None),
        [nameof(SqlServerChannelSql.LoadMessagesByIdAsync)] = sql => sql.LoadMessagesByIdAsync("corr", [Guid.NewGuid()], CancellationToken.None),
        [nameof(SqlServerChannelSql.TryClaimForDeliveryAsync)] = sql => sql.TryClaimForDeliveryAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(SqlServerChannelSql.TryClaimForRecoveryAsync)] = sql => sql.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(SqlServerChannelSql.MessageExistsAsync)] = sql => sql.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(SqlServerChannelSql.GetSubscriptionStartAsync)] = sql => sql.GetSubscriptionStartAsync(CancellationToken.None),
        [nameof(SqlServerChannelSql.GetServerTimeUtcAsync)] = sql => sql.GetServerTimeUtcAsync(CancellationToken.None),
        [nameof(SqlServerChannelSql.IsMessageAcknowledgedAsync)] = sql => sql.IsMessageAcknowledgedAsync(Guid.NewGuid(), CancellationToken.None),
        [nameof(SqlServerChannelSql.UpsertSubscriberAsync)] = sql => sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Ttl, CancellationToken.None),
        [nameof(SqlServerChannelSql.HeartbeatSubscribersAsync)] = sql => sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Ttl, CancellationToken.None),
        [nameof(SqlServerChannelSql.DeleteSubscriberAsync)] = sql => sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None),
        [nameof(SqlServerChannelSql.CountActiveSubscribersAsync)] = sql => sql.CountActiveSubscribersAsync("corr", CancellationToken.None)
    };

    public static TheoryData<string> PostgreSqlOperationNames => [.. PostgreSqlOperations.Keys];

    public static TheoryData<string> SqlServerOperationNames => [.. SqlServerOperations.Keys];

    /// <summary>A new operation has to be added to the lists above, or nothing says how it takes a former primary.</summary>
    [Fact]
    public void TheListsOfOperations_AreComplete()
    {
        Assert.Equal(Operations(typeof(PostgreSqlChannelSql)), PostgreSqlOperations.Keys.Order(StringComparer.Ordinal));
        Assert.Equal(Operations(typeof(SqlServerChannelSql)), SqlServerOperations.Keys.Order(StringComparer.Ordinal));

        static IEnumerable<string> Operations(Type store)
            => store.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
                .Where(method => typeof(Task).IsAssignableFrom(method.ReturnType) || method.ReturnType == typeof(IAsyncEnumerable<string>))
                .Select(method => method.Name)
                .Order(StringComparer.Ordinal);
    }

    /// <summary>
    /// The pool's first connection was opened before the server's name moved and leads to the former primary.
    /// Reads go on working on it, so nothing but a refused write shows it, and that may be any of them: a
    /// process that only waits begins with the draw of a sequence number or a <c>LISTEN</c>. Whichever it is, the
    /// next connection has to be a new one.
    /// </summary>
    [Theory]
    [MemberData(nameof(PostgreSqlOperationNames))]
    public async Task PostgreSql_AnyStatementRefusedAsReadOnly_EmptiesThePool(string operation)
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(statement.Session == 1
                ? PgServer.Reply.Error("25006", "cannot execute this in a read-only transaction")
                : PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()));
        if (operation != nameof(PostgreSqlChannelSql.EnsureCreatedAsync))
            Created(sql);
        sql.ListenProbeTimeout = TimeSpan.FromMilliseconds(50);

        await Record.ExceptionAsync(() => PostgreSqlOperations[operation](sql).WaitAsync(HangGuard));
        await using (var next = dataSource.CreateCommand("SELECT 1"))
            await next.ExecuteNonQueryAsync();

        Assert.Equal(1, server.Statements[0].Session);
        Assert.NotEqual(1, server.Statements[^1].Session);
    }

    /// <inheritdoc cref="PostgreSql_AnyStatementRefusedAsReadOnly_EmptiesThePool"/>
    [Theory]
    [MemberData(nameof(SqlServerOperationNames))]
    public async Task SqlServer_AnyStatementRefusedAsReadOnly_EmptiesThePool(string operation)
    {
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        // Whoever logged in first is on the former primary.
        server.Respond = _ => Task.FromResult(logins() == 1 ? ReadOnlyDatabase() : SqlServer.Reply.Affected(0));
        var sql = SqlServerStore(server, autoCreateSchema: false);
        if (operation != nameof(SqlServerChannelSql.EnsureCreatedAsync))
            Created(sql);

        await Record.ExceptionAsync(() => SqlServerOperations[operation](sql).WaitAsync(HangGuard));
        var next = await Record.ExceptionAsync(() => Created(sql).DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None));

        Assert.Null(next);
        Assert.Equal(2, logins());
    }

    // ---------------------------------------------------------------------------------------
    // A former primary answers a question
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Answers on which a publish ends or gives a response away. A server that takes no writes may lack the rows
    /// of the last seconds, and one that lost the others' history may have rows nobody else has.
    /// </summary>
    public static TheoryData<string> AnswersOnlyThePrimaryCanGive =>
        ["nobody waits", "no registration", "one registration", "no such response", "the response is stored"];

    /// <summary>
    /// Taken for an answer, "nobody waits" and "no registration" together get the response acknowledged and
    /// lost, while its waiter is registered on the new primary. So the question fails as an outage does, and is
    /// asked again on a new connection.
    /// </summary>
    [Theory]
    [MemberData(nameof(AnswersOnlyThePrimaryCanGive))]
    public async Task PostgreSql_AnAnswerOfAServerThatTakesNoWrites_IsNone(string answer)
    {
        await using var server = new PgServer { Respond = statement => Task.FromResult(PostgreSqlAnswer(statement, answer, readOnly: statement.Session == 1)) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        var refused = await Record.ExceptionAsync(() => AskAsync(sql, answer));
        Assert.True(refused is not null, $"The former primary was believed: {answer}.");
        Assert.True(PostgreSqlChannelSql.IsTransient(refused), refused.ToString());
        Assert.Contains("takes no writes", refused.Message, StringComparison.Ordinal);

        Assert.Equal(answer, await AskAsync(sql, answer));
        Assert.NotEqual(1, server.Statements[^1].Session);
    }

    /// <inheritdoc cref="PostgreSql_AnAnswerOfAServerThatTakesNoWrites_IsNone"/>
    [Theory]
    [MemberData(nameof(AnswersOnlyThePrimaryCanGive))]
    public async Task SqlServer_AnAnswerOfADatabaseThatTakesNoWrites_IsNone(string answer)
    {
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        server.Respond = statement => Task.FromResult(SqlServerAnswer(statement, answer, readOnly: logins() == 1));
        var sql = Created(SqlServerStore(server));

        var refused = await Record.ExceptionAsync(() => AskAsync(sql, answer));
        Assert.True(refused is not null, $"The former primary was believed: {answer}.");
        Assert.True(SqlServerChannelSql.IsTransient(refused), refused.ToString());
        Assert.Contains("takes no writes", refused.Message, StringComparison.Ordinal);

        Assert.Equal(answer, await AskAsync(sql, answer));
        Assert.Equal(2, logins());
    }

    /// <summary>A waiter that was counted needs no proof: the insert that follows is refused by itself, or finds the primary.</summary>
    [Fact]
    public async Task ACountOfSomebody_IsBelievedOfAnyServer()
    {
        const string answer = "somebody waits";
        await using var postgreSql = new PgServer { Respond = statement => Task.FromResult(PostgreSqlAnswer(statement, answer, readOnly: true)) };
        await using var dataSource = NpgsqlDataSource.Create(postgreSql.ConnectionString());
        await using var sqlServer = new SqlServer { Respond = statement => Task.FromResult(SqlServerAnswer(statement, answer, readOnly: true)) };

        Assert.Equal(answer, await AskAsync(Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()))), answer));
        Assert.Equal(answer, await AskAsync(Created(SqlServerStore(sqlServer)), answer));
    }

    /// <summary>
    /// The whole channel: the waiter is registered on the new primary, and the publisher's pooled connection leads to
    /// the old one, which has not received the waiter's rows. The publish asks again, on a connection to the new one,
    /// and reaches the waiter. Given up instead, a job that publishes its own response would be run again.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AResponseForWhichAStandbyKnowsNobody_IsNotGivenUp()
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(
                statement.Contains("WITH inserted AS") ? PgServer.Reply.Rows([("created_at", PgServer.TimestampTz), ("pg_notify", PgServer.Text)], [Stamp, null])
                : statement.Contains("SELECT acked_at IS NOT NULL") ? PgServer.Reply.Rows([("acked", PgServer.Bool)], [true])
                : PostgreSqlAnswer(statement, statement.Session == 1 ? "nobody waits" : "somebody waits", readOnly: statement.Session == 1))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        await using var services = Channel(collection => collection.AddSingleton(dataSource), builder => builder.WithPostgreSqlChannel());
        Created(services.GetRequiredService<PostgreSqlChannelSql>());

        await PublishOnceAsync(services);

        Assert.NotEqual(1, Assert.Single(server.Statements, static statement => statement.Contains("WITH inserted AS")).Session);
    }

    /// <inheritdoc cref="PostgreSql_AResponseForWhichAStandbyKnowsNobody_IsNotGivenUp"/>
    [Fact]
    public async Task SqlServer_AResponseForWhichAReadableSecondaryKnowsNobody_IsNotGivenUp()
    {
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        server.Respond = statement => Task.FromResult(
            statement.Contains("OUTPUT inserted.created_at") ? SqlServer.Reply.Rows([("created_at", SqlServer.Type.DateTime2)], [Stamp])
            : statement.Contains("acked_at IS NOT NULL THEN 1") ? SqlServer.Reply.Rows([("acked", SqlServer.Type.Bit)], [true])
            : SqlServerAnswer(statement, logins() == 1 ? "nobody waits" : "somebody waits", readOnly: logins() == 1));
        await using var services = Channel(_ => { }, builder => builder.WithSqlServerChannel(options => options.ConnectionString = Pooled(server)));
        Created(services.GetRequiredService<SqlServerChannelSql>());

        await PublishOnceAsync(services);

        Assert.Single(server.Statements, static statement => statement.Contains("OUTPUT inserted.created_at"));
    }

    private static Task PublishOnceAsync(IServiceProvider services)
        => services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Status = 2 }, "corr").WaitAsync(HangGuard);

    public sealed class Answer : IAsyncResponsePayload
    {
        public int Status { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    private static ServiceProvider Channel(Action<IServiceCollection> register, Action<AsyncResponseRegistrationBuilder> configure)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        register(services);
        configure(services.AddAsyncResponse());
        return services.BuildServiceProvider();
    }

    private static async Task<string> AskAsync(PostgreSqlChannelSql sql, string about) => about switch
    {
        "nobody waits" or "somebody waits" => Waits(await sql.CountActiveSubscribersAsync("corr", CancellationToken.None)),
        "no registration" or "one registration" => Registrations(await sql.LoadRecoveryStatesAsync("corr", CancellationToken.None)),
        _ => IsStored(await sql.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None))
    };

    private static async Task<string> AskAsync(SqlServerChannelSql sql, string about) => about switch
    {
        "nobody waits" or "somebody waits" => Waits(await sql.CountActiveSubscribersAsync("corr", CancellationToken.None)),
        "no registration" or "one registration" => Registrations(await sql.LoadRecoveryStatesAsync("corr", CancellationToken.None)),
        _ => IsStored(await sql.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None))
    };

    private static string Waits(long count) => count == 0 ? "nobody waits" : "somebody waits";

    private static string Registrations(IReadOnlyList<string> found) => found.Count == 0 ? "no registration" : "one registration";

    private static string IsStored(bool found) => found ? "the response is stored" : "no such response";

    private static PgServer.Reply PostgreSqlAnswer(PgServer.Statement statement, string answer, bool readOnly)
        => statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("read_only", PgServer.Bool)], [readOnly])
            : statement.Contains("count(*)") ? PgServer.Reply.Rows([("count", PgServer.Int8)], [answer == "somebody waits" ? 1L : 0L])
            : statement.Contains("SELECT state_json") ? PgServer.Reply.Rows([("state_json", PgServer.Text)], answer == "one registration" ? [["{}"]] : [])
            : statement.Contains("SELECT 1 FROM") ? PgServer.Reply.Rows([("found", PgServer.Int4)], answer == "the response is stored" ? [[1]] : [])
            : PgServer.Reply.Command(statement.Sql); // The clean-ups: let through, so that the question is what meets the former primary.

    private static SqlServer.Reply SqlServerAnswer(SqlServer.Statement statement, string answer, bool readOnly)
    {
        var reply = statement.Contains("COUNT_BIG") ? SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [answer == "somebody waits" ? 1L : 0L])
            : statement.Contains("SELECT state_json") ? SqlServer.Reply.Rows([("state_json", SqlServer.Type.NVarCharMax)], answer == "one registration" ? [["{}"]] : [])
            : statement.Contains("SELECT 1 FROM") ? SqlServer.Reply.Rows([("found", SqlServer.Type.Int)], answer == "the response is stored" ? [[1]] : [])
            : SqlServer.Reply.Affected(0);
        return From(statement, reply, readOnly);
    }

    /// <summary>The reply, and behind it, for a statement that asks for that, whether the server takes writes.</summary>
    private static SqlServer.Reply From(SqlServer.Statement statement, SqlServer.Reply reply, bool readOnly)
        => statement.Contains("DATABASEPROPERTYEX")
            ? reply with { Results = [.. reply.Results, .. SqlServer.Reply.Rows([("read_only", SqlServer.Type.Bit)], [readOnly]).Results] }
            : reply;

    // ---------------------------------------------------------------------------------------
    // A former primary does not find the row of a write
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Nobody repeats the deletes of a finished wait. One that has met a former primary goes to the new one: a registration
    /// that stays is reported as stuck for up to seven days, and a late copy of the response runs its callback. SQL Server
    /// refuses the delete only when it has the row (3906). One that lags behind finds none, and reports no error.
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task SqlServer_ADeleteThatMeetsAFormerPrimary_GoesToTheNewOne(bool registration, bool hasTheRow)
    {
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        server.Respond = statement => Task.FromResult(logins() > 1 ? From(statement, Deleted(statement, 1), readOnly: false)
            : hasTheRow ? ReadOnlyDatabase()
            : From(statement, Deleted(statement, 0), readOnly: true));
        var sql = Created(SqlServerStore(server));

        var failure = await Record.ExceptionAsync(() => DeleteAsync(sql, registration));

        Assert.True(failure is null, failure?.ToString());
        Assert.Equal(2, server.Statements.Count(statement => statement.Contains("DELETE FROM")));
        Assert.Equal(2, logins());
    }

    /// <summary>A server that is read-only for good gets the delete twice, and the caller learns that it is not done.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_ADeleteOnAServerThatStaysReadOnly_FailsTheSecondTime(bool registration)
    {
        await using var server = new SqlServer { Respond = static statement => Task.FromResult(From(statement, Deleted(statement, 0), readOnly: true)) };
        var sql = Created(SqlServerStore(server));

        var failure = await Assert.ThrowsAsync<ReadOnlyServerException>(() => DeleteAsync(sql, registration));

        Assert.True(SqlServerChannelSql.IsTransient(failure));
        Assert.Equal(2, server.Statements.Count(statement => statement.Contains("DELETE FROM")));
    }

    /// <summary>The primary is believed: the row is gone, a waiter was faster. One statement each, on one connection.</summary>
    [Fact]
    public async Task SqlServer_ThePrimaryThatDoesNotFindTheRow_IsBelieved()
    {
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        server.Respond = static statement => Task.FromResult(From(
            statement,
            statement.Contains("DELETE FROM") ? Deleted(statement, 0) : SqlServer.Reply.Rows([("id", SqlServer.Type.Guid)]),
            readOnly: false));
        var sql = Created(SqlServerStore(server));

        Assert.False(await sql.DeleteRecoveryStateAsync("corr", Guid.NewGuid(), CancellationToken.None));
        await sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None);
        Assert.False(await sql.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None));

        Assert.Equal(3, server.Statements.Count);
        Assert.Equal(1, logins());
    }

    private static async Task DeleteAsync(SqlServerChannelSql sql, bool registration)
    {
        if (registration)
            Assert.True(await sql.DeleteRecoveryStateAsync("corr", Guid.NewGuid(), CancellationToken.None), "The registration was not deleted.");
        else
            await sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None);
    }

    /// <summary>How many rows a delete found: as a result where it asks the server for that, else as the driver counts them.</summary>
    private static SqlServer.Reply Deleted(SqlServer.Statement statement, int rows)
        => statement.Contains("@@ROWCOUNT") ? SqlServer.Reply.Rows([("", SqlServer.Type.Int)], [rows]) : SqlServer.Reply.Affected(rows);

    /// <summary>
    /// PostgreSQL refuses a delete as such, whether or not the row is there. That is no "no", but the delete has not been made
    /// either, so it goes to the new primary as well.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_ADeleteThatMeetsAFormerPrimary_GoesToTheNewOne(bool registration)
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(statement.Session == 1
                ? PgServer.Reply.Error("25006", "cannot execute DELETE in a read-only transaction")
                : PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        var failure = await Record.ExceptionAsync(() => registration
            ? sql.DeleteRecoveryStateAsync("corr", Guid.NewGuid(), CancellationToken.None)
            : sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None));

        Assert.True(failure is null, failure?.ToString());
        Assert.Equal(2, server.Statements.Count);
        Assert.NotEqual(1, server.Statements[^1].Session);
    }

    /// <summary>
    /// The claim for a recovery callback finds no row when a waiter was faster. A former primary that lags behind finds none either.
    /// The question that follows, whether the response is still stored, reaches the new primary and gets a truthful yes, and the two
    /// together read as "a waiter has it": the publish succeeds, nobody has the response, and its callback never runs.
    /// </summary>
    [Fact]
    public async Task SqlServer_ARecoveryClaimThatMeetsAFormerPrimary_DoesNotCostTheResponseItsCallback()
    {
        var spy = new ConformanceRecoverySpy();
        var registration = AsyncResponseJson.Serialize(new RecoveryState
        {
            CorrelationId = "corr",
            RegistrationId = Guid.NewGuid(),
            PayloadTypeFullName = typeof(ConformanceResult).FullName,
            RegisteredAtUtc = Stamp.UtcDateTime,
            ResumeCallback = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IConformanceRecoverySpy).FullName!,
                MethodName = nameof(IConformanceRecoverySpy.OnResume),
                Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
            }
        });
        var claims = 0;
        await using var server = new SqlServer();
        server.Respond = statement =>
        {
            var claim = statement.Contains("SET recovery_claimed = 1") ? Interlocked.Increment(ref claims) : 0;
            var reply = claim == 1 ? SqlServer.Reply.Rows([("id", SqlServer.Type.Guid)])
                : claim > 1 ? SqlServer.Reply.Rows([("id", SqlServer.Type.Guid)], [(Guid)statement["id"]!])
                : statement.Contains("COUNT_BIG") ? SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [1L]) // Its host is gone, its row is not yet.
                : statement.Contains("OUTPUT inserted.created_at") ? SqlServer.Reply.Rows([("created_at", SqlServer.Type.DateTime2)], [Stamp])
                : statement.Contains("acked_at IS NOT NULL THEN 1") ? SqlServer.Reply.Rows([("acked", SqlServer.Type.Bit)], [false])
                : statement.Contains("SELECT state_json") ? SqlServer.Reply.Rows([("state_json", SqlServer.Type.NVarCharMax)], [registration])
                : statement.Contains("SELECT 1 FROM") ? SqlServer.Reply.Rows([("found", SqlServer.Type.Int)], [1])
                : statement.Contains("DELETE FROM") ? Deleted(statement, 1)
                : SqlServer.Reply.Affected(0);
            return Task.FromResult(From(statement, reply, readOnly: claim == 1));
        };
        await using var services = Channel(
            collection => collection.AddSingleton<IConformanceRecoverySpy>(spy),
            builder => builder.WithSqlServerChannel(options =>
            {
                options.ConnectionString = Pooled(server);
                options.DeliveryConfirmationTimeout = TimeSpan.FromMilliseconds(100);
            }));
        Created(services.GetRequiredService<SqlServerChannelSql>());

        await services.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new ConformanceResult { Status = ConformanceStatus.Completed, Message = "done" }, "corr").WaitAsync(HangGuard);

        Assert.True(spy.Resumed.Count == 1, "The publish ended as if a waiter had taken the response, and its callback did not run.");
        Assert.Equal(2, Volatile.Read(ref claims));
    }

    /// <summary>
    /// The insert is repeated because its answer was lost in a failover. An insert that finds its row adds nothing and is not
    /// refused, so a former primary answers "stored already", also for a row that has not reached the new primary.
    /// </summary>
    [Fact]
    public async Task SqlServer_AResponseThatOnlyAFormerPrimaryHas_IsStoredOnTheNewOne()
    {
        var onTheNewOne = Stamp.AddMinutes(1);
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        server.Respond = statement => Task.FromResult(From(
            statement,
            statement.Contains("OUTPUT inserted.created_at") ? SqlServer.Reply.Rows([("created_at", SqlServer.Type.DateTime2)], logins() == 1 ? [] : [[onTheNewOne]])
                : statement.Contains("SELECT created_at, acked_at, acked_seq") ? SqlServer.Reply.Rows(
                    [("created_at", SqlServer.Type.DateTime2), ("acked_at", SqlServer.Type.DateTime2), ("acked_seq", SqlServer.Type.BigInt)], [Stamp, null, null])
                : SqlServer.Reply.Affected(0),
            readOnly: logins() == 1));
        var sql = Created(SqlServerStore(server));

        var stored = await sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Ttl, CancellationToken.None);

        Assert.Equal(onTheNewOne, stored.CreatedAtUtc);
        Assert.Equal(2, logins());
    }

    /// <summary>
    /// The watchdog's scan. The clean-up in front of it shows a former primary only when something has expired, so the scan asks
    /// first, and goes to the new primary. A scan that failed instead would leave the health check without a report for hours.
    /// </summary>
    [Fact]
    public async Task SqlServer_AScan_ReadsFromTheServerThatTakesWrites()
    {
        await using var server = new SqlServer();
        var logins = CountLogins(server);
        server.Respond = statement => Task.FromResult(From(
            statement,
            statement.Contains("SELECT state_json")
                ? SqlServer.Reply.Rows([("state_json", SqlServer.Type.NVarCharMax)], [logins() == 1 ? "of the former primary" : "of the new one"])
                : SqlServer.Reply.Affected(0),
            readOnly: logins() == 1));
        var sql = Created(SqlServerStore(server));

        var found = new List<string>();
        await foreach (var state in sql.ScanRecoveryStateJsonAsync(CancellationToken.None))
            found.Add(state);

        Assert.Equal(["of the new one"], found);
        Assert.Equal(2, logins());
    }

    /// <summary>Rows that have been handed out cannot be taken back, so a server that stays read-only hands out none.</summary>
    [Fact]
    public async Task SqlServer_AScanOfAServerThatStaysReadOnly_FailsBeforeTheFirstRow()
    {
        await using var server = new SqlServer
        {
            Respond = static statement => Task.FromResult(From(
                statement,
                statement.Contains("SELECT state_json") ? SqlServer.Reply.Rows([("state_json", SqlServer.Type.NVarCharMax)], ["old"]) : SqlServer.Reply.Affected(0),
                readOnly: true))
        };
        var sql = Created(SqlServerStore(server));

        await Assert.ThrowsAsync<ReadOnlyServerException>(() => ReadThroughAsync(sql.ScanRecoveryStateJsonAsync(CancellationToken.None)));

        Assert.DoesNotContain(server.Statements, statement => statement.Contains("SELECT state_json"));
    }

    // ---------------------------------------------------------------------------------------
    // A first use that fails
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The process has just started and the server does not let it in. Everybody who comes meanwhile needs the
    /// same first use, and gets its failure: with an attempt for each, one after another, the sixth caller of a
    /// server that does not answer waits for six connect timeouts.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WhoeverQueuesBehindAFirstUseThatFails_SharesItsFailure()
    {
        var verdict = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logins = 0;
        await using var server = new PgServer
        {
            Admit = () =>
            {
                Interlocked.Increment(ref logins);
                return verdict.Task;
            }
        };
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(server.ConnectionString()) { Timeout = 60 }.ConnectionString);
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()));

        var callers = Enumerable.Range(0, 6).Select(_ => sql.CountActiveSubscribersAsync("corr", CancellationToken.None)).ToArray();
        await UntilAsync(() => Volatile.Read(ref logins) > 0, "Nobody tried to connect.");
        verdict.SetResult(false);

        foreach (var caller in callers)
            Assert.Equal("57P03", (await Assert.ThrowsAsync<PostgresException>(() => caller.WaitAsync(HangGuard))).SqlState);
        Assert.Equal(1, Volatile.Read(ref logins));
    }

    /// <summary>
    /// The SQL Server half. Its logins are shared already (see <c>SqlServerLoginPause</c>); here a statement of the
    /// first use fails, as one does that waits for somebody's schema lock.
    /// </summary>
    [Fact]
    public async Task SqlServer_WhoeverQueuesBehindAFirstUseThatFails_SharesItsFailure()
    {
        var verdict = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var checks = 0;
        await using var server = new SqlServer
        {
            Respond = async _ =>
            {
                Interlocked.Increment(ref checks);
                await verdict.Task;
                return SqlServer.Reply.Error(1222, "Lock request time out period exceeded.");
            }
        };
        var sql = SqlServerStore(server, autoCreateSchema: false);

        var callers = Enumerable.Range(0, 6).Select(_ => sql.CountActiveSubscribersAsync("corr", CancellationToken.None)).ToArray();
        await UntilAsync(() => Volatile.Read(ref checks) > 0, "The schema was not checked.");
        verdict.SetResult();

        foreach (var caller in callers)
            Assert.Equal(1222, (await Assert.ThrowsAsync<SqlException>(() => caller.WaitAsync(HangGuard))).Number);
        Assert.Equal(1, Volatile.Read(ref checks));
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: the rows of waiters
    // ---------------------------------------------------------------------------------------

    private static Task WriteAWaitersRowAsync(SqlServerChannelSql sql, bool heartbeat)
        => heartbeat
            ? sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Ttl, CancellationToken.None)
            : sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Ttl, CancellationToken.None);

    /// <summary>
    /// A range lock on a missing key is a lock on the next key there is, and in an almost empty table that is the same one
    /// for every host: those that create their rows again after an outage deadlock over it. Each statement writes keys of
    /// its own process only, so none of them needs one.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_TheRowsOfWaiters_AreWrittenWithoutRangeLocks(bool heartbeat)
    {
        await using var server = new SqlServer();
        var sql = Created(SqlServerStore(server));

        await WriteAWaitersRowAsync(sql, heartbeat);

        var write = Assert.Single(server.Statements, statement => statement.Contains("MERGE")).Sql;
        Assert.DoesNotContain("HOLDLOCK", write, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("SERIALIZABLE", write, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Between the statement's look and its insert another one of the same process has inserted the key. Its row is there
    /// now, so the same statement is sent again at once and renews it: the caller learns of no failure, which would hold
    /// back recovery callbacks as after an outage. It is sent three times at most.
    /// </summary>
    [Theory]
    [InlineData(true, 2627, 1)]
    [InlineData(true, 2601, 2)]
    [InlineData(true, 2627, 3)]
    [InlineData(false, 2627, 1)]
    [InlineData(false, 2601, 2)]
    [InlineData(false, 2627, 3)]
    public async Task SqlServer_AWaitersRowThatIsThereAlready_IsRenewedAtOnce(bool heartbeat, int violation, int violations)
    {
        var writes = 0;
        await using var server = new SqlServer
        {
            Respond = statement => Task.FromResult(statement.Contains("MERGE") && Interlocked.Increment(ref writes) <= violations
                ? SqlServer.Reply.Error(violation, "Violation of PRIMARY KEY constraint", 14)
                : SqlServer.Reply.Affected(1))
        };
        var sql = Created(SqlServerStore(server));

        var failure = await Record.ExceptionAsync(() => WriteAWaitersRowAsync(sql, heartbeat).WaitAsync(HangGuard));

        if (violations < 3)
            Assert.Null(failure);
        else
            Assert.Equal(violation, Assert.IsType<SqlException>(failure).Number);
        var sent = server.Statements.Where(statement => statement.Contains("MERGE")).ToArray();
        Assert.Equal(Math.Min(violations + 1, 3), sent.Length);
        Assert.All(sent, statement =>
        {
            Assert.Equal(sent[0].Sql, statement.Sql);
            Assert.Equal(sent[0].Parameters, statement.Parameters);
        });
    }

    /// <summary>
    /// Any other error of the statement is the caller's to deal with: the loop behind a heartbeat has a pause and a warning for
    /// it. (Except for a deadlock, after which every statement of the store is run again.)
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_AWaitersRowThatIsRefusedOtherwise_IsNotSentAgain(bool heartbeat)
    {
        await using var server = new SqlServer
        {
            Respond = static statement => Task.FromResult(statement.Contains("MERGE")
                ? SqlServer.Reply.Error(1222, "Lock request time out period exceeded.")
                : SqlServer.Reply.Affected(0))
        };
        var sql = Created(SqlServerStore(server));

        var failure = await Assert.ThrowsAsync<SqlException>(() => WriteAWaitersRowAsync(sql, heartbeat).WaitAsync(HangGuard));

        Assert.Equal(1222, failure.Number);
        Assert.Single(server.Statements, statement => statement.Contains("MERGE"));
    }

    /// <summary>
    /// A clean-up locks the index entry of an expired row and then the row, a heartbeat that renews the row does it the
    /// other way round. When the two wait for each other the server has to end the clean-up, which nobody misses.
    /// </summary>
    [Fact]
    public async Task SqlServer_ACleanUp_GivesWayToWhoeverRenewsTheRow()
    {
        await using var server = new SqlServer();
        var sql = Created(SqlServerStore(server));

        await sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Ttl, CancellationToken.None); // Its first use cleans up.

        var cleanUp = Assert.Single(server.Statements, statement => statement.Contains("DELETE TOP")).Sql;
        Assert.Matches(@"SET DEADLOCK_PRIORITY LOW;[\s\S]*DELETE TOP[\s\S]*SET DEADLOCK_PRIORITY NORMAL;", cleanUp);
        Assert.DoesNotContain("DEADLOCK_PRIORITY", Assert.Single(server.Statements, statement => statement.Contains("MERGE")).Sql, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: the notification channel of a schema
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// <c>LISTEN</c> takes no right, and a notification carries a correlation id: with one name for all schemas of a
    /// database, a tenant hears the ids of the others and can wake their hosts. The name for <c>public</c> stays,
    /// because the hosts of an application are not replaced all at once.
    /// </summary>
    [Theory]
    [InlineData("public", "asyncresponse_channel_notify")]
    [InlineData("orders", "asyncresponse_channel_notify_orders")]
    [InlineData("Orders", "asyncresponse_channel_notify_Orders")]
    [InlineData("a_schema_with_thirty_four_letters_", "asyncresponse_channel_notify_a_schema_with_thirty_four_letters_")]
    public void PostgreSql_TheNotificationChannel_IsThatOfItsSchema(string schema, string channel)
    {
        var options = new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema };

        options.Validate();

        Assert.Equal(channel, options.NotificationChannel);
    }

    /// <summary>
    /// A longer schema name is cut, because PostgreSQL takes 63 characters, and what is cut off still counts. All hosts
    /// have to arrive at the same name, those of a later version too, so it is written down here.
    /// </summary>
    [Fact]
    public void PostgreSql_TheNotificationChannelOfALongSchemaName_IsNobodyElses()
    {
        var stem = new string('s', 62);
        var one = new PostgreSqlAsyncResponseChannelOptions { SchemaName = stem + "a" };
        var other = new PostgreSqlAsyncResponseChannelOptions { SchemaName = stem + "b" };

        one.Validate();
        other.Validate();

        Assert.Equal("asyncresponse_channel_notify_sssssssssssssssssssssssss_c71df74d", one.NotificationChannel);
        Assert.Equal("asyncresponse_channel_notify_sssssssssssssssssssssssss_77c9d5fd", other.NotificationChannel);
    }

    /// <summary>A name the user has set wins, whichever is set first. This one keeps new hosts in touch with those of an earlier version.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void PostgreSql_ANotificationChannelTheUserHasSet_Wins(bool beforeTheSchema)
    {
        const string chosen = "asyncresponse_channel_notify";
        var options = new PostgreSqlAsyncResponseChannelOptions();
        if (beforeTheSchema)
            options.NotificationChannel = chosen;
        options.SchemaName = "orders";
        if (!beforeTheSchema)
            options.NotificationChannel = chosen;

        Assert.Equal(chosen, options.NotificationChannel);
    }

    /// <summary>
    /// The configuration binder reads every property and writes it back, also one the configuration does not mention.
    /// That chooses no name, and the schema may be set after it.
    /// </summary>
    [Fact]
    public void PostgreSql_WritingTheNotificationChannelBack_ChoosesNone()
    {
        var options = new PostgreSqlAsyncResponseChannelOptions();
        var read = options.NotificationChannel;
        options.NotificationChannel = read;
        options.SchemaName = "orders";

        Assert.Equal("asyncresponse_channel_notify_orders", options.NotificationChannel);
    }

    /// <summary>Both ends of the wake use it: what a publish notifies and what a host listens to.</summary>
    [Fact]
    public async Task PostgreSql_APublishAndAListener_UseTheChannelOfTheirSchema()
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(statement.Contains("WITH inserted AS")
                ? PgServer.Reply.Rows([("created_at", PgServer.TimestampTz), ("pg_notify", PgServer.Text)], [Stamp, null])
                : PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = "orders" })));
        sql.ListenProbeTimeout = TimeSpan.FromMilliseconds(50);

        await sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Ttl, CancellationToken.None);
        await Assert.ThrowsAsync<TimeoutException>(() => sql.ExecuteListenAsync(_ => Task.CompletedTask, CancellationToken.None)); // The probe is not delivered.

        Assert.Equal("asyncresponse_channel_notify_orders", Assert.Single(server.Statements, static statement => statement.Contains("pg_notify(")).Text(0));
        Assert.Single(server.Statements, static statement => statement.Sql == "LISTEN \"asyncresponse_channel_notify_orders\"");
    }

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    private static RecoveryState Registration() => new() { CorrelationId = "corr", RegistrationId = Guid.NewGuid() };

    private static async Task ReadThroughAsync(IAsyncEnumerable<string> items)
    {
        await foreach (var _ in items)
        {
        }
    }

    private static SqlServer.Reply ReadOnlyDatabase() => SqlServer.Reply.Error(3906, "Failed to update database \"app\" because the database is read-only.");

    /// <summary>A pool of the test's own: SqlClient keeps one per connection string for the whole process.</summary>
    private static string Pooled(SqlServer server)
        => new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round70-{Guid.NewGuid():N}" }.ConnectionString;

    private static SqlServerChannelSql SqlServerStore(SqlServer server, bool autoCreateSchema = true)
        => new(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = Pooled(server), AutoCreateSchema = autoCreateSchema }));

    private static Func<int> CountLogins(SqlServer server)
    {
        var logins = 0;
        server.Admit = () =>
        {
            Interlocked.Increment(ref logins);
            return Task.FromResult(true);
        };
        return () => Volatile.Read(ref logins);
    }

    /// <summary>Marks a store's one-time schema work as done, so the scripted server sees only the statements under test.</summary>
    private static T Created<T>(T store) where T : class
    {
        typeof(T).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);
        return store;
    }

    private static async Task UntilAsync(Func<bool> reached, string otherwise)
    {
        var startedAt = Stopwatch.GetTimestamp();
        while (!reached())
        {
            Assert.True(Stopwatch.GetElapsedTime(startedAt) < HangGuard, otherwise);
            await Task.Delay(5);
        }
    }
}
