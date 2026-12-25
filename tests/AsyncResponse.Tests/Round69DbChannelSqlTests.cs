using System.Buffers.Binary;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Moq;
using Npgsql;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using SqlServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the database channels' stores: which errors count as an outage of the database, the
/// server a multi-host data source is used on, what a poll and a prune ask for, how SQL Server
/// parameters are declared, a start on a schema that is already complete, and a change stream that
/// falls silent. The stores run against scripted wire servers and a mocked collection;
/// <c>Round69DbChannelSqlIntegrationTests</c> proves the same against real servers.
/// </summary>
public sealed class Round69DbChannelSqlTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Retention = TimeSpan.FromMinutes(5);
    private static readonly Guid LastMessageId = new("ffffffff-ffff-ffff-ffff-ffffffffffff");
    private static readonly DateTimeOffset WaitStart = new(2026, 9, 1, 12, 0, 0, TimeSpan.Zero);

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: which errors are an outage
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// What a server answers while it cannot take the write says nothing about the response, so the
    /// channel and the transport may both try again. The 57P0x codes are Npgsql's own; the driver
    /// calls the others permanent, and a successful response then ended as the database's error.
    /// </summary>
    [Theory]
    [InlineData("25006")] // read_only_sql_transaction: a former primary that is now a standby
    [InlineData("57014")] // query_canceled: the server's statement_timeout
    [InlineData("25P04")] // transaction_timeout
    [InlineData("08P01")] // protocol_violation: what PgBouncer reports a lost server connection as
    [InlineData("57P01")]
    [InlineData("57P02")]
    [InlineData("57P03")]
    public void PostgreSql_AServerThatCannotTakeTheWriteNow_IsAnOutage(string sqlState)
    {
        var failure = Postgres(sqlState);

        Assert.True(PostgreSqlChannelSql.IsTransient(failure));
        Assert.True(PostgreSqlTransportRetry.IsTransient(failure));
    }

    /// <summary>An error of the statement itself stays permanent: the next attempt fails the same way.</summary>
    [Theory]
    [InlineData("42501")] // insufficient_privilege
    [InlineData("42P01")] // undefined_table
    [InlineData("23505")] // unique_violation
    [InlineData("22021")] // a character the server refuses
    public void PostgreSql_ARefusalOfTheStatementItself_StaysPermanent(string sqlState)
    {
        var failure = Postgres(sqlState);

        Assert.False(PostgreSqlChannelSql.IsTransient(failure));
        Assert.False(PostgreSqlTransportRetry.IsTransient(failure));
    }

    /// <summary>
    /// The server answers a caller's own cancellation with 57014 as well. That stays a cancellation:
    /// it is not retried, and nobody takes it for an outage.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ACallersCancellation_StaysOne_AlthoughTheServerAnswersItWith57014()
    {
        using var caller = new CancellationTokenSource();
        await using var server = new PgServer();
        var inserts = 0;
        server.Respond = async statement =>
        {
            if (!statement.Contains("WITH inserted AS"))
                return PgServer.Reply.Command(statement.Sql);

            Interlocked.Increment(ref inserts);
            await caller.CancelAsync(); // Returns once the driver has sent its cancel request.
            return PgServer.Reply.Error("57014", "canceling statement due to user request");
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Retention, caller.Token).WaitAsync(HangGuard));

        Assert.False(PostgreSqlChannelSql.IsTransient(failure));
        Assert.Equal(1, Volatile.Read(ref inserts));
    }

    /// <summary>
    /// With several hosts in the connection string the driver's default is any host, the first one
    /// first: after a failover that is a standby, on which no write of the channel succeeds.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AMultiHostDataSource_IsUsedOnItsPrimary()
    {
        await using var standby = new PgServer { Respond = InRecovery(true) };
        await using var primary = new PgServer { Respond = InRecovery(false) };
        await using var dataSource = NpgsqlDataSource.Create(Hosts(standby.Port, primary.Port));
        Assert.IsType<NpgsqlMultiHostDataSource>(dataSource);
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        await sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None);

        Assert.DoesNotContain(standby.Statements, statement => statement.Contains("DELETE FROM"));
        Assert.Single(primary.Statements, statement => statement.Contains("DELETE FROM"));
    }

    /// <summary>
    /// While no host is the primary, or none can be reached, the driver reports it with exceptions it
    /// does not call transient, although it does for a single host in the same state. Unreachable hosts
    /// come back in two forms: with what went wrong at each of them, and for some seconds after that,
    /// while the driver does not try them again, without any cause.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_WhileNoHostIsThePrimary_ThatIsAnOutage(bool reachable)
    {
        await using var one = new PgServer { Respond = InRecovery(true) };
        await using var other = new PgServer { Respond = InRecovery(true) };
        await using var dataSource = NpgsqlDataSource.Create(reachable ? Hosts(one.Port, other.Port) : Hosts(ClosedPort, OtherClosedPort));
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        for (var attempt = 0; attempt < 2; attempt++)
        {
            var failure = await Assert.ThrowsAnyAsync<NpgsqlException>(() => sql.DeleteSubscriberAsync("corr", Guid.NewGuid(), CancellationToken.None));

            Assert.Equal(!reachable && attempt == 0, failure.InnerException is AggregateException);
            Assert.True(PostgreSqlChannelSql.IsTransient(failure), failure.ToString());
            Assert.True(PostgreSqlTransportRetry.IsTransient(failure), failure.ToString());
        }
    }

    /// <summary>
    /// What makes a publish try again in that state, and what ends it: the attempts it was given. A host
    /// name that is simply wrong looks no different to the driver, and it has to surface.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_WhileNoHostIsThePrimary_APublishIsTriedAgain_ButNotForEver(bool reachable)
    {
        await using var one = new PgServer { Respond = InRecovery(true) };
        await using var other = new PgServer { Respond = InRecovery(true) };
        await using var dataSource = new NpgsqlDataSourceBuilder(reachable ? Hosts(one.Port, other.Port) : Hosts(ClosedPort, OtherClosedPort)).BuildMultiHost();
        var primary = dataSource.WithTargetSession(TargetSessionAttributes.Primary);
        var attempts = 0;

        await Assert.ThrowsAsync<NpgsqlException>(() => AsyncResponseRetry.ExecuteAsync(
            async token =>
            {
                attempts++;
                await using var connection = await primary.OpenConnectionAsync(token);
                return true;
            },
            PostgreSqlTransportRetry.IsTransient,
            maxAttempts: 3,
            TimeSpan.FromMilliseconds(1),
            TimeSpan.FromMilliseconds(1),
            CancellationToken.None));

        Assert.Equal(3, attempts);
    }

    /// <summary>
    /// A login the hosts refuse stays permanent: the next attempt is refused as well. Unless one of them
    /// could not be asked, because that may be the primary, and the one that takes the login.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ALoginTheHostsRefuse_IsNoOutage_UnlessAHostCouldNotBeAsked()
    {
        await using var one = new PgServer { Admit = () => Task.FromResult(false), Refusal = "28P01" };
        await using var other = new PgServer { Admit = () => Task.FromResult(false), Refusal = "28P01" };

        var refusedByBoth = await FailureOfAnOpenAsync(Hosts(one.Port, other.Port));
        other.Refusal = "3D000"; // It has no such database.
        var refusedForTwoReasons = await FailureOfAnOpenAsync(Hosts(one.Port, other.Port));
        var refusedByTheOneThatAnswered = await FailureOfAnOpenAsync(Hosts(ClosedPort, one.Port));

        Assert.Equal("28P01", Assert.IsType<PostgresException>(refusedByBoth).SqlState);
        Assert.False(PostgreSqlTransportRetry.IsTransient(refusedByBoth));
        Assert.IsType<AggregateException>(refusedForTwoReasons.InnerException);
        Assert.False(PostgreSqlTransportRetry.IsTransient(refusedForTwoReasons), refusedForTwoReasons.ToString());
        Assert.True(PostgreSqlTransportRetry.IsTransient(refusedByTheOneThatAnswered), refusedByTheOneThatAnswered.ToString());
    }

    /// <summary>
    /// After a lost lock wait every channel operation of the host is refused for 30 to 60 s. That is
    /// an outage of its channel like any other, not a fault of the response being published.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WhileTheStartupDdlBacksOff_TheChannelIsOut()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=unused;Password=unused;Database=none;Timeout=1;Pooling=false");
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())) { Clock = new VirtualTimeProvider() };
        var guard = Field(sql, "_ddl");
        guard.GetType().GetMethod("BackOff")!.Invoke(guard, [Postgres(PostgresErrorCodes.LockNotAvailable)]);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => sql.CountActiveSubscribersAsync("corr", CancellationToken.None));

        Assert.True(PostgreSqlChannelSql.IsTransient(refused));
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: which errors are an outage
    // ---------------------------------------------------------------------------------------

    /// <inheritdoc cref="PostgreSql_AServerThatCannotTakeTheWriteNow_IsAnOutage"/>
    [Theory]
    [InlineData(3906, 16)] // the database is read-only: a former primary
    [InlineData(976, 14)]  // an availability replica that takes no queries
    [InlineData(978, 14)]  // a secondary for read-only intent
    [InlineData(983, 14)]  // a replica that is changing its role
    [InlineData(988, 14)]  // an availability group without a quorum
    [InlineData(921, 14)]  // a database that is not recovered yet
    [InlineData(922, 14)]  // one that is being recovered
    [InlineData(952, 16)]  // one that is in transition
    [InlineData(17142, 16)] // a server that is paused
    [InlineData(17187, 16)] // one that does not take connections yet
    [InlineData(17188, 16)] // one that is shutting down
    [InlineData(17197, 16)] // one too busy to finish the login
    [InlineData(18401, 14)] // one that is being upgraded
    [InlineData(3960, 16)] // a snapshot update conflict, rolled back (PostgreSQL's 40001)
    [InlineData(1105, 17)] // a full filegroup
    [InlineData(9002, 17)] // a full transaction log
    [InlineData(701, 19)]  // out of memory
    public void SqlServer_AServerThatCannotTakeTheWriteNow_IsAnOutage(int number, byte severity)
    {
        var failure = RelationalSharedHelperTests.SqlExceptionWith(number, severity);

        Assert.True(SqlServerChannelSql.IsTransient(failure));
        Assert.True(SqlServerTransportRetry.IsTransient(failure));
    }

    /// <inheritdoc cref="PostgreSql_ARefusalOfTheStatementItself_StaysPermanent"/>
    [Theory]
    [InlineData(229, 14)]  // permission denied on the object
    [InlineData(208, 16)]  // invalid object name
    [InlineData(2628, 16)] // the value is longer than the column
    public void SqlServer_ARefusalOfTheStatementItself_StaysPermanent(int number, byte severity)
    {
        var failure = RelationalSharedHelperTests.SqlExceptionWith(number, severity);

        Assert.False(SqlServerChannelSql.IsTransient(failure));
        Assert.False(SqlServerTransportRetry.IsTransient(failure));
    }

    /// <summary>
    /// A server that is shut down says so (6005) before the error that ends the session (596). The
    /// exception's own number and severity are those of the first error alone.
    /// </summary>
    [Fact]
    public void SqlServer_TheErrorThatEndsTheSession_CountsBehindAMilderOne()
    {
        var failure = RelationalSharedHelperTests.SqlExceptionWith(6005, errorClass: 14);
        var ended = RelationalSharedHelperTests.SqlExceptionWith(596, errorClass: 21);
        typeof(SqlErrorCollection)
            .GetMethod("Add", BindingFlags.NonPublic | BindingFlags.Instance, null, [typeof(SqlError)], null)!
            .Invoke(failure.Errors, [ended.Errors[0]]);
        Assert.Equal(14, failure.Class);

        Assert.True(SqlServerChannelSql.IsTransient(failure));
        Assert.True(SqlServerTransportRetry.IsTransient(failure));
    }

    /// <summary>
    /// A server that lets the channel's login in no longer (or not yet) has refused the channel, not
    /// the statement behind the open. Such an error counts as an outage whatever its number, so the
    /// sweep stops after its first wave instead of trying to log in once per waiter.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALoginTheServerRefuses_IsAnOutageOfTheChannel()
    {
        await using var server = new SqlServer { Admit = () => Task.FromResult(false) };
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        var failure = await Assert.ThrowsAsync<SqlException>(() => sql.CountActiveSubscribersAsync("corr", CancellationToken.None));

        Assert.Equal(18456, failure.Number);
        Assert.True(SqlServerChannelSql.IsTransient(failure));
        // The number itself is not on the shared list: a wrong password fails the next attempt too.
        Assert.False(SqlServerTransportRetry.IsTransient(RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14)));
    }

    /// <summary>
    /// After a refused login SqlClient answers every further open from its pool with the same error, for
    /// 5 s at first and up to a minute later, whether or not the server is back. A process whose waiters
    /// live on heartbeats cannot wait that long, so the channel logs in by itself after a second. That
    /// also ends the pool's own pause: the open after it comes from the pool again.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_AboutASecondAfterTheServerIsBack_TheChannelGetsThrough(bool pooled)
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled);
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [3L]));
        logins.Refused = true;
        await Assert.ThrowsAsync<SqlException>(() => sql.CountActiveSubscribersAsync("corr", CancellationToken.None));

        logins.Refused = false;
        for (var step = 0; step < 4; step++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(250));
            if (await Record.ExceptionAsync(() => sql.CountActiveSubscribersAsync("corr", CancellationToken.None)) is null)
                break;
        }

        Assert.Equal(3, await sql.CountActiveSubscribersAsync("corr", CancellationToken.None));
        // The refused one, the channel's own, and the first of the pool; without a pool every open is one.
        Assert.InRange(logins.Count, 3, 4);
    }

    /// <summary>
    /// A login that stays refused is tried again less and less often: it does not get better by itself,
    /// each attempt is an entry in the server's error log, and a lock-out policy counts them against an
    /// account that healthy hosts may be using too. Never giving up is as important as not insisting.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_ALoginThatStaysRefused_IsTriedLessAndLessOften(bool pooled)
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled);
        logins.Refused = true;

        var perMinute = new List<int>();
        for (var minute = 0; minute < 5; minute++)
        {
            var before = logins.Count;
            for (var poll = 0; poll < 240; poll++)
            {
                await Assert.ThrowsAsync<SqlException>(() => sql.CountActiveSubscribersAsync("corr", CancellationToken.None));
                clock.Advance(TimeSpan.FromMilliseconds(250));
            }

            perMinute.Add(logins.Count - before);
        }

        // The pauses double from one second to thirty. The pool, whose own pause runs on the real clock,
        // adds an attempt now and then on a slow machine.
        Assert.InRange(perMinute[0], 4, 12);
        Assert.All(perMinute.Skip(1), attempts => Assert.InRange(attempts, 1, 8));
    }

    /// <summary>
    /// A server can refuse new logins and go on serving the sessions it has: the password was changed, or
    /// it has as many sessions as it takes. What the pool has left keeps working through the pause.
    /// </summary>
    [Fact]
    public async Task SqlServer_WhileNewLoginsAreRefused_TheSessionsOfThePoolGoOnWorking()
    {
        await using var server = new SqlServer();
        var (sql, _, logins) = LoginCounting(server, pooled: true);
        var held = new HeldCounts(server);

        var slow = held.Start(sql);
        await held.RunningAsync(1);
        logins.Refused = true;
        await Assert.ThrowsAsync<SqlException>(() => CountAsync(sql));
        held.Release();
        Assert.Equal(3, await slow);

        for (var call = 0; call < 5; call++)
            Assert.Equal(3, await CountAsync(sql));
        Assert.Equal(2, logins.Count);
    }

    /// <summary>
    /// After an outage every session has to log in again, and on a busy server one of these logins may
    /// still fail. For five seconds the pool then gives that one error to everybody who finds no idle
    /// session, although the server lets them in. That is old news: they log in past the pool, and nobody is
    /// turned away. Nor does each of them cost a login, which a server that has just come back could do
    /// without.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALoginThatFailsSoonAfterARecovery_TurnsNobodyAway()
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled: true);
        var held = new HeldCounts(server);
        await FailAndRecoverAsync(sql, clock, logins);
        // The pool's only session is in use, and the login for another one fails.
        var slow = held.Start(sql);
        await held.RunningAsync(1);
        logins.RefuseTheNext();

        var turnedAway = 0;
        for (var call = 0; call < 40; call++)
        {
            if (await Record.ExceptionAsync(() => CountAsync(sql)) is not null)
                turnedAway++;
            clock.Advance(TimeSpan.FromMilliseconds(100));
        }

        held.Release();
        Assert.Equal(3, await slow);
        Assert.Equal(0, turnedAway);
        // The one that failed, the one that got through, the one of the slow call, and the one that failed
        // again. On a very slow machine the pool's own five seconds end meanwhile, and it logs in once more.
        Assert.InRange(logins.Count, 4, 5);
    }

    /// <summary>
    /// Only a login that fails starts the pause again, and it answers everybody who waits for it: they do
    /// not try one after another, and their failures count as one.
    /// </summary>
    [Fact]
    public async Task SqlServer_WhenTheServerRefusesAgainSoonAfterARecovery_OneLoginAnswersAll()
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled: true);
        var held = new HeldCounts(server);
        await FailAndRecoverAsync(sql, clock, logins);
        // Every session there is gets busy, one of each pool.
        var busy = new List<Task<long>> { held.Start(sql) };
        await held.RunningAsync(1);
        logins.RefuseTheNext();
        busy.Add(held.Start(sql));
        await held.RunningAsync(2);
        Assert.Equal(4, logins.Count);

        logins.Refused = true;
        var allAreWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Admit = async () =>
        {
            await allAreWaiting.Task;
            return logins.Admits();
        };
        var callers = Enumerable.Range(0, 8).Select(_ => CountAsync(sql)).ToArray();
        allAreWaiting.SetResult();
        foreach (var caller in callers)
            await Assert.ThrowsAsync<SqlException>(() => caller);
        for (var call = 0; call < 5; call++)
            await Assert.ThrowsAsync<SqlException>(() => CountAsync(sql));
        // One for all eight, and none during the pause (one more on a machine so slow that the pool's own
        // five seconds end meanwhile).
        Assert.InRange(logins.Count, 5, 6);

        logins.Refused = false;
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(3, await CountAsync(sql));
        held.Release();
        await Task.WhenAll(busy);
    }

    /// <summary>
    /// A login whose caller gave up goes on until the connect timeout, perhaps towards an address that the
    /// server's name has left meanwhile. The next one must not wait for it, nor end with its error.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALoginItsCallerGaveUp_DoesNotHoldUpTheNext()
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled: true);
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [3L]));
        logins.Refused = true;
        await Assert.ThrowsAsync<SqlException>(() => CountAsync(sql));
        clock.Advance(TimeSpan.FromSeconds(1));

        var asked = 0;
        var noAnswer = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Admit = () => Interlocked.Increment(ref asked) == 1 ? noAnswer.Task : Task.FromResult(true);
        using var caller = new CancellationTokenSource();
        var givenUp = sql.CountActiveSubscribersAsync("corr", caller.Token);
        await UntilAsync(() => Volatile.Read(ref asked) == 1, "The login was not tried again.");
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => givenUp);
        clock.Advance(TimeSpan.FromSeconds(1));

        Assert.Equal(3, await CountAsync(sql).WaitAsync(HangGuard));
        Assert.Equal(2, Volatile.Read(ref asked));
    }

    /// <summary>
    /// Ending the pool's pause costs it the sessions it has, and each has to log in again. That is worth it
    /// after an outage, but not each time a login gets through after one that did not: a server that lets
    /// in only some of them would see a login for every session again and again.
    /// </summary>
    [Fact]
    public async Task SqlServer_LoginsThatFailNowAndThen_DoNotCostThePoolItsSessionsEachTime()
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled: true);
        var held = new HeldCounts(server);

        await FailAndRecoverAsync(sql, clock, logins);
        var slow = held.Start(sql);
        await held.RunningAsync(1);
        clock.Advance(TimeSpan.FromMinutes(1)); // Another incident, not the end of the first one.
        await FailAndRecoverAsync(sql, clock, logins);
        var before = logins.Count;
        held.Release();
        Assert.Equal(3, await slow);

        // The session of the slow call is back in the pool and serves the next one.
        Assert.Equal(3, await CountAsync(sql));
        Assert.Equal(before, logins.Count);
    }

    /// <summary>
    /// The sessions the channel opens past its pool can lead to a former primary as well. A write that is
    /// refused there closes them too, or they would come back with the next incident.
    /// </summary>
    [Fact]
    public async Task SqlServer_AWriteRefusedAsReadOnly_ClosesTheSessionsPastThePoolToo()
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled: true);
        var held = new HeldCounts(server);
        await FailAndRecoverAsync(sql, clock, logins);
        // The pool's only session is in use: the write finds the one past the pool, and the database read-only.
        var busy = new List<Task<long>> { held.Start(sql) };
        await held.RunningAsync(1);
        logins.RefuseTheNext();
        var counts = server.Respond;
        server.Respond = statement => statement.Contains("MERGE")
            ? Task.FromResult(SqlServer.Reply.Error(3906, "Failed to update database \"app\" because the database is read-only."))
            : counts(statement);
        Assert.Equal(3906, (await Assert.ThrowsAsync<SqlException>(
            () => sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Retention, CancellationToken.None))).Number);
        Assert.Equal(4, logins.Count);

        // The pool logs in again, and is out of sessions once more when the next caller comes.
        busy.Add(held.Start(sql));
        await held.RunningAsync(2);
        logins.RefuseTheNext();
        Assert.Equal(3, await CountAsync(sql));
        Assert.Equal(7, logins.Count);
        held.Release();
        await Task.WhenAll(busy);
    }

    /// <summary>
    /// Without a pool nobody repeats an old error: a login that fails has failed just now, however short the
    /// time since the last one that got through. So it starts a pause, without a second try.
    /// </summary>
    [Fact]
    public async Task SqlServer_WithoutAPool_EveryFailedLoginIsNews()
    {
        await using var server = new SqlServer();
        var (sql, clock, logins) = LoginCounting(server, pooled: false);
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [3L]));
        await FailAndRecoverAsync(sql, clock, logins);

        logins.Refused = true;
        for (var call = 0; call < 5; call++)
            await Assert.ThrowsAsync<SqlException>(() => CountAsync(sql));

        Assert.Equal(3, logins.Count);
    }

    /// <summary>
    /// Without a pool every open of a pause ends with the same exception object. Each throw has to start
    /// from the trace it was caught with: added up they become a log entry of hundreds of kilobytes.
    /// </summary>
    [Fact]
    public async Task SqlServer_WithoutAPool_TheErrorOfAPauseDoesNotGrow()
    {
        await using var server = new SqlServer();
        var (sql, _, logins) = LoginCounting(server, pooled: false);
        logins.Refused = true;

        var lengths = new List<int>();
        for (var call = 0; call < 100; call++)
            lengths.Add((await Assert.ThrowsAsync<SqlException>(() => CountAsync(sql))).ToString().Length);

        Assert.Equal(1, logins.Count);
        Assert.True(lengths[^1] <= lengths[1], $"{lengths[1]} characters at the second call, {lengths[^1]} at the last.");
    }

    private static Task<long> CountAsync(SqlServerChannelSql sql) => sql.CountActiveSubscribersAsync("corr", CancellationToken.None);

    /// <summary>A login fails, and a second later the next one gets through.</summary>
    private static async Task FailAndRecoverAsync(SqlServerChannelSql sql, VirtualTimeProvider clock, LoginCounter logins)
    {
        logins.Refused = true;
        await Assert.ThrowsAsync<SqlException>(() => CountAsync(sql));
        logins.Refused = false;
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(3, await CountAsync(sql));
    }

    /// <summary>Counts that keep their sessions busy until they are released. The server answers every other count at once.</summary>
    private sealed class HeldCounts
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _running;

        public HeldCounts(SqlServer server)
            => server.Respond = async statement =>
            {
                if (statement["correlation_id"] is "slow")
                {
                    Interlocked.Increment(ref _running);
                    await _release.Task;
                }

                return SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [3L]);
            };

        public Task<long> Start(SqlServerChannelSql sql) => sql.CountActiveSubscribersAsync("slow", CancellationToken.None);

        public Task RunningAsync(int count) => UntilAsync(() => Volatile.Read(ref _running) == count, $"{count} slow counts were not reached.");

        public void Release() => _release.TrySetResult();
    }

    /// <summary>
    /// A server that is away or failing over is asked every second for as long as it takes, unlike one
    /// that refuses the login itself. When nobody has asked for a minute the next failure is a new one.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheLoginPause_DependsOnWhyTheLoginFailed()
    {
        var away = await AttemptsPerMinuteAsync(RelationalSharedHelperTests.SqlExceptionWith(10061, errorClass: 20));
        var refused = await AttemptsPerMinuteAsync(RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14));

        Assert.All(away, attempts => Assert.InRange(attempts, 48, 130));
        Assert.InRange(refused[0], 5, 8);
        Assert.InRange(refused[1], 1, 5);
        // The third minute was quiet, and so the count of the fourth is that of a first one.
        Assert.InRange(refused[3], 5, 8);

        static async Task<int[]> AttemptsPerMinuteAsync(SqlException failure)
        {
            var clock = new VirtualTimeProvider();
            var pause = new SqlServerLoginPause { Clock = clock };
            var attempts = new int[4];
            for (var minute = 0; minute < attempts.Length; minute++)
            {
                for (var tick = 0; tick < 600; tick++)
                {
                    if (minute != 2 || failure.Class == 20)
                    {
                        try
                        {
                            await pause.TryAsync<object>(
                                failure,
                                () =>
                                {
                                    attempts[minute]++;
                                    return Task.FromException<object>(failure);
                                },
                                CancellationToken.None);
                        }
                        catch (SqlException)
                        {
                        }
                    }

                    clock.Advance(TimeSpan.FromMilliseconds(100));
                }
            }

            return attempts;
        }
    }

    /// <summary>One attempt at a time, however long it takes: until it has ended everybody else is told to wait.</summary>
    [Fact]
    public async Task SqlServer_TheLoginPause_LetsOneAttemptThroughAtATime()
    {
        var clock = new VirtualTimeProvider();
        var pause = new SqlServerLoginPause { Clock = clock };
        var failure = RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14);
        var attempt = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("at once"), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));
        var first = pause.TryAsync(failure, () => attempt.Task, CancellationToken.None);
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("meanwhile"), CancellationToken.None));
        clock.Advance(TimeSpan.FromMinutes(2));
        Assert.Same(failure, pause.Failure?.SourceException);
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("still meanwhile"), CancellationToken.None));

        attempt.SetResult("in");
        Assert.Equal("in", await first);
        Assert.Null(pause.Failure);
    }

    /// <summary>An attempt whose caller gave up says nothing about the server: the pause starts again as it was, and the next one goes through.</summary>
    [Fact]
    public async Task SqlServer_TheLoginPause_StartsAgain_WhenTheCallerGivesUpItsAttempt()
    {
        var clock = new VirtualTimeProvider();
        var pause = new SqlServerLoginPause { Clock = clock };
        var failure = RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14);
        var attempt = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var caller = new CancellationTokenSource();

        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("at once"), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));
        var first = pause.TryAsync(failure, () => attempt.Task, caller.Token);
        await caller.CancelAsync();
        attempt.SetCanceled(caller.Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);

        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("right after it"), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal("in", await pause.TryAsync(failure, () => Task.FromResult("in"), CancellationToken.None));
    }

    /// <summary>
    /// A server that comes up may refuse the first login although nothing is wrong with it. That it was
    /// away for long before must not make the next attempt wait as after a dozen refusals.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheLoginPause_CountsRefusalsApartFromOutages()
    {
        var clock = new VirtualTimeProvider();
        var pause = new SqlServerLoginPause { Clock = clock };
        var failure = RelationalSharedHelperTests.SqlExceptionWith(10061, errorClass: 20);
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("at once"), CancellationToken.None));
        for (var second = 0; second < 30; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Assert.ThrowsAsync<SqlException>(() => pause.TryAsync(failure, () => Task.FromException<string>(failure), CancellationToken.None));
        }

        clock.Advance(TimeSpan.FromSeconds(1));
        var refused = RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14);
        await Assert.ThrowsAsync<SqlException>(() => pause.TryAsync(failure, () => Task.FromException<string>(refused), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));

        Assert.Equal("in", await pause.TryAsync(refused, () => Task.FromResult("in"), CancellationToken.None));
    }

    /// <summary>
    /// For a while after a login that got through, a refusal of the pool says nothing new: whoever comes logs
    /// in at once, however many they are. After that it is a new incident, which starts with a pause.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheLoginPause_TakesRefusalsForOldNews_ForAWhile()
    {
        var clock = new VirtualTimeProvider();
        var pause = new SqlServerLoginPause { Clock = clock, OldNews = TimeSpan.FromSeconds(10) };
        var failure = RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14);
        var attempt = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("at once"), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal("in", await pause.TryAsync(failure, () => Task.FromResult("in"), CancellationToken.None));

        clock.Advance(TimeSpan.FromSeconds(9));
        var first = pause.TryAsync(failure, () => attempt.Task, CancellationToken.None);
        Assert.Equal("meanwhile", await pause.TryAsync(failure, () => Task.FromResult("meanwhile"), CancellationToken.None));
        attempt.SetResult("in");
        Assert.Equal("in", await first);

        clock.Advance(TimeSpan.FromSeconds(11));
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("a new incident"), CancellationToken.None));
        Assert.NotNull(pause.Failure);
    }

    /// <summary>
    /// Of several that log in at once one may get through after another has failed, with a session that was
    /// there before. That does not end the pause: the next login would be the next to fail.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheLoginPause_IsNotEndedByOneThatBeganBeforeIt()
    {
        var clock = new VirtualTimeProvider();
        var pause = new SqlServerLoginPause { Clock = clock, OldNews = TimeSpan.FromSeconds(10) };
        var failure = RelationalSharedHelperTests.SqlExceptionWith(18456, errorClass: 14);
        var attempt = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("at once"), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal("in", await pause.TryAsync(failure, () => Task.FromResult("in"), CancellationToken.None));

        var straggler = pause.TryAsync(failure, () => attempt.Task, CancellationToken.None);
        await Assert.ThrowsAsync<SqlException>(() => pause.TryAsync(failure, () => Task.FromException<string>(failure), CancellationToken.None));
        attempt.SetResult("in");
        Assert.Equal("in", await straggler);

        Assert.NotNull(pause.Failure);
        Assert.Null(await pause.TryAsync(failure, () => Task.FromResult("too early"), CancellationToken.None));
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal("in", await pause.TryAsync(failure, () => Task.FromResult("in"), CancellationToken.None));
    }

    /// <summary>A store whose logins the scripted server counts, and refuses while told to.</summary>
    private static (SqlServerChannelSql Store, VirtualTimeProvider Clock, LoginCounter Logins) LoginCounting(SqlServer server, bool pooled)
    {
        var logins = new LoginCounter();
        server.Admit = () => Task.FromResult(logins.Admits());
        var connectionString = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = pooled, ApplicationName = $"round69-{Guid.NewGuid():N}" };
        var clock = new VirtualTimeProvider();
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = connectionString.ConnectionString })));
        sql.Clock = clock;
        Prunes(sql) = Stopwatch.GetTimestamp(); // Just done, so that a count opens one connection.
        return (sql, clock, logins);

        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lastSubscriberPruneTicks")]
        static extern ref long Prunes(SqlServerChannelSql store);
    }

    private sealed class LoginCounter
    {
        private int _count;
        private int _refuseNext;

        public volatile bool Refused;

        public int Count => Volatile.Read(ref _count);

        /// <summary>Refuses one more login and lets in those after it.</summary>
        public void RefuseTheNext() => Volatile.Write(ref _refuseNext, 1);

        public bool Admits()
        {
            Interlocked.Increment(ref _count);
            return !Refused && Interlocked.Exchange(ref _refuseNext, 0) == 0;
        }
    }

    // ---------------------------------------------------------------------------------------
    // Pooled connections to a former primary
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Connections opened while the server's name still led to the former primary stay in the pool, and
    /// reads go on working on them. The write that is refused there closes them, so the next attempt
    /// asks for the server again; otherwise the process publishes nothing for as long as they live.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AWriteRefusedAsReadOnly_IsTriedAgainOnANewConnection()
    {
        await using var server = new PgServer();
        var formerPrimary = 0;
        server.Respond = statement =>
        {
            if (!statement.Contains("WITH inserted AS"))
                return Task.FromResult(PgServer.Reply.Command(statement.Sql));

            Interlocked.CompareExchange(ref formerPrimary, statement.Session, 0);
            return Task.FromResult(statement.Session == Volatile.Read(ref formerPrimary)
                ? PgServer.Reply.Error("25006", "cannot execute INSERT in a read-only transaction")
                : PgServer.Reply.Rows([("created_at", PgServer.TimestampTz), ("pg_notify", PgServer.Text)], [WaitStart, null]));
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        var stored = await sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Retention, CancellationToken.None);

        Assert.Equal(WaitStart, stored.CreatedAtUtc);
        Assert.Equal(2, server.Statements.Count(statement => statement.Contains("WITH inserted AS")));
    }

    /// <summary>The same for the writes of a waiter, on which a process that only waits depends. The next attempt is the caller's.</summary>
    [Theory]
    [InlineData("heartbeat")]
    [InlineData("subscriber row")]
    [InlineData("recovery registration")]
    public async Task PostgreSql_AWaitersWriteRefusedAsReadOnly_IsTriedAgainOnANewConnection(string write)
    {
        await using var server = new PgServer();
        var formerPrimary = 0;
        server.Respond = statement =>
        {
            if (!statement.Contains("INSERT INTO"))
                return Task.FromResult(PgServer.Reply.Command(statement.Sql));

            Interlocked.CompareExchange(ref formerPrimary, statement.Session, 0);
            return Task.FromResult(statement.Session == Volatile.Read(ref formerPrimary)
                ? PgServer.Reply.Error("25006", "cannot execute INSERT in a read-only transaction")
                : PgServer.Reply.Command(statement.Sql));
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));
        Task WriteAsync() => write switch
        {
            "heartbeat" => sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Retention, CancellationToken.None),
            "subscriber row" => sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Retention, CancellationToken.None),
            _ => sql.SaveRecoveryStateAsync("corr", new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() }, Retention, CancellationToken.None)
        };

        Assert.Equal("25006", (await Assert.ThrowsAsync<PostgresException>(WriteAsync)).SqlState);
        await WriteAsync();
    }

    /// <inheritdoc cref="PostgreSql_AWriteRefusedAsReadOnly_IsTriedAgainOnANewConnection"/>
    [Theory]
    [InlineData("response")]
    [InlineData("heartbeat")]
    [InlineData("subscriber row")]
    [InlineData("recovery registration")]
    public async Task SqlServer_AWriteRefusedAsReadOnly_IsTriedAgainOnANewConnection(string write)
    {
        await using var server = new SqlServer();
        var logins = 0;
        server.Admit = () =>
        {
            Interlocked.Increment(ref logins);
            return Task.FromResult(true);
        };
        // Everybody who logged in first is on the former primary.
        server.Respond = statement => Task.FromResult(
            !statement.Contains("OUTPUT inserted.created_at") && !statement.Contains("MERGE") ? SqlServer.Reply.Affected(0)
            : Volatile.Read(ref logins) == 1 ? SqlServer.Reply.Error(3906, "Failed to update database \"app\" because the database is read-only.")
            : statement.Contains("MERGE") ? SqlServer.Reply.Affected(1)
            : SqlServer.Reply.Rows([("created_at", SqlServer.Type.DateTime2)], [WaitStart]));
        var pooled = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round69-{Guid.NewGuid():N}" };
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = pooled.ConnectionString })));
        Task WriteAsync() => write switch
        {
            "response" => sql.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Retention, CancellationToken.None),
            "heartbeat" => sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Retention, CancellationToken.None),
            "subscriber row" => sql.UpsertSubscriberAsync("corr", Guid.NewGuid(), "host", Retention, CancellationToken.None),
            _ => sql.SaveRecoveryStateAsync("corr", new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() }, Retention, CancellationToken.None)
        };

        // The response has retries of its own; the other callers come back later.
        if (write != "response")
            Assert.Equal(3906, (await Assert.ThrowsAsync<SqlException>(WriteAsync)).Number);
        await WriteAsync();

        Assert.Equal(2, Volatile.Read(ref logins));
    }

    /// <summary>
    /// While the server stays read-only the pool is closed once and then left alone for a while: every
    /// time costs the application, which may share it, its idle connections.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AServerThatStaysReadOnly_DoesNotCostAConnectionPerWrite()
    {
        await using var server = new PgServer { Respond = _ => Task.FromResult(PgServer.Reply.Error("25006", "cannot execute INSERT in a read-only transaction")) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        for (var write = 0; write < 12; write++)
            await Assert.ThrowsAsync<PostgresException>(() => sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Retention, CancellationToken.None));

        // Two, and room for a machine so slow that the while is over before the loop is.
        Assert.InRange(server.Statements.Select(statement => statement.Session).Distinct().Count(), 2, 5);
    }

    /// <inheritdoc cref="PostgreSql_AServerThatStaysReadOnly_DoesNotCostAConnectionPerWrite"/>
    [Fact]
    public async Task SqlServer_AServerThatStaysReadOnly_DoesNotCostAConnectionPerWrite()
    {
        await using var server = new SqlServer();
        var logins = 0;
        server.Admit = () =>
        {
            Interlocked.Increment(ref logins);
            return Task.FromResult(true);
        };
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Error(3906, "Failed to update database \"app\" because the database is read-only."));
        var pooled = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round69-{Guid.NewGuid():N}" };
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = pooled.ConnectionString })));

        for (var write = 0; write < 12; write++)
            await Assert.ThrowsAsync<SqlException>(() => sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Retention, CancellationToken.None));

        Assert.InRange(Volatile.Read(ref logins), 2, 5);
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: which errors are an outage
    // ---------------------------------------------------------------------------------------

    public static TheoryData<string> MongoOutages =>
    [
        "the wait queue for a server or a connection is full",
        "6", "7", "89", "133", "134", "262", "9001",
        "6 as a write error", "133 as a write error",
        "labelled RetryableError"
    ];

    /// <summary>
    /// Three things the driver throws while the servers are away or overloaded, none of which carries
    /// the write label the classifier looked for: its own full wait queue, the codes with which a
    /// mongos reports a shard it cannot reach, and an overload the server asks to be retried.
    /// </summary>
    [Theory]
    [MemberData(nameof(MongoOutages))]
    public void MongoDb_AServerThatCannotAnswerNow_IsAnOutage(string failure)
    {
        var exception = MongoFailure(failure);

        Assert.True(MongoDbChannelStore.IsTransient(exception));
        Assert.True(TransportCallsTransient(exception));
    }

    /// <summary>A refusal of the command stays permanent, also one the driver built without a server reply.</summary>
    [Theory]
    [InlineData("13")]    // Unauthorized
    [InlineData("11000")] // DuplicateKey
    [InlineData("no server reply")]
    public void MongoDb_ARefusalOfTheCommand_StaysPermanent(string failure)
    {
        var exception = MongoFailure(failure);

        Assert.False(MongoDbChannelStore.IsTransient(exception));
        Assert.False(TransportCallsTransient(exception));
    }

    private static Exception MongoFailure(string failure)
    {
        if (failure.StartsWith("the wait queue", StringComparison.Ordinal))
            return new MongoWaitQueueFullException(failure);

        if (failure.StartsWith("labelled ", StringComparison.Ordinal))
        {
            var labelled = new MongoException("the server is overloaded");
            labelled.AddErrorLabel(failure["labelled ".Length..]);
            return labelled;
        }

        if (failure == "no server reply")
            return new MongoCommandException(MongoReplicationTimeouts.Connection, failure, new BsonDocument());

        if (failure.EndsWith(" as a write error", StringComparison.Ordinal))
            return MongoReplicationTimeouts.Write(writeError: WriteErrorWith(int.Parse(failure.Split(' ')[0], System.Globalization.CultureInfo.InvariantCulture)));

        return new MongoCommandException(
            MongoReplicationTimeouts.Connection,
            "Command failed.",
            new BsonDocument("aggregate", "asyncresponse_channel_subscribers"),
            new BsonDocument { ["ok"] = 0, ["code"] = int.Parse(failure, System.Globalization.CultureInfo.InvariantCulture), ["errmsg"] = "scripted" });
    }

    private static WriteError WriteErrorWith(int code)
        => (WriteError)Activator.CreateInstance(
            typeof(WriteError),
            BindingFlags.Instance | BindingFlags.NonPublic,
            binder: null,
            [ServerErrorCategory.Uncategorized, code, "scripted", new BsonDocument()],
            culture: null)!;

    /// <summary>The verdict of the classifier copy compiled into the transport package.</summary>
    private static bool TransportCallsTransient(Exception exception)
        => (bool)typeof(MongoDbAsyncResponseTransportOptions).Assembly
            .GetType("AsyncResponse.Internal.MongoTransientFaults", throwOnError: true)!
            .GetMethod("IsTransient", BindingFlags.Public | BindingFlags.Static)!
            .Invoke(null, [exception])!;

    // ---------------------------------------------------------------------------------------
    // The poll
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A poll starts reading at the later of the wait's start and its cursor. The cursor is a
    /// disjunction, from which no server derives where to start, so a poll that states only the
    /// wait's start read every row the id had kept since then to find the one new row.
    /// </summary>
    [Theory]
    [InlineData(10)]
    [InlineData(-10)]
    public async Task PostgreSql_APoll_StartsAtTheLaterOfTheWaitsStartAndTheCursor(int cursorOffsetSeconds)
    {
        var cursor = WaitStart.AddSeconds(cursorOffsetSeconds);
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        await sql.LoadMessagesAsync("corr", WaitStart, 16, cursor, LastMessageId, CancellationToken.None);

        var poll = Assert.Single(server.Statements);
        Assert.Single(Regex.Matches(poll.Sql, "created_at >= "));
        Assert.Equal(cursorOffsetSeconds > 0 ? cursor : WaitStart, PgTimestamp(poll.Parameters[1]!));
        Assert.Equal(cursor, PgTimestamp(poll.Parameters[2]!));
    }

    /// <inheritdoc cref="PostgreSql_APoll_StartsAtTheLaterOfTheWaitsStartAndTheCursor"/>
    [Theory]
    [InlineData(10)]
    [InlineData(-10)]
    public async Task SqlServer_APoll_StartsAtTheLaterOfTheWaitsStartAndTheCursor(int cursorOffsetSeconds)
    {
        var cursor = WaitStart.AddSeconds(cursorOffsetSeconds);
        await using var server = new SqlServer();
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        await sql.LoadMessagesAsync("corr", WaitStart, 16, cursor, LastMessageId, CancellationToken.None);

        var poll = Assert.Single(server.Statements);
        Assert.Single(Regex.Matches(poll.Sql, "created_at >= "));
        Assert.Equal((cursorOffsetSeconds > 0 ? cursor : WaitStart).UtcDateTime, poll["since"]);
        Assert.Equal(cursor.UtcDateTime, poll["after_created_at"]);
    }

    /// <summary>
    /// SQL Server prefers a scan of the whole table once an id has kept a few thousand rows, bound or
    /// no bound, so the statement names the index the schema check demands. It also takes a page in
    /// index order and sorts only that: <c>ORDER BY created_at, id</c> over a two-column index sorts
    /// everything after the cursor for every page.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SqlServer_APoll_SeeksTheRequiredIndex_AndSortsOnlyThePage(bool withCursor)
    {
        await using var server = new SqlServer();
        var options = new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() };
        var sql = Created(new SqlServerChannelSql(Options.Create(options)));

        await sql.LoadMessagesAsync("corr", WaitStart, 16, withCursor ? WaitStart : null, withCursor ? LastMessageId : null, CancellationToken.None);

        var poll = Assert.Single(server.Statements).Sql;
        Assert.Contains($"WITH (FORCESEEK([{options.MessageTable}_correlation_created_idx](correlation_id, created_at)))", poll, StringComparison.Ordinal);
        Assert.Matches(@"SELECT TOP \(@limit\) WITH TIES[\s\S]*ORDER BY created_at\s*\) AS page\s+ORDER BY created_at, id\s+OFFSET 0 ROWS FETCH NEXT @limit ROWS ONLY;$", poll);
    }

    /// <inheritdoc cref="PostgreSql_APoll_StartsAtTheLaterOfTheWaitsStartAndTheCursor"/>
    [Theory]
    [InlineData(10)]
    [InlineData(-10)]
    public void MongoDb_APoll_StartsAtTheLaterOfTheWaitsStartAndTheCursor(int cursorOffsetSeconds)
    {
        var cursor = WaitStart.AddSeconds(cursorOffsetSeconds);

        var filter = MongoDbChannelStore.BuildLoadMessagesFilter("corr", WaitStart, cursor, LastMessageId)
            .Render(new RenderArgs<MongoChannelMessageDocument>(BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry));

        Assert.Equal(
            (cursorOffsetSeconds > 0 ? cursor : WaitStart).UtcDateTime,
            filter["created_at"]["$gte"].ToUniversalTime());
        Assert.Contains("$or", filter.Names);
    }

    // ---------------------------------------------------------------------------------------
    // The prunes
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The prunes ride on publishes and registrations, so they take only rows nobody else holds: one
    /// that waited for another session's row lock kept the publish waiting for the command timeout.
    /// Locked and checked in the same step, a row renewed meanwhile is not deleted either; before
    /// the minors of November 2025 PostgreSQL did not look at it again after the wait.
    /// </summary>
    [Fact]
    public async Task PostgreSql_APrune_TakesOnlyRowsNobodyElseHolds()
    {
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        await sql.CountActiveSubscribersAsync("corr", CancellationToken.None);

        var prune = Assert.Single(server.Statements, statement => statement.Contains("DELETE FROM")).Sql;
        Assert.Equal(
            $"DELETE FROM {sql.SubscriberTable} WHERE ctid IN (SELECT ctid FROM {sql.SubscriberTable} WHERE expires_at <= now() LIMIT $1 FOR UPDATE SKIP LOCKED)",
            prune);
    }

    /// <summary>
    /// The SQL Server half. READPAST skips locked rows but is refused under SERIALIZABLE, which a
    /// pooled session may still have from its last user, and it does not cover the index entries a
    /// delete takes along, nor a lock on the whole table: for those the wait itself is short.
    /// </summary>
    [Fact]
    public async Task SqlServer_APrune_TakesOnlyRowsNobodyElseHolds()
    {
        await using var server = new SqlServer();
        server.Respond = statement => Task.FromResult(statement.Contains("COUNT_BIG(*)")
            ? SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [0L])
            : SqlServer.Reply.Affected(0));
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        await sql.CountActiveSubscribersAsync("corr", CancellationToken.None);

        var prune = Assert.Single(server.Statements, statement => statement.Contains("DELETE TOP")).Sql;
        Assert.Contains($"DELETE TOP (1000) FROM {sql.SubscriberTable} WITH (UPDLOCK, ROWLOCK, READPAST) WHERE expires_at <= SYSUTCDATETIME();", prune, StringComparison.Ordinal);
        Assert.StartsWith("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;", prune, StringComparison.Ordinal);
        Assert.Matches(@"SET LOCK_TIMEOUT \d+;[\s\S]*DELETE TOP[\s\S]*SET LOCK_TIMEOUT -1;$", prune);
    }

    /// <summary>
    /// The registrations of a host that crashed are reached only by a prune of the whole table: their
    /// ids are not looked up again. A lookup pruned its own id alone, so with the watchdog off they
    /// stayed, callback arguments and captured context included. A new registration prunes as well:
    /// lookups are for lost responses, and a system may go without one for good.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_ALookupAndARegistration_PruneTheExpiredRegistrationsOfEveryId(bool lookup)
    {
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = Created(new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())));

        for (var operation = 0; operation < 2; operation++)
        {
            if (lookup)
                Assert.Empty(await sql.LoadRecoveryStatesAsync("corr", CancellationToken.None));
            else
                await sql.SaveRecoveryStateAsync("corr", new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() }, Retention, CancellationToken.None);
        }

        // One prune for two operations: throttled like the others.
        var prune = Assert.Single(server.Statements, statement => statement.Contains("DELETE FROM"));
        Assert.Contains(sql.RecoveryTable, prune.Sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $1", prune.Sql, StringComparison.Ordinal);
        Assert.Equal(1000L, BinaryPrimitives.ReadInt64BigEndian(Assert.Single(prune.Parameters)));
    }

    /// <inheritdoc cref="PostgreSql_ALookupAndARegistration_PruneTheExpiredRegistrationsOfEveryId"/>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_ALookupAndARegistration_PruneTheExpiredRegistrationsOfEveryId(bool lookup)
    {
        await using var server = new SqlServer();
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Affected(0));
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        for (var operation = 0; operation < 2; operation++)
        {
            if (lookup)
                Assert.Empty(await sql.LoadRecoveryStatesAsync("corr", CancellationToken.None));
            else
                await sql.SaveRecoveryStateAsync("corr", new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() }, Retention, CancellationToken.None);
        }

        var prune = Assert.Single(server.Statements, statement => statement.Contains("DELETE"));
        Assert.Contains($"DELETE TOP (1000) FROM {sql.RecoveryTable}", prune.Sql, StringComparison.Ordinal);
        Assert.Empty(prune.Parameters);
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: one statement, one plan
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The declared parameter types are part of SQL Server's plan-cache key. Declared at the length
    /// of each value, every new length of an id or an envelope compiled and kept a plan of its own.
    /// </summary>
    [Fact]
    public async Task SqlServer_EveryStatement_DeclaresTheSameTypes_WhateverTheLengthOfTheValues()
    {
        var brief = await EveryStatementAsync("a", "{}", "host");
        var lengthy = await EveryStatementAsync(new string('a', 400), $"\"{new string('x', 3000)}\"", "a-machine-with-a-much-longer-name");

        Assert.NotEmpty(brief);
        Assert.Equal(brief, lengthy);
        // A document that no longer fits a sized type is the same statement too.
        Assert.Equal(brief, await EveryStatementAsync("a", $"\"{new string('x', 9000)}\"", "host"));

        static async Task<List<(string Sql, string Declarations)>> EveryStatementAsync(string correlationId, string json, string instanceId)
        {
            await using var server = new SqlServer();
            server.Respond = statement => Task.FromResult(statement.Contains("OUTPUT inserted.created_at")
                ? SqlServer.Reply.Rows([("created_at", SqlServer.Type.DateTime2)], [WaitStart])
                : SqlServer.Reply.Affected(1));
            // Every operation prunes, so that both runs send the same statements.
            var sql = Created(new SqlServerChannelSql(Options.Create(
                new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString(), PruneInterval = TimeSpan.Zero })));
            var registration = new RecoveryState
            {
                CorrelationId = correlationId,
                RegistrationId = Guid.NewGuid(),
                Context = new Dictionary<string, string> { ["tenant"] = json }
            };

            await sql.SaveRecoveryStateAsync(correlationId, registration, Retention, CancellationToken.None);
            await sql.LoadRecoveryStatesAsync(correlationId, CancellationToken.None);
            await sql.DeleteRecoveryStateAsync(correlationId, registration.RegistrationId, CancellationToken.None);
            await sql.InsertMessageAsync(Guid.NewGuid(), correlationId, json, Retention, CancellationToken.None);
            await sql.LoadMessagesAsync(correlationId, WaitStart, 16, WaitStart, LastMessageId, CancellationToken.None);
            await sql.LoadMessagesByIdAsync(correlationId, [Guid.NewGuid()], CancellationToken.None);
            await sql.UpsertSubscriberAsync(correlationId, registration.RegistrationId, instanceId, Retention, CancellationToken.None);
            await sql.HeartbeatSubscribersAsync(instanceId, [(correlationId, registration.RegistrationId)], Retention, CancellationToken.None);
            await sql.DeleteSubscriberAsync(correlationId, registration.RegistrationId, CancellationToken.None);
            await sql.CountActiveSubscribersAsync(correlationId, CancellationToken.None);
            return [.. server.Statements.Select(statement => (statement.Sql, statement.Declarations))];
        }
    }

    /// <summary>
    /// A sized parameter cuts a longer value off without a word. An id that is too long must not turn
    /// into the id it begins with, whose waiter somebody else holds.
    /// </summary>
    [Fact]
    public async Task SqlServer_AnIdLongerThanTheColumn_IsNotCutDownToAnotherOne()
    {
        await using var server = new SqlServer();
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Rows([("count", SqlServer.Type.BigInt)], [0L]));
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        await sql.CountActiveSubscribersAsync(new string('a', 500), CancellationToken.None);

        var sent = (string)Assert.Single(server.Statements, statement => statement.Contains("COUNT_BIG(*)"))["correlation_id"]!;
        Assert.True(sent.Length > AsyncResponseChannelOptions.MaxCorrelationIdLength, $"{sent.Length} characters were sent.");
    }

    /// <summary>
    /// One heartbeat statement per number of waiters would be a plan of up to a thousand rows for each
    /// of them. The rows are filled up to a few sizes instead, and what fills them renews nothing.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheHeartbeat_HasAFewStatements_NotOnePerNumberOfWaiters()
    {
        await using var server = new SqlServer();
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        var rounds = new List<List<(string CorrelationId, Guid RegistrationId)>>();
        for (var waiters = 1; waiters <= 1000; waiters += 37)
        {
            rounds.Add([.. Enumerable.Range(0, waiters).Select(index => ($"corr-{index}", Guid.NewGuid()))]);
            await sql.HeartbeatSubscribersAsync("host", rounds[^1], Retention, CancellationToken.None);
        }

        Assert.Equal(rounds.Count, server.Statements.Count);
        Assert.InRange(server.Statements.Select(statement => (statement.Sql, statement.Declarations)).Distinct().Count(), 2, 4);
        foreach (var (live, sent) in rounds.Zip(server.Statements))
        {
            Assert.Equal(live, live.Select((_, index) => ((string)sent[$"correlation_id_{index}"]!, (Guid)sent[$"registration_id_{index}"]!)));
            Assert.All(
                sent.Parameters.Where(parameter => parameter.Key.StartsWith("correlation_id_", StringComparison.Ordinal)).Skip(live.Count),
                filler => Assert.Null(filler.Value));
            Assert.Contains("WHERE correlation_id IS NOT NULL", sent.Sql, StringComparison.Ordinal);
        }
    }

    /// <summary>The same for the load of bodies by id, whose left-over places ask for no other message.</summary>
    [Fact]
    public async Task SqlServer_TheLoadById_HasAFewStatements_NotOnePerNumberOfIds()
    {
        await using var server = new SqlServer();
        server.Respond = _ => Task.FromResult(SqlServer.Reply.Affected(0));
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        var asked = new List<Guid[]>();
        foreach (var count in new[] { 1, 2, 9, 10, 11, 64, 100, 101, 640, 1000 })
        {
            asked.Add([.. Enumerable.Range(0, count).Select(_ => Guid.NewGuid())]);
            Assert.Empty(await sql.LoadMessagesByIdAsync("corr", asked[^1], CancellationToken.None));
        }

        Assert.Equal(asked.Count, server.Statements.Count);
        Assert.Equal(4, server.Statements.Select(statement => (statement.Sql, statement.Declarations)).Distinct().Count());
        foreach (var (ids, sent) in asked.Zip(server.Statements))
        {
            var places = sent.Parameters.Where(parameter => parameter.Key.StartsWith("id", StringComparison.Ordinal)).Select(parameter => (Guid)parameter.Value!).ToArray();
            Assert.Equal(ids, places.Take(ids.Length));
            Assert.All(places.Skip(ids.Length), place => Assert.Equal(ids[^1], place));
        }
    }

    /// <summary>
    /// SQL Server joins a heartbeat of many waiters to a scan of the whole subscriber table if it is left to
    /// choose, and such a scan waits for every row another host is writing. A loop join reads the
    /// statement's own rows.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheHeartbeat_ReadsItsOwnRowsOnly()
    {
        await using var server = new SqlServer();
        var sql = Created(new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() })));

        await sql.HeartbeatSubscribersAsync("host", [("corr", Guid.NewGuid())], Retention, CancellationToken.None);

        Assert.EndsWith("OPTION (LOOP JOIN);", Assert.Single(server.Statements).Sql, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: starting on a schema, and the rights that takes
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// CREATE … IF NOT EXISTS asks for the right to create before it looks whether there is anything to
    /// create, and the script runs under a lock every starting host queues for. On a complete schema
    /// the catalog answers alone. (The scripted catalog has no shapes to verify, so the start ends
    /// there; the integration tests go on.)
    /// </summary>
    [Fact]
    public async Task PostgreSql_OnACompleteSchema_AStartSendsNoDdl_AndTakesNoLock()
    {
        await using var server = new PgServer { Respond = Catalog(present: true) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()));

        await Assert.ThrowsAsync<InvalidOperationException>(() => sql.EnsureCreatedAsync());

        Assert.Contains(server.Statements, statement => statement.Contains("pg_attrdef"));
        Assert.All(server.Statements, statement => Assert.DoesNotMatch("CREATE |ALTER |pg_advisory|lock_timeout", statement.Sql));
    }

    /// <summary>
    /// <c>information_schema</c> shows a role only the columns it has a right on, so a forgotten GRANT
    /// read as a missing column: the store asked for a migration that had long been made, or ran an
    /// ALTER TABLE itself.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_WhatTheSchemaHas_IsReadWhereRightsDoNotHideIt(bool autoCreateSchema)
    {
        await using var server = new PgServer { Respond = Catalog(present: true) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { AutoCreateSchema = autoCreateSchema }));

        await Assert.ThrowsAsync<InvalidOperationException>(() => sql.EnsureCreatedAsync());

        Assert.NotEmpty(server.Statements);
        Assert.All(server.Statements, statement => Assert.DoesNotContain("information_schema", statement.Sql, StringComparison.Ordinal));
    }

    /// <summary>
    /// A role that may not create what is missing is told so, with the objects and the section that
    /// lists the rights, not only "permission denied for database".
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARoleThatMayNotCreateWhatIsMissing_IsToldWhatAndWhere()
    {
        var catalog = Catalog(present: false);
        await using var server = new PgServer();
        server.Respond = statement => statement.Contains("CREATE TABLE")
            ? Task.FromResult(PgServer.Reply.Error("42501", "permission denied for schema public"))
            : catalog(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions()));

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => sql.EnsureCreatedAsync());

        Assert.Contains(sql.MessageTable, failure.Message, StringComparison.Ordinal);
        Assert.Contains("docs/postgresql.md", failure.Message, StringComparison.Ordinal);
        Assert.Contains("'Rights of the runtime role'", failure.Message, StringComparison.Ordinal);
        Assert.Equal("42501", Assert.IsType<PostgresException>(failure.InnerException).SqlState);
    }

    /// <summary>
    /// CREATE SCHEMA needs a right on the whole database, which a role that may create tables in its
    /// own schema often lacks. It is sent only when there is no such schema.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_CreatesTheSchema_OnlyWhenItIsNotThere(bool schemaExists)
    {
        var catalog = Catalog(present: false);
        await using var server = new PgServer();
        server.Respond = statement => statement.Contains("FROM pg_catalog.pg_namespace")
            ? Task.FromResult(PgServer.Reply.Rows([("exists", PgServer.Bool)], [schemaExists]))
            : catalog(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var sql = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = "app" }));

        await Assert.ThrowsAsync<InvalidOperationException>(() => sql.EnsureCreatedAsync());

        Assert.Single(server.Statements, statement => statement.Contains("CREATE TABLE IF NOT EXISTS \"app\".\"asyncresponse_channel_messages\""));
        Assert.Equal(!schemaExists, server.Statements.Any(statement => statement.Contains("CREATE SCHEMA IF NOT EXISTS \"app\"")));
    }

    /// <summary>The page grants the runtime role everything on every channel object, and nothing on an object that does not exist.</summary>
    [Fact]
    public async Task PostgreSql_TheDocumentedGrants_CoverEveryChannelObject()
    {
        var options = new PostgreSqlAsyncResponseChannelOptions();
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Port=1;Database=unused;Username=unused;Password=unused");
        var store = new PostgreSqlChannelSql(dataSource, Options.Create(options));

        var grants = Regex.Matches(DocumentedGrants(), @"GRANT (?<rights>[\w, ]+?)\s+ON (?<objects>[^;]+?)\s+TO app_user;")
            .Select(match => (
                Rights: match.Groups["rights"].Value,
                Objects: string.Join(", ", match.Groups["objects"].Value.Split(',').Select(name => Regex.Replace(name.Trim(), @"\s+", " ")).Order(StringComparer.Ordinal))))
            .ToArray();

        (string Rights, string Objects)[] needed =
        [
            ("USAGE", "SCHEMA public"),
            ("SELECT, INSERT, UPDATE, DELETE", $"public.{options.MessageTable}, public.{options.SubscriberTable}, public.{options.RecoveryStateTable}"),
            ("USAGE", $"SEQUENCE public.{store.AckSequenceName}")
        ];
        Assert.Equal(needed, grants);
    }

    /// <summary>The GRANT block of the page's section "Rights of the runtime role".</summary>
    private static string DocumentedGrants()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
            directory = directory.Parent;
        var text = File.ReadAllText(Path.Combine(directory!.FullName, "docs", "postgresql.md"));
        var section = text.IndexOf("### Rights of the runtime role", StringComparison.Ordinal);
        Assert.True(section >= 0, "docs/postgresql.md has no section 'Rights of the runtime role'.");
        var start = text.IndexOf("```sql", section, StringComparison.Ordinal) + "```sql".Length;
        return text[start..text.IndexOf("```", start, StringComparison.Ordinal)];
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: a change stream that falls silent
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A healthy change stream answers about once a second, with an empty batch when nothing happened.
    /// One whose server vanished without closing the connection answers nothing at all, and as long as
    /// the watch waits for it the channel counts on wakes that no longer come. The abandoned read may
    /// still be using the cursor, so that is disposed only once the read has ended.
    /// </summary>
    [Fact]
    public async Task MongoDb_AChangeStreamThatStopsAnswering_EndsTheWatch()
    {
        var clock = new VirtualTimeProvider();
        var cursor = new ScriptedChangeStream();
        using var store = WatchedStore(cursor);
        store.Clock = clock;

        var watch = store.WatchMessagesAsync(_ => Task.CompletedTask, CancellationToken.None);
        var read = await cursor.NextReadAsync();
        await UntilAsync(() => clock.NextTimerDueAt is not null, "No time limit was put on the read of the change stream.");
        clock.Advance(store.WatchReadLimit);

        Assert.Same(watch, await Task.WhenAny(watch, Task.Delay(HangGuard)));
        var failure = await Assert.ThrowsAsync<TimeoutException>(() => watch);
        Assert.Contains("change stream", failure.Message, StringComparison.Ordinal);
        Assert.False(cursor.Disposed.IsCompleted);
        read.TrySetCanceled();
        await cursor.Disposed.WaitAsync(HangGuard);
    }

    /// <summary>
    /// Each read has the limit to itself: quiet seconds that add up to far more than it neither end the
    /// watch nor hold back the wake that follows them.
    /// </summary>
    [Fact]
    public async Task MongoDb_AQuietChangeStream_StaysOpen()
    {
        var clock = new VirtualTimeProvider();
        var cursor = new ScriptedChangeStream();
        using var store = WatchedStore(cursor);
        store.Clock = clock;
        var woken = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();

        var watch = store.WatchMessagesAsync(
            correlationId =>
            {
                woken.TrySetResult(correlationId);
                return Task.CompletedTask;
            },
            stop.Token);
        for (var batch = 0; batch < 5; batch++)
        {
            var read = await cursor.NextReadAsync();
            await UntilAsync(() => clock.NextTimerDueAt is not null, "No time limit was put on the read of the change stream.");
            clock.Advance(store.WatchReadLimit * 0.9);
            Assert.False(watch.IsCompleted);
            Assert.False(woken.Task.IsCompleted);
            read.TrySetResult(true);
        }

        cursor.Current = [InsertFor("corr")];
        (await cursor.NextReadAsync()).TrySetResult(true);
        Assert.Equal("corr", await woken.Task.WaitAsync(HangGuard));

        // A stop does not wait for the read either.
        await cursor.NextReadAsync();
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => watch.WaitAsync(HangGuard));
    }

    private static MongoDbChannelStore WatchedStore(IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>> cursor)
    {
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose);
        database.WithTestNamespace();
        var messages = new Mock<IMongoCollection<MongoChannelMessageDocument>>(MockBehavior.Loose).SelfPinning();
        messages
            .Setup(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(cursor);
        database
            .Setup(db => db.GetCollection<MongoChannelMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(messages.Object);
        database.WithLooseCollection<BsonDocument>();
        database.WithLooseCollection<MongoChannelSubscriberDocument>();
        database.WithLooseCollection<MongoRecoveryStateDocument>();
        return new MongoDbChannelStore(
            database.Object,
            Options.Create(new MongoDbAsyncResponseChannelOptions { AutoCreateIndexes = false, UseOwnershipLedger = false }));
    }

    private static ChangeStreamDocument<MongoChannelMessageDocument> InsertFor(string correlationId)
        => new(
            new BsonDocument
            {
                ["operationType"] = "insert",
                ["fullDocument"] = new BsonDocument { ["correlation_id"] = correlationId }
            },
            BsonSerializer.LookupSerializer<MongoChannelMessageDocument>());

    /// <summary>A change stream whose every read is answered by the test, and which ignores the reader's token.</summary>
    private sealed class ScriptedChangeStream : IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>>
    {
        private readonly System.Threading.Channels.Channel<TaskCompletionSource<bool>> _reads =
            System.Threading.Channels.Channel.CreateUnbounded<TaskCompletionSource<bool>>();
        private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IEnumerable<ChangeStreamDocument<MongoChannelMessageDocument>> Current { get; set; } = [];

        public Task Disposed => _disposed.Task;

        /// <summary>The next read the store started, to be completed by the test.</summary>
        public async Task<TaskCompletionSource<bool>> NextReadAsync() => await _reads.Reader.ReadAsync().AsTask().WaitAsync(HangGuard);

        public Task<bool> MoveNextAsync(CancellationToken cancellationToken = default)
        {
            var read = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _reads.Writer.TryWrite(read);
            return read.Task;
        }

        public bool MoveNext(CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public BsonDocument GetResumeToken() => new();

        public void Dispose() => _disposed.TrySetResult();
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: calls that get no answer
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The driver waits for a reply without a limit. On a connection that a firewall dropped without a
    /// word that is until the operating system gives up, about 15 minutes, and for as long a publish
    /// would hold the one response handler of its host, or the start of a wait its caller.
    /// </summary>
    [Fact]
    public async Task MongoDb_NoCallWaitsForAnAnswerForEver()
    {
        var registration = new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() };
        var calls = new Dictionary<string, Func<MongoDbChannelStore, Task>>
        {
            ["the count of the live waiters"] = store => store.CountActiveSubscribersAsync("corr", CancellationToken.None),
            ["the lookup of the registrations"] = store => store.LoadRecoveryStatesAsync("corr", CancellationToken.None),
            ["the insert"] = store => store.InsertMessageAsync(Guid.NewGuid(), "corr", "{}", Retention, CancellationToken.None),
            ["the acknowledgement poll"] = store => store.IsMessageAcknowledgedAsync(Guid.NewGuid(), CancellationToken.None),
            ["the recovery claim"] = store => store.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None),
            ["the removal of a registration"] = store => store.DeleteRecoveryStateAsync("corr", registration.RegistrationId, CancellationToken.None),
            ["the start of a wait"] = store => store.GetSubscriptionStartAsync(CancellationToken.None),
            ["a registration"] = store => store.SaveRecoveryStateAsync("corr", registration, Retention, CancellationToken.None),
            ["a subscriber"] = store => store.UpsertSubscriberAsync("corr", registration.RegistrationId, "host", Retention, CancellationToken.None),
            ["the removal of a subscriber"] = store => store.DeleteSubscriberAsync("corr", registration.RegistrationId, CancellationToken.None),
            ["the server's time"] = store => store.GetServerTimeUtcAsync(CancellationToken.None),
            ["the opening of the change stream"] = store => store.WatchMessagesAsync(_ => Task.CompletedTask, CancellationToken.None),
            ["the watchdog's scan"] = async store =>
            {
                await foreach (var _ in store.ScanRecoveryStateJsonAsync(CancellationToken.None))
                {
                }
            }
        };
        var running = calls.Select(call =>
        {
            var silent = new SilentMongo(options => options.PublishMaxAttempts = 1);
            return (What: call.Key, silent.Store, silent.Clock, Call: call.Value(silent.Store));
        }).ToArray();

        await UntilAsync(
            () => running.All(call => call.Clock.NextTimerDueAt is not null),
            () => $"No time limit was put on: {string.Join(", ", running.Where(call => call.Clock.NextTimerDueAt is null).Select(call => call.What))}.");
        foreach (var (what, store, clock, call) in running)
        {
            // Long enough for the slowest, the scan, and for what may follow the insert.
            for (var minute = 0; minute < 6 && !call.IsCompleted; minute++)
            {
                clock.Advance(TimeSpan.FromMinutes(1));
                await Task.WhenAny(call, Task.Delay(TimeSpan.FromMilliseconds(200)));
            }

            var failure = await Record.ExceptionAsync(() => call.WaitAsync(HangGuard));
            Assert.True((failure is RecoveryStateUnconfirmedException ? failure.InnerException : failure) is TimeoutException, $"{what} ended with {failure}");
            store.Dispose();
        }
    }

    /// <summary>
    /// A poll for the acknowledgement of a response has half of its publisher's budget at most, and no more than half of
    /// the default one: the next one asks again, over another connection, and at the end of the budget the recovery
    /// claim decides.
    /// </summary>
    [Theory]
    [InlineData(5000, 2500)]
    [InlineData(200, 1000)]
    [InlineData(300_000, 2500)]
    public async Task MongoDb_AnAcknowledgementPoll_DoesNotOutlastThePublishersBudget(int budgetMilliseconds, int limitMilliseconds)
    {
        var silent = new SilentMongo(options => options.DeliveryConfirmationTimeout = TimeSpan.FromMilliseconds(budgetMilliseconds));
        using var store = silent.Store;

        var poll = store.IsMessageAcknowledgedAsync(Guid.NewGuid(), CancellationToken.None);
        await UntilAsync(() => silent.Clock.NextTimerDueAt is not null, "No time limit was put on the poll.");

        Assert.Equal(TimeSpan.FromMilliseconds(limitMilliseconds), silent.Clock.NextTimerDueAt - silent.Clock.GetUtcNow());
        silent.Clock.Advance(TimeSpan.FromMilliseconds(limitMilliseconds));
        var failure = await Assert.ThrowsAsync<TimeoutException>(() => poll.EndsAsync());
        Assert.True(MongoDbChannelStore.IsTransient(failure));
    }

    /// <summary>
    /// An insert that got no answer may have been applied, or may still be. It is repeated under the same
    /// message id, which makes it the same message wherever the first one is, and the driver is told to
    /// let go of the connection. The server gets a limit too, a shorter one: it carries a write through
    /// after its client has hung up, so a slow one is ended there instead of landing after it was given up.
    /// </summary>
    [Fact]
    public async Task MongoDb_AnInsertWithoutAnAnswer_IsRepeatedUnderItsMessageId()
    {
        var silent = new SilentMongo();
        using var store = silent.Store;
        var id = Guid.NewGuid();
        var sent = new List<(Guid Id, TimeSpan? ServerLimit, CancellationToken Token)>();
        silent.Messages
            .Setup(messages => messages.FindOneAndUpdateAsync(
                It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                It.IsAny<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                It.IsAny<CancellationToken>()))
            .Returns((FilterDefinition<MongoChannelMessageDocument> filter, UpdateDefinition<MongoChannelMessageDocument> _, FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> options, CancellationToken token) =>
            {
                sent.Add((Rendered(filter)["_id"].AsGuid, options.MaxTime, token));
                return sent.Count == 1
                    ? new TaskCompletionSource<MongoChannelMessageDocument>().Task
                    : Task.FromResult(new MongoChannelMessageDocument { Id = id, CorrelationId = "corr", CreatedAtUtc = WaitStart.UtcDateTime });
            });

        var insert = store.InsertMessageAsync(id, "corr", "{}", Retention, CancellationToken.None);
        await UntilAsync(() => silent.Clock.NextTimerDueAt is not null, "No time limit was put on the insert.");
        var limit = (silent.Clock.NextTimerDueAt - silent.Clock.GetUtcNow())!.Value;
        silent.Clock.Advance(limit);
        var stored = await insert.WaitAsync(HangGuard);

        Assert.Equal(WaitStart, stored.CreatedAtUtc);
        Assert.Equal([id, id], sent.Select(insertion => insertion.Id));
        await UntilAsync(() => sent[0].Token.IsCancellationRequested, "The driver was not told to give up.");
        // Longer than the replication wait inside it (10 s by default), and over before the client's own.
        Assert.All(sent, insertion => Assert.InRange(insertion.ServerLimit!.Value, TimeSpan.FromSeconds(30), limit - TimeSpan.FromSeconds(1)));
    }

    /// <summary>
    /// A publish that fails is published again under a new message id, by the ingress or the transport. If
    /// the insert that was given up did land, the waiter would get its response twice. So before it fails,
    /// the store looks for the message.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MongoDb_AnInsertThatWasGivenUp_IsLookedForBeforeThePublishFails(bool landed)
    {
        var silent = new SilentMongo(options => options.PublishMaxAttempts = 1);
        using var store = silent.Store;
        var id = Guid.NewGuid();
        var lookedFor = new List<Guid>();
        silent.Messages
            .Setup(messages => messages.FindAsync(
                It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                It.IsAny<CancellationToken>()))
            .Returns((FilterDefinition<MongoChannelMessageDocument> filter, FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> _, CancellationToken _) =>
            {
                lookedFor.Add(Rendered(filter)["_id"].AsGuid);
                return Task.FromResult<IAsyncCursor<MongoChannelMessageDocument>>(new MongoListCursor<MongoChannelMessageDocument>(
                    landed ? [new MongoChannelMessageDocument { Id = id, CorrelationId = "corr", CreatedAtUtc = WaitStart.UtcDateTime }] : []));
            });

        var insert = store.InsertMessageAsync(id, "corr", "{}", Retention, CancellationToken.None);
        await UntilAsync(() => silent.Clock.NextTimerDueAt is not null, "No time limit was put on the insert.");
        silent.Clock.Advance(TimeSpan.FromMinutes(1));

        if (landed)
            Assert.Equal((id, WaitStart, "{}"), await insert.WaitAsync(HangGuard) is { } stored ? (stored.Id, stored.CreatedAtUtc, stored.EnvelopeJson) : default);
        else
            Assert.True(MongoDbChannelStore.IsTransient(await Assert.ThrowsAsync<TimeoutException>(() => insert.EndsAsync())));
        Assert.Equal([id], lookedFor);
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: the first use
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The first use claims the collections in the ownership ledger, looks at their collations and lists or
    /// creates their indexes. Every wait and every publish of the host queues behind it, so none of these
    /// calls may wait for ever either. Whoever waited for a claim that got no answer fails with it, all
    /// together, and the next one starts afresh. Without the other two the channel goes on, as it does when
    /// it may not make them.
    /// </summary>
    [Theory]
    [InlineData("claim a collection", 40, false)]
    [InlineData("list the collections", 30, true)]
    [InlineData("list the indexes", 30, true)]
    public async Task MongoDb_AFirstUseThatIsNeverAnswered_HoldsTheOthersUpOnlyOnce(string silent, int limitSeconds, bool goesOn)
    {
        using var mongo = new FirstUseOfMongo(autoCreateIndexes: false) { HeldUntil = (call, number) => call == silent && number == 1 ? Task.Delay(Timeout.Infinite) : null };

        var counts = Enumerable.Range(0, 3).Select(_ => mongo.CountAsync()).ToArray();
        await UntilAsync(() => mongo.Clock.NextTimerDueAt is not null, $"No time limit was put on the call to {silent}.");
        mongo.Clock.Advance(TimeSpan.FromSeconds(limitSeconds) - TimeSpan.FromMilliseconds(1));
        Assert.All(counts, static count => Assert.False(count.IsCompleted));
        mongo.Clock.Advance(TimeSpan.FromMilliseconds(1));

        foreach (var count in counts)
        {
            var failure = await Record.ExceptionAsync(() => count.WaitAsync(HangGuard));
            if (goesOn)
                Assert.Null(failure);
            else
                Assert.True(MongoDbChannelStore.IsTransient(Assert.IsType<TimeoutException>(failure)));
        }

        var attempts = mongo.Count(silent);
        Assert.Equal(1, attempts);
        Assert.Equal(1, await mongo.CountAsync().WaitAsync(HangGuard));
        Assert.Equal(goesOn ? 4 : 1, mongo.Count("count"));
    }

    /// <summary>
    /// On a replica set that cannot reach a majority every claim waits for its whole <c>wtimeout</c> before it
    /// counts as made. There are four of them, so the limit is one for each, not one for all.
    /// </summary>
    [Fact]
    public async Task MongoDb_AFirstUse_GivesEachOfItsClaimsTheTimeOfAWrite()
    {
        using var mongo = new FirstUseOfMongo(autoCreateIndexes: false);
        mongo.HeldUntil = (call, _) => call == "claim a collection" ? Task.Delay(TimeSpan.FromSeconds(25), mongo.Clock) : null;

        var count = mongo.CountAsync();
        for (var claim = 1; claim <= 4; claim++)
        {
            await UntilAsync(
                () => mongo.Count("claim a collection") == claim && mongo.Clock.NextTimerDueAt - mongo.Clock.GetUtcNow() == TimeSpan.FromSeconds(25),
                $"Claim {claim} was not made.");
            mongo.Clock.Advance(TimeSpan.FromSeconds(25));
        }

        Assert.Equal(1, await count.WaitAsync(HangGuard));
    }

    /// <summary>
    /// An index on a large collection takes as long as it takes, and nobody has to wait for that: without it
    /// a lookup is slower, and an expired document stays longer. So the channel waits half a minute, says so
    /// and goes on. When the build fails after all that is reported too, and the next use makes another attempt.
    /// </summary>
    [Fact]
    public async Task MongoDb_AnIndexBuildThatTakesLong_DoesNotHoldUpTheChannel()
    {
        var build = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mongo = new FirstUseOfMongo(autoCreateIndexes: true) { HeldUntil = (call, number) => call == "create an index" && number == 1 ? build.Task : null };

        var count = mongo.CountAsync();
        await UntilAsync(() => mongo.Clock.NextTimerDueAt is not null, "The first use waits for the indexes without a limit.");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30) - TimeSpan.FromMilliseconds(1));
        Assert.False(count.IsCompleted);
        mongo.Clock.Advance(TimeSpan.FromMilliseconds(1));

        Assert.Equal(1, await count.WaitAsync(HangGuard));
        Assert.Equal(1, await mongo.CountAsync().WaitAsync(HangGuard));
        Assert.Equal(1, mongo.Count("create an index"));
        Assert.Single(mongo.Log.Messages, static message => message.Contains("are still being built", StringComparison.Ordinal));

        build.SetException(new MongoConnectionException(MongoReplicationTimeouts.Connection, "the primary stepped down"));
        await UntilAsync(
            () => mongo.Log.Entries.Any(static entry => entry.Exception is MongoConnectionException && entry.Message.Contains("could not create its indexes", StringComparison.Ordinal)),
            "The failed build was not reported.");
        Assert.Equal(1, await mongo.CountAsync().WaitAsync(HangGuard));
        Assert.Equal(1 + 6, mongo.Count("create an index"));
    }

    /// <summary>The same build when the caller who came first leaves: it is the store's and goes on, and nobody starts it over.</summary>
    [Fact]
    public async Task MongoDb_AnIndexBuildThatTakesLong_IsNotStartedOver()
    {
        var build = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mongo = new FirstUseOfMongo(autoCreateIndexes: true) { HeldUntil = (call, number) => call == "create an index" && number == 1 ? build.Task : null };

        using var leaves = new CancellationTokenSource();
        var first = mongo.CountAsync(leaves.Token);
        await UntilAsync(() => mongo.Clock.NextTimerDueAt is not null, "The first use waits for the indexes without a limit.");
        mongo.Clock.Advance(TimeSpan.FromSeconds(5));
        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(HangGuard));
        Assert.False(mongo.IndexTokenIsCancelled);
        var second = mongo.CountAsync();
        // The first one's wait had 25 s left, so this is the second one's, and the first one's is gone.
        await UntilAsync(() => mongo.Clock.NextTimerDueAt - mongo.Clock.GetUtcNow() == TimeSpan.FromSeconds(30), "The second one does not wait.");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));
        Assert.Equal(1, await second.WaitAsync(HangGuard));
        Assert.Equal(1, mongo.Count("create an index"));

        build.SetResult();
        await UntilAsync(() => mongo.Log.Messages.Any(static message => message.EndsWith("are ready.", StringComparison.Ordinal)), "The end of the build was not reported.");
        Assert.Equal(1, await mongo.CountAsync().WaitAsync(HangGuard));
        Assert.Equal(6, mongo.Count("create an index"));
    }

    /// <summary>
    /// The build can also fail in the moment its wait ends: a driver that finds no server gives up after the
    /// same 30 s. Here it does while the store is still writing that it goes on. That failure counts like a
    /// later one, or nobody would create the indexes until the next start.
    /// </summary>
    [Fact]
    public async Task MongoDb_AnIndexBuildThatFailsAsItsWaitEnds_IsTriedAgain()
    {
        var noServer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mongo = new FirstUseOfMongo(autoCreateIndexes: true) { HeldUntil = (call, number) => call == "create an index" && number == 1 ? noServer.Task : null };
        var failedMeanwhile = false;
        mongo.Log.OnMessage = message =>
        {
            if (!message.Contains("are still being built", StringComparison.Ordinal))
                return;
            noServer.SetException(new TimeoutException("no server was found"));
            failedMeanwhile = ((IAsyncResult)Field(mongo.Store, "_indexWork")).AsyncWaitHandle.WaitOne(HangGuard);
        };

        var count = mongo.CountAsync();
        await UntilAsync(() => mongo.Clock.NextTimerDueAt is not null, "The first use waits for the indexes without a limit.");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));

        Assert.Equal(1, await count.WaitAsync(HangGuard));
        Assert.True(failedMeanwhile);
        Assert.Equal(1, await mongo.CountAsync().WaitAsync(HangGuard));
        Assert.Equal(1 + 6, mongo.Count("create an index"));
    }

    /// <summary>
    /// An index the server refuses at once (another one is in the way, the right to create it is missing)
    /// still fails the first use: that is a mistake in the setup, which somebody has to see.
    /// </summary>
    [Fact]
    public async Task MongoDb_AnIndexTheServerRefuses_FailsTheFirstUse_AndIsTriedAgain()
    {
        using var mongo = new FirstUseOfMongo(autoCreateIndexes: true)
        {
            HeldUntil = static (call, number) => call == "create an index" && number == 1
                ? Task.FromException(new MongoCommandException(MongoReplicationTimeouts.Connection, "not authorized", new BsonDocument(), new BsonDocument { ["ok"] = 0, ["code"] = 13 }))
                : null
        };

        Assert.Equal(13, (await Assert.ThrowsAsync<MongoCommandException>(() => mongo.CountAsync().WaitAsync(HangGuard))).Code);
        Assert.Equal(1, await mongo.CountAsync().WaitAsync(HangGuard));
        Assert.Equal(1 + 6, mongo.Count("create an index"));
    }

    /// <summary>A disposed store lets go of the build without calling it a failure, however often it is disposed.</summary>
    [Fact]
    public async Task MongoDb_ADisposedStore_LetsGoOfItsIndexBuild()
    {
        var build = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var mongo = new FirstUseOfMongo(autoCreateIndexes: true) { HeldUntil = (call, number) => call == "create an index" && number == 1 ? build.Task : null };
        var count = mongo.CountAsync();
        await UntilAsync(() => mongo.Clock.NextTimerDueAt is not null, "The first use waits for the indexes without a limit.");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));
        Assert.Equal(1, await count.WaitAsync(HangGuard));

        mongo.Dispose();
        mongo.Dispose();
        Assert.True(mongo.IndexTokenIsCancelled);
        build.SetCanceled();
        await ((Task)Field(mongo.Store, "_indexWork")).ContinueWith(static _ => { }, TaskScheduler.Default).WaitAsync(HangGuard);

        Assert.DoesNotContain(mongo.Log.Messages, static message => message.Contains("could not create its indexes", StringComparison.Ordinal));
    }

    /// <summary>
    /// A store whose first use is still to come, over a mocked driver that records the calls of that use by
    /// name and holds back those that <see cref="HeldUntil"/> picks. The time limits run on <see cref="Clock"/>.
    /// </summary>
    private sealed class FirstUseOfMongo : IDisposable
    {
        private readonly List<string> _calls = [];
        private CancellationToken _indexToken;

        public FirstUseOfMongo(bool autoCreateIndexes)
        {
            var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
            database
                .Setup(item => item.ListCollectionsAsync(It.IsAny<ListCollectionsOptions>(), It.IsAny<CancellationToken>()))
                .Returns(() => AnswerAsync<IAsyncCursor<BsonDocument>>("list the collections", () => new MongoListCursor<BsonDocument>([])));
            var ledger = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning();
            ledger
                .Setup(item => item.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => AnswerAsync<BsonDocument>("claim a collection", static () => null!));
            database
                .Setup(item => item.GetCollection<BsonDocument>("asyncresponse_ownership", It.IsAny<MongoCollectionSettings>()))
                .Returns(ledger.Object);
            Indexed<MongoRecoveryStateDocument>(database);
            Indexed<MongoChannelMessageDocument>(database);
            Indexed<MongoChannelSubscriberDocument>(database)
                .Setup(item => item.CountDocumentsAsync(It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(), It.IsAny<CountOptions>(), It.IsAny<CancellationToken>()))
                .Returns(() => AnswerAsync("count", static () => 1L));
            var options = new MongoDbAsyncResponseChannelOptions { AutoCreateIndexes = autoCreateIndexes, UseOwnershipLedger = true };
            Store = new MongoDbChannelStore(database.Object, Options.Create(options), logger: Log) { Clock = Clock };
        }

        public MongoDbChannelStore Store { get; }

        public VirtualTimeProvider Clock { get; } = new();

        public CollectingLogger Log { get; } = new();

        /// <summary>What a call waits for before it is answered, by name and number (from 1 for each name); it fails when that fails.</summary>
        public Func<string, int, Task?> HeldUntil { get; set; } = static (_, _) => null;

        public bool IndexTokenIsCancelled => _indexToken.IsCancellationRequested;

        /// <summary>An operation of the channel, which is the first one to need the collections or queues behind it.</summary>
        public Task<long> CountAsync(CancellationToken cancellationToken = default) => Store.CountActiveSubscribersAsync("corr", cancellationToken);

        public int Count(string call)
        {
            lock (_calls)
                return _calls.Count(made => made == call);
        }

        public void Dispose() => Store.Dispose();

        private Mock<IMongoCollection<T>> Indexed<T>(Mock<IMongoDatabase> database)
        {
            var indexes = new Mock<IMongoIndexManager<T>>(MockBehavior.Loose);
            indexes
                .Setup(item => item.ListAsync(It.IsAny<CancellationToken>()))
                .Returns(() => AnswerAsync<IAsyncCursor<BsonDocument>>("list the indexes", () => new MongoListCursor<BsonDocument>([])));
            indexes
                .Setup(item => item.CreateOneAsync(It.IsAny<CreateIndexModel<T>>(), It.IsAny<CreateOneIndexOptions>(), It.IsAny<CancellationToken>()))
                .Returns((CreateIndexModel<T> _, CreateOneIndexOptions _, CancellationToken token) =>
                {
                    _indexToken = token;
                    return AnswerAsync("create an index", static () => "index");
                });
            var collection = database.WithLooseCollection<T>();
            collection.SetupGet(item => item.Indexes).Returns(indexes.Object);
            return collection;
        }

        private async Task<T> AnswerAsync<T>(string call, Func<T> answer)
        {
            int number;
            lock (_calls)
            {
                _calls.Add(call);
                number = _calls.Count(made => made == call);
            }

            // Not back to the test's own context, which may be blocked in a logger.
            if (HeldUntil(call, number) is { } held)
                await held.ConfigureAwait(false);
            return answer();
        }
    }

    /// <summary>A store over a database that accepts every command and answers none, and its clock.</summary>
    private sealed class SilentMongo
    {
        public SilentMongo(Action<MongoDbAsyncResponseChannelOptions>? configure = null)
        {
            var client = new Mock<IMongoClient>(MockBehavior.Loose) { DefaultValueProvider = NeverEnding.Tasks };
            client.SetupGet(item => item.Settings).Returns(MongoClientSettings.FromConnectionString("mongodb://localhost:27017"));
            var database = new Mock<IMongoDatabase>(MockBehavior.Loose) { DefaultValueProvider = NeverEnding.Tasks };
            database.SetupGet(item => item.DatabaseNamespace).Returns(new DatabaseNamespace("silent"));
            database.SetupGet(item => item.Client).Returns(client.Object);
            Messages = Silent<MongoChannelMessageDocument>(database);
            Silent<MongoChannelSubscriberDocument>(database);
            Silent<MongoRecoveryStateDocument>(database);
            Silent<BsonDocument>(database);
            var options = new MongoDbAsyncResponseChannelOptions { AutoCreateIndexes = false, UseOwnershipLedger = false };
            configure?.Invoke(options);
            Store = Created(new MongoDbChannelStore(database.Object, Options.Create(options)));
            Store.Clock = Clock;
        }

        public Mock<IMongoCollection<MongoChannelMessageDocument>> Messages { get; }

        public MongoDbChannelStore Store { get; }

        public VirtualTimeProvider Clock { get; } = new();

        private static Mock<IMongoCollection<T>> Silent<T>(Mock<IMongoDatabase> database)
        {
            var collection = new Mock<IMongoCollection<T>>(MockBehavior.Loose) { DefaultValueProvider = NeverEnding.Tasks }.SelfPinning();
            database.Setup(item => item.GetCollection<T>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>())).Returns(collection.Object);
            return collection;
        }

        private sealed class NeverEnding : LookupOrFallbackDefaultValueProvider
        {
            public static readonly NeverEnding Tasks = new();

            private NeverEnding()
                => Register(typeof(Task<>), (type, _) => typeof(NeverEnding)
                    .GetMethod(nameof(Never), BindingFlags.NonPublic | BindingFlags.Static)!
                    .MakeGenericMethod(type.GetGenericArguments())
                    .Invoke(null, null)!);

            private static Task<T> Never<T>() => new TaskCompletionSource<T>().Task;
        }
    }

    private static BsonDocument Rendered(FilterDefinition<MongoChannelMessageDocument> filter)
        => filter.Render(new RenderArgs<MongoChannelMessageDocument>(BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry));

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    private static PostgresException Postgres(string sqlState) => new("scripted", "ERROR", "ERROR", sqlState);

    /// <summary>Answers Npgsql's own question whether the host is a standby; everything else succeeds without rows.</summary>
    private static Func<PgServer.Statement, Task<PgServer.Reply>> InRecovery(bool standby)
        => statement => Task.FromResult(
            statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("pg_is_in_recovery", PgServer.Bool)], [standby])
            : statement.Contains("SHOW default_transaction_read_only") ? PgServer.Reply.Rows([("default_transaction_read_only", PgServer.Text)], ["off"])
            : PgServer.Reply.Command(statement.Sql));

    private const int ClosedPort = 1;
    private const int OtherClosedPort = 2;

    private static string Hosts(int first, int second)
        => $"Host=127.0.0.1:{first},127.0.0.1:{second};Username=fake;Password=fake;Database=fake;SSL Mode=Disable;Gss Encryption Mode=Disable;" +
           "Server Compatibility Mode=NoTypeLoading;No Reset On Close=true;Timeout=5";

    /// <summary>What a data source over these hosts, told to use the primary, throws for an open.</summary>
    private static async Task<Exception> FailureOfAnOpenAsync(string hosts)
    {
        await using var dataSource = new NpgsqlDataSourceBuilder(hosts).BuildMultiHost();
        return await Assert.ThrowsAnyAsync<NpgsqlException>(
            async () => await dataSource.WithTargetSession(TargetSessionAttributes.Primary).OpenConnectionAsync());
    }

    /// <summary>
    /// The catalog reads of a start, on a schema with every object of this version or with none of
    /// them. The verification behind them finds nothing, which ends the start.
    /// </summary>
    private static Func<PgServer.Statement, Task<PgServer.Reply>> Catalog(bool present)
        => statement => Task.FromResult(statement switch
        {
            _ when statement.Contains("c.relkind = 'S'") => PgServer.Reply.Rows(
                [("acked_seq", PgServer.Bool), ("ack_sequence", PgServer.Bool), ("recovery", PgServer.Bool), ("messages", PgServer.Bool), ("subscribers", PgServer.Bool)],
                [present, present, present, present, present]),
            _ when statement.Contains("data_type = 'jsonb'") => PgServer.Reply.Rows(
                [("recovery_claimed", PgServer.Bool), ("acked_seq", PgServer.Bool), ("envelope_jsonb", PgServer.Bool), ("state_jsonb", PgServer.Bool)],
                [true, true, false, false]),
            _ when statement.Contains("pg_catalog.pg_index") => PgServer.Reply.Rows([("usable", PgServer.Bool)], [true]),
            _ => PgServer.Reply.Command(statement.Sql)
        });

    private static DateTimeOffset PgTimestamp(byte[] value)
        => new(new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddTicks(BinaryPrimitives.ReadInt64BigEndian(value) * 10), TimeSpan.Zero);

    /// <summary>Marks a store's one-time schema work as done, so the scripted server sees only the statements under test.</summary>
    private static T Created<T>(T store) where T : class
    {
        typeof(T).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);
        return store;
    }

    private static object Field(object target, string name)
        => target.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(target)!;

    private static Task UntilAsync(Func<bool> reached, string otherwise) => UntilAsync(reached, () => otherwise);

    private static async Task UntilAsync(Func<bool> reached, Func<string> otherwise)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!reached())
        {
            if (guard.IsCancellationRequested)
                Assert.Fail(otherwise());
            await Task.Delay(5);
        }
    }
}
