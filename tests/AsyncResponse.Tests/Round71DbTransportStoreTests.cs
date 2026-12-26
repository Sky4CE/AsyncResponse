using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Moq;
using Npgsql;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Transactions;
using Xunit;
using static AsyncResponse.Tests.SqlServerTransportStorePruneTests;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The queue tables of the database transports: what a start needs of the database, how a publish wakes the subscribers, and
/// what the statements tell the server and the driver about themselves.
/// </summary>
public sealed class Round71DbTransportStoreTests
{
    private const string QueueTable = "asyncresponse_transport_messages";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- the first use

    /// <summary>
    /// PostgreSQL asks for the right to create in the whole database before it looks whether the schema is there. A role that
    /// may create tables in its schema, and nothing else, has to get along with that.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASchema_IsCreatedOnlyWhereItIsMissing(bool isThere)
    {
        var catalog = Round69DbTransportTests.PostgreSqlCatalog(createdIndex: true);
        var tableIsThere = false;
        await using var server = new PgServer
        {
            Respond = statement =>
            {
                if (statement.Contains("CREATE SCHEMA") && isThere)
                    return Task.FromResult(PgServer.Reply.Error("42501", "permission denied for database app"));
                if (statement.Contains("CREATE TABLE"))
                    tableIsThere = true;
                if (statement.Contains("pg_catalog.pg_namespace WHERE nspname"))
                    return Task.FromResult(PgServer.Reply.Rows([("exists", PgServer.Bool)], [isThere]));
                return statement.Contains("SELECT EXISTS") && !tableIsThere
                    ? Task.FromResult(PgServer.Reply.Rows([("exists", PgServer.Bool)], [false]))
                    : catalog(statement);
            }
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));

        await store.EnsureCreatedAsync();

        Assert.True(tableIsThere);
        Assert.Equal(!isThere, server.Statements.Any(static statement => statement.Contains("CREATE SCHEMA")));
    }

    /// <summary>
    /// In a SQL_ASCII database PostgreSQL stores bytes and checks nothing. One that is no ASCII could never be read again, and
    /// its row would stand in the way of the queue. The transport says so before it stores anything.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASqlAsciiDatabase_IsRefusedByName(bool autoCreateSchema)
    {
        await using var server = new PgServer { ServerEncoding = "SQL_ASCII", Respond = Round69DbTransportTests.PostgreSqlCatalog(createdIndex: true) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions { AutoCreateSchema = autoCreateSchema }));

        var refused = await Record.ExceptionAsync(() => store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));

        Assert.Contains("SQL_ASCII", Assert.IsType<InvalidOperationException>(refused).Message, StringComparison.Ordinal);
        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("INSERT INTO"));
    }

    /// <summary>
    /// Every host of a fleet comes by the schema's lock at its first use, and one that stands still while it has it would
    /// keep all the others out. With nothing to create there is no reason to ask for it.
    /// </summary>
    [Fact]
    public async Task SqlServer_WithACompleteTable_AsksForNoLock()
    {
        var catalog = new SqlServerQueueCatalog { ReadyIndex = true, CreatedIndex = true, LockIsHeld = true };
        await using var server = new TdsServer { Respond = catalog.AnswerAsync };
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));

        await store.EnsureCreatedAsync().WaitAsync(HangGuard);

        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("CREATE ") || statement.Contains("sp_getapplock"));

        // Verified once and for all, as after the DDL.
        var statements = server.Statements.Count;
        await store.EnsureCreatedAsync();
        Assert.Equal(statements, server.Statements.Count);
    }

    /// <summary>What is missing is still created, whichever part of it.</summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    public async Task SqlServer_CreatesWhatIsMissing(bool table, bool readyIndex, bool createdIndex)
    {
        var catalog = new SqlServerQueueCatalog { Table = table, ReadyIndex = readyIndex, CreatedIndex = createdIndex };
        await using var server = new TdsServer { Respond = catalog.AnswerAsync };
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));

        await store.EnsureCreatedAsync().WaitAsync(HangGuard);

        Assert.True(catalog is { Table: true, ReadyIndex: true, CreatedIndex: true });
        Assert.Contains(server.Statements, static statement => statement.Contains("sp_getapplock"));
    }

    /// <summary>
    /// While another host builds the table's index, the catalog's rows about it are locked, for as long as the build takes.
    /// The look does not wait for that, and the start fails as soon as before, with the reason.
    /// </summary>
    [Fact]
    public async Task SqlServer_WhileAnotherHostBuildsTheIndex_FailsAtOnceAndSaysWhy()
    {
        var catalog = new SqlServerQueueCatalog { ReadyIndex = true, CreatedIndex = true, IsBeingBuilt = true };
        await using var server = new TdsServer { Respond = catalog.AnswerAsync };
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));

        await Assert.ThrowsAsync<SqlException>(() => store.EnsureCreatedAsync().WaitAsync(HangGuard));

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => store.EnsureCreatedAsync());
        Assert.Contains("another host is building the table's indexes", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// SQL Server refuses a claim's OUTPUT clause on a table with a trigger for updates, and nothing would ever be run. The first
    /// use says which trigger it is.
    /// </summary>
    [Theory]
    [InlineData("UPDATE", true)]
    [InlineData("INSERT", false)]
    [InlineData("DELETE", false)]
    public async Task SqlServer_ATriggerForUpdates_IsRefusedByName(string action, bool isRefused)
    {
        var catalog = new SqlServerQueueCatalog { ReadyIndex = true, CreatedIndex = true, Trigger = ("audit", action) };
        await using var server = new TdsServer { Respond = catalog.AnswerAsync };
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));

        var refused = await Record.ExceptionAsync(() => store.EnsureCreatedAsync().WaitAsync(HangGuard));

        if (isRefused)
            Assert.Contains("'audit'", Assert.IsType<InvalidOperationException>(refused).Message, StringComparison.Ordinal);
        else
            Assert.Null(refused);
    }

    // ---------------------------------------------------------------- the wake-up of a publish

    /// <summary>
    /// PostgreSQL commits the transactions that send a NOTIFY one after the other, and each holds its place until its commit is on
    /// disk. So the NOTIFY goes in a transaction of its own behind the job, which has nothing to write: the job's commit
    /// shares its flush with all the others. Both travel together.
    /// </summary>
    [Fact]
    public async Task TheNotifyOfAPublish_IsATransactionOfItsOwn()
    {
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = Store(dataSource);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);

        var insert = Assert.Single(server.Statements, static statement => statement.Contains("INSERT INTO"));
        var notify = Assert.Single(server.Statements, static statement => statement.Contains("pg_notify"));
        Assert.Equal(insert.Session, notify.Session);
        Assert.True(notify.Sync > insert.Sync, "The NOTIFY is part of the transaction that stores the job.");
        Assert.Equal("worker", notify.Text(1));
    }

    /// <summary>
    /// The job is stored by then. That nobody was woken for it costs a poll interval, and is no failed publish. A server that refuses one
    /// notification refuses them all, which is a warning, but not for every job.
    /// </summary>
    [Fact]
    public async Task ANotifyThatFails_IsNoFailedPublish()
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(statement.Contains("pg_notify")
                ? PgServer.Reply.Error("54000", "too many notifications in the NOTIFY queue")
                : PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var lines = new DbLeveledLog();
        using var log = LoggerFactory.Create(builder => builder.AddProvider(lines).SetMinimumLevel(LogLevel.Trace));
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()), log.CreateLogger<PostgreSqlTransportStore>());
        DbQueueRig.Prelatch(store);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);

        Assert.Equal(2, server.Statements.Count(static statement => statement.Contains("INSERT INTO")));
        Assert.Equal(
            [LogLevel.Warning, LogLevel.Debug],
            lines.All.Where(static line => line.Message.Contains("The NOTIFY for a message on queue worker has failed", StringComparison.Ordinal)).Select(static line => line.Level));
    }

    /// <summary>
    /// But the job's own failure is the publish's, although a NOTIFY for it has been sent along. A standby refuses both, which the
    /// driver makes one failure without a code of.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnInsertThatFails_IsAFailedPublish(bool theNotifyFailsToo)
    {
        var isOutOfOrder = true;
        await using var server = new PgServer
        {
            Respond = statement => Task.FromResult(statement.Contains("FOR UPDATE SKIP LOCKED") ? DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "job"))
                : isOutOfOrder && statement.Contains("INSERT INTO") ? PgServer.Reply.Error("42501", "permission denied for table asyncresponse_transport_messages")
                : isOutOfOrder && theNotifyFailsToo ? PgServer.Reply.Error("54000", "too many notifications in the NOTIFY queue")
                : PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + ";Maximum Pool Size=1");
        using var store = Store(dataSource);

        var failure = await Assert.ThrowsAsync<PostgresException>(() => store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));
        Assert.Equal("42501", failure.SqlState);

        // Nothing of it is left on the connection, or the next statements would take the answers for their own.
        isOutOfOrder = false;
        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
        Assert.Equal("job", (await store.TryClaimAsync("worker", Lease, CancellationToken.None))?.Payload);
        Assert.Single(server.Statements.Select(static statement => statement.Session).Distinct());
    }

    /// <summary>In the caller's transaction there is nothing to wake anybody for until the caller commits, so it belongs to that commit.</summary>
    [Fact]
    public async Task TheNotifyOfAPublish_InTheCallersTransaction_GoesWithItsCommit()
    {
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = Store(dataSource);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
            var insert = Assert.Single(server.Statements, static statement => statement.Contains("INSERT INTO"));
            var notify = Assert.Single(server.Statements, static statement => statement.Contains("pg_notify"));
            Assert.Equal(insert.Session, notify.Session);
            Assert.DoesNotContain(server.TransactionControl, static control => control.Contains("COMMIT", StringComparison.OrdinalIgnoreCase));
            scope.Complete();
        }
    }

    /// <summary>
    /// The documented statement asks the headers of a dead letter for the queue it came from. PostgreSQL's JSON functions fail over a NUL
    /// character anywhere in the document, and one such dead letter would keep all others from being put back.
    /// </summary>
    [Fact]
    public async Task TheHeadersOfADeadLetter_HaveNoCharacterThatPostgreSqlCannotRead()
    {
        await using var server = new PgServer();
        server.Respond = static statement => Task.FromResult(statement.Contains("FOR UPDATE SKIP LOCKED")
            ? DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}", """{"no\u0000te":"a\u0000b"}"""))
            : PgServer.Reply.Command(statement.Sql));
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = Store(dataSource);
        var delivery = await store.TryClaimAsync("worker", Lease, CancellationToken.None);

        Assert.True(await delivery!.DeadLetterAsync(new InvalidOperationException("a\0b"), true, CancellationToken.None));

        var burial = Assert.Single(server.Statements, static statement => statement.Contains("SET queue ="));
        var headers = burial.Text(int.Parse(System.Text.RegularExpressions.Regex.Match(burial.Sql, @"headers_json = \$(\d+)").Groups[1].Value) - 1)!;
        Assert.DoesNotContain("u0000", headers, StringComparison.Ordinal);
        Assert.Contains("AR-DeadLetter-Source-Queue", headers, StringComparison.Ordinal);
        Assert.Contains("te\":\"a\\uFFFDb\"", headers, StringComparison.Ordinal);
    }

    /// <summary>
    /// The column's own default is the time at which the transaction began. A job that the caller publishes at the end of a long one
    /// would queue among those that were claimed long ago. It is available from its insert on.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData(5)]
    public async Task APublish_IsAvailableFromItsInsertOn(int? delaySeconds)
    {
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = Store(dataSource);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None, delaySeconds is { } delay ? TimeSpan.FromSeconds(delay) : null);

        var insert = Assert.Single(server.Statements, static statement => statement.Contains("INSERT INTO"));
        Assert.Contains("available_at)", insert.Sql, StringComparison.Ordinal);
        Assert.Contains("clock_timestamp()", insert.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("now()", insert.Sql, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- what the statements say of themselves

    /// <summary>
    /// With automatic preparation PostgreSQL keeps one plan per statement and session, made for the table as it was, and a queue is
    /// empty most of the time. Each recurring statement asks for a plan of its own.
    /// </summary>
    [Fact]
    public async Task EveryRecurringStatement_IsPlannedForTheTableAsItIs()
    {
        await using var server = new PgServer
        {
            Respond = static statement => Task.FromResult(statement.Contains("FOR UPDATE SKIP LOCKED") && statement.Contains("RETURNING")
                ? DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}"))
                : PgServer.Reply.Command(statement.Sql))
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + ";Max Auto Prepare=20;Auto Prepare Min Usages=1000"); // sent as text each time
        using var store = new PostgreSqlTransportStore(
            dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions { DeadLetterRetention = TimeSpan.FromDays(1) }));
        DbQueueRig.Prelatch(store);

        var claim = (await store.TryClaimAsync("worker", Lease, CancellationToken.None))!;
        Assert.True(await claim.RenewAsync(CancellationToken.None));
        await claim.NakAsync(TimeSpan.FromSeconds(1));
        await claim.AckAsync();
        await claim.DeadLetterAsync(new InvalidOperationException("the job failed"), true, CancellationToken.None);
        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None); // and its prune

        var statements = server.Statements;
        foreach (var part in new[] { "ORDER BY available_at", "SET locked_until", "SET available_at", "DELETE FROM", "dead_letter_reason = ", "ctid IN" })
        {
            var at = statements.ToList().FindIndex(statement => statement.Contains(part));
            Assert.True(at >= 0, $"No statement has '{part}'.");
            Assert.True(at > 0 && statements[at - 1].Contains("plan_cache_mode"), $"Nothing asks for a plan of its own for the statement with '{part}'.");
            Assert.Equal((statements[at].Session, statements[at].Sync), (statements[at - 1].Session, statements[at - 1].Sync)); // it holds for one transaction
        }
    }

    /// <summary>
    /// The database raises the default isolation level, and PostgreSQL refuses claims for it. At SERIALIZABLE the hosts of a queue refuse
    /// each other over and over, because all their claims begin on the same page of the index: a claim gave up after ten tries, and its
    /// subscriber took a pause. READ COMMITTED is all that a claim needs. Once one has been refused they go on there, in one round trip as ever.
    /// </summary>
    [Theory]
    [InlineData("")]
    [InlineData(";Max Auto Prepare=20;Auto Prepare Min Usages=1000")] // which puts one more statement in front
    public async Task PostgreSql_OnceAClaimIsRefusedForItsIsolationLevel_TheyGoOnAtReadCommitted(string settings)
    {
        var deadlocks = 1;
        await using var server = new PgServer();
        server.Respond = statement => Task.FromResult(
            !statement.Contains("FOR UPDATE SKIP LOCKED") ? PgServer.Reply.Command(statement.Sql)
            : RoundTrip(statement)[0] != "BEGIN ISOLATION LEVEL READ COMMITTED" ? PgServer.Reply.Error("40001", "could not serialize access due to read/write dependencies among transactions")
            : Interlocked.Decrement(ref deadlocks) >= 0 ? PgServer.Reply.Error("40P01", "deadlock detected")
            : DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}")));
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + settings);
        using var store = Store(dataSource);

        for (var claim = 0; claim < 2; claim++)
            Assert.NotNull(await store.TryClaimAsync("worker", Lease, CancellationToken.None));

        var claims = server.Statements.Where(static statement => statement.Contains("FOR UPDATE SKIP LOCKED")).Select(RoundTrip).ToList();
        Assert.Equal(4, claims.Count); // one refused for its level, one in a deadlock, and two that took a job
        Assert.DoesNotContain(claims[0], static sql => sql.StartsWith("BEGIN", StringComparison.Ordinal));
        Assert.All(claims.Skip(2), static trip => Assert.Equal("COMMIT", trip[^1]));
        Assert.Equal(["ROLLBACK"], server.TransactionControl); // the deadlock's: its transaction does not go back to the pool with the session

        string[] RoundTrip(PgServer.Statement statement)
            => [.. server.Statements.Where(other => (other.Session, other.Sync) == (statement.Session, statement.Sync)).Select(static other => other.Sql)];
    }

    /// <summary>
    /// The application's connection string may allow statements of any length. A claim that goes out on a connection which has died
    /// without a word still ends, after as long as its lease would last, and the next one gets another connection.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task AClaimWithoutAnAnswer_EndsByItself(Provider provider)
    {
        var claims = 0;
        Func<Task<object?>> claimAsync;
        await using var resources = new Resources();
        if (provider == Provider.PostgreSql)
        {
            var server = resources.Add(new PgServer());
            server.Respond = statement => !statement.Contains("FOR UPDATE SKIP LOCKED") ? Task.FromResult(PgServer.Reply.Command(statement.Sql))
                : Interlocked.Increment(ref claims) == 1 ? new TaskCompletionSource<PgServer.Reply>().Task
                : Task.FromResult(DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}")));
            var dataSource = resources.Add(NpgsqlDataSource.Create(server.ConnectionString() + ";Command Timeout=0"));
            var store = Store(dataSource);
            claimAsync = async () => await store.TryClaimAsync("worker", TimeSpan.FromSeconds(1), CancellationToken.None);
        }
        else
        {
            var server = resources.Add(new TdsServer { IgnoresAttention = true });
            server.Respond = statement => !statement.Contains("WITH next AS") ? Task.FromResult(TdsServer.Reply.Affected(1))
                : Interlocked.Increment(ref claims) == 1 ? new TaskCompletionSource<TdsServer.Reply>().Task
                : Task.FromResult(DbClaimReply.SqlServer(statement, new(Guid.NewGuid(), "{}")));
            var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() + ";Command Timeout=0" }));
            DbQueueRig.Prelatch(store);
            claimAsync = async () => await store.TryClaimAsync("worker", TimeSpan.FromSeconds(1), CancellationToken.None);
        }

        var silent = claimAsync();
        var ended = await Task.WhenAny(silent, Task.Delay(HangGuard));

        Assert.True(ended == silent, "The claim waits for an answer without a limit.");
        var error = await Record.ExceptionAsync(() => silent);
        Assert.NotNull(error);
        Assert.DoesNotContain("The next one gets", error.Message, StringComparison.Ordinal); // The connection is dead, and that is all there is to it.
        Assert.NotNull(await claimAsync().WaitAsync(HangGuard));
    }

    /// <summary>
    /// Without its index a claim reads the whole table. The server ends it at the time limit, and says so. The next one gets twice the time, or
    /// the queue would stand still, and the log says what is missing.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task AClaimThatTheServerHasToEnd_IsFollowedByOneWithMoreTime(Provider provider)
    {
        // Five seconds is the shortest limit. The first claim never comes to an end, and the others take six.
        var claims = 0;
        async Task<string> FindAJobAsync()
        {
            await Task.Delay(Interlocked.Increment(ref claims) == 1 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(6));
            return "{}";
        }

        var (lease, soon, log, ingress) = (TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(10), new CollectingLogger(), new JobsOnly());
        await using var resources = new Resources();
        Microsoft.Extensions.Hosting.BackgroundService subscriber;
        if (provider == Provider.PostgreSql)
        {
            var server = resources.Add(new PgServer { EndsStatementsOnRequest = true });
            server.Respond = async statement => statement.Contains("FOR UPDATE SKIP LOCKED")
                ? DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), await FindAJobAsync()))
                : PgServer.Reply.Command(statement.Sql);
            var dataSource = resources.Add(NpgsqlDataSource.Create(server.ConnectionString()));
            subscriber = new PostgreSqlWorkerSubscriber(
                Options.Create(new PostgreSqlAsyncResponseTransportOptions { LockTimeout = lease, SubscriberRetryBaseDelay = soon, SubscriberRetryMaxDelay = soon }),
                Store(dataSource),
                ingress,
                log.For<PostgreSqlWorkerSubscriber>());
        }
        else
        {
            var server = resources.Add(new TdsServer());
            var changedOne = new TdsServer.Reply(TdsServer.ReplyKind.Results) { Results = [new([], [], 1), new([("rows", TdsServer.Type.Int)], [[1]], 1)] };
            server.Respond = async statement => statement.Contains("WITH next AS")
                ? DbClaimReply.SqlServer(statement, new(Guid.NewGuid(), await FindAJobAsync()))
                : changedOne;
            var options = Options.Create(new SqlServerAsyncResponseTransportOptions
            {
                ConnectionString = server.ConnectionString(), LockTimeout = lease, SubscriberRetryBaseDelay = soon, SubscriberRetryMaxDelay = soon
            });
            var store = new SqlServerTransportStore(options);
            DbQueueRig.Prelatch(store);
            subscriber = new SqlServerWorkerSubscriber(options, store, ingress, log.For<SqlServerWorkerSubscriber>());
        }

        using (subscriber)
        {
            await subscriber.StartAsync(CancellationToken.None);
            var ran = await Task.WhenAny(ingress.HasRunOne, Task.Delay(HangGuard));
            await subscriber.StopAsync(CancellationToken.None);
            Assert.True(ran == ingress.HasRunOne, $"No claim has got through, of {claims}: {string.Join(" | ", log.Entries.Select(static entry => $"{entry.Message} {entry.Exception}"))}");
        }

        var error = Assert.Single(log.Entries, static entry => entry.Exception is TimeoutException).Exception!;
        Assert.Contains("within 5 s", error.Message, StringComparison.Ordinal);
        Assert.Contains("gets 10 s", error.Message, StringComparison.Ordinal);
        Assert.Contains($"{QueueTable}_ready_idx", error.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// While a long transaction keeps the rows of finished jobs, PostgreSQL's statistics call the table empty. A claim that joins the table to
    /// the row it has found may read the whole primary key then. And after a burst one that may sort can read all that is due. So it does neither.
    /// The settings hold for its own transaction, and are the same with and without automatic preparation.
    /// </summary>
    [Theory]
    [InlineData("", 1)]
    [InlineData(";Max Auto Prepare=20", 2)]
    public async Task PostgreSql_AClaim_FollowsTheIndexAndUpdatesByTheId(string preparation, int settings)
    {
        await using var server = new PgServer();
        server.Respond = static statement => Task.FromResult(statement.Contains("FOR UPDATE SKIP LOCKED")
            ? DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}"))
            : PgServer.Reply.Command(statement.Sql));
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + preparation);
        using var store = Store(dataSource);

        Assert.NotNull(await store.TryClaimAsync("worker", Lease, CancellationToken.None));

        var statements = server.Statements;
        var at = statements.Select(static (statement, index) => (statement, index)).Single(static item => item.statement.Contains("FOR UPDATE SKIP LOCKED")).index;
        Assert.Contains("WHERE message.id = (SELECT id FROM next)", statements[at].Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("FROM next\n", statements[at].Sql.ReplaceLineEndings("\n"), StringComparison.Ordinal);
        Assert.Contains("set_config('enable_sort', 'off', true)", statements[at - settings].Sql, StringComparison.Ordinal);
        Assert.Contains("set_config('jit', 'off', true)", statements[at - settings].Sql, StringComparison.Ordinal);
        Assert.Equal((statements[at].Session, statements[at].Sync), (statements[at - settings].Session, statements[at - settings].Sync)); // one transaction
    }

    /// <summary>
    /// On SQL Server the claims insist on a seek in an index, or beside a long transaction each of them would read and sort the whole table. A
    /// table without the claim index has nothing to seek in, and the server refuses such a claim. The next ones go without, at once.
    /// </summary>
    [Fact]
    public async Task SqlServer_AClaimWithoutAnIndexToSeekIn_IsMadeWithoutTheHint()
    {
        await using var server = new TdsServer();
        server.Respond = static statement => Task.FromResult(!statement.Contains("WITH next AS") ? TdsServer.Reply.Affected(1)
            : statement.Contains("FORCESEEK") ? TdsServer.Reply.Error(8622, "Query processor could not produce a query plan because of the hints defined in this query.")
            : DbClaimReply.SqlServer(statement, new(Guid.NewGuid(), "{}")));
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));
        DbQueueRig.Prelatch(store);

        Assert.NotNull(await store.TryClaimAsync("worker", Lease, CancellationToken.None));
        Assert.NotNull(await store.TryClaimAsync("worker", Lease, CancellationToken.None));

        var claims = server.Statements.Where(static statement => statement.Contains("WITH next AS")).ToArray();
        Assert.Equal([true, false, false], claims.Select(static claim => claim.Contains("READPAST, FORCESEEK)")));
    }

    /// <summary>
    /// READPAST does not pass over a lock on a page or on the whole table. The clean-up of dead letters gives up after half a second then, tries
    /// again for two, and says what is in its way. The publish that brings it along is stored already, and does not wait for longer.
    /// </summary>
    [Fact]
    public async Task SqlServer_APruneThatMeetsALock_GivesUpInTime()
    {
        await using var server = new TdsServer();
        server.Respond = static async statement =>
        {
            if (!statement.Contains("DELETE TOP"))
                return TdsServer.Reply.Affected(1);
            await Task.Delay(500);
            return TdsServer.Reply.Error(1222, "Lock request time out period exceeded.");
        };
        var log = new CollectingLogger();
        using var store = new SqlServerTransportStore(
            Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString(), DeadLetterRetention = TimeSpan.FromDays(1) }),
            log.For<SqlServerTransportStore>());
        DbQueueRig.Prelatch(store);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None).WaitAsync(HangGuard);

        var batches = server.Statements.Where(static statement => statement.Contains("DELETE TOP")).ToArray();
        Assert.InRange(batches.Length, 2, 5);
        Assert.All(batches, static batch => Assert.Matches("SET LOCK_TIMEOUT 500; DELETE TOP .*; SET LOCK_TIMEOUT -1;$", batch.Sql));
        Assert.Contains("holds a lock on their page", Assert.Single(log.Messages), StringComparison.Ordinal);
    }

    /// <summary>
    /// How long a claim may take. It doubles each time the server has had to end one, up to an hour, or up to a minute for a look from the
    /// front that other claims have to wait for. One that gets through in the usual time ends that.
    /// </summary>
    [Theory]
    [InlineData(1, 3_600, new[] { 5, 10, 20, 40 })]
    [InlineData(12, 3_600, new[] { 12, 24, 48 })]
    [InlineData(300, 3_600, new[] { 30, 60, 120, 240, 480, 960, 1_920, 3_600, 3_600 })]
    [InlineData(300, 60, new[] { 30, 60, 60 })]
    public void TheTimeLimitOfTheClaims_DoublesUntilOneGetsThrough(int leaseSeconds, int most, int[] expected)
    {
        // The type is compiled into each package, so a test cannot name it.
        foreach (var assembly in new[] { typeof(PostgreSqlTransportStore).Assembly, typeof(SqlServerTransportStore).Assembly })
        {
            var type = assembly.GetType("AsyncResponse.Transports.DbClaimLimit", throwOnError: true)!;
            var limit = Activator.CreateInstance(type, TimeSpan.FromSeconds(most))!;
            var lease = TimeSpan.FromSeconds(leaseSeconds);
            object? Call(string method, params object[] arguments) => type.GetMethod(method, [.. arguments.Select(static argument => argument.GetType())])!.Invoke(limit, arguments);

            var seen = new List<int>();
            foreach (var _ in expected)
            {
                seen.Add((int)Call("Seconds", lease)!);
                var next = Call("NextSeconds", lease);
                Call("WasTooShort");
                Assert.Equal(next, Call("Seconds", lease));
            }

            Assert.Equal(expected, seen);

            // One that took longer than usual got through thanks to its limit, and so may the next one.
            Call("WasEnough", TimeSpan.FromSeconds(expected[0]), lease);
            Assert.True((int)Call("Seconds", lease)! > expected[0]);
            Call("WasEnough", TimeSpan.FromSeconds(expected[0]) - TimeSpan.FromMilliseconds(1), lease);
            Assert.Equal(expected[0], Call("Seconds", lease));
        }
    }

    /// <summary>
    /// The claim loop waits for a burial, too. It is given up in time, and the message comes back when its lease ends. With and
    /// without <c>DeadLetterEnabled</c>.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.SqlServer, false)]
    public async Task ABurialWithoutAnAnswer_EndsByItself(Provider provider, bool deadLetterEnabled)
    {
        var clock = new VirtualTimeProvider();
        Func<Task<bool>> buryAsync;
        await using var resources = new Resources();
        if (provider == Provider.PostgreSql)
        {
            var server = resources.Add(new PgServer());
            server.Respond = statement => statement.Contains("FOR UPDATE SKIP LOCKED") ? Task.FromResult(DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}")))
                : statement.Contains("dead_letter_reason = ") || statement.Contains("DELETE FROM") ? new TaskCompletionSource<PgServer.Reply>().Task
                : Task.FromResult(PgServer.Reply.Command(statement.Sql));
            var dataSource = resources.Add(NpgsqlDataSource.Create(server.ConnectionString() + ";Command Timeout=0"));
            var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions { DeadLetterEnabled = deadLetterEnabled })) { Clock = clock };
            DbQueueRig.Prelatch(store);
            var claimed = (await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None))!;
            buryAsync = () => claimed.DeadLetterAsync(new InvalidOperationException("poison"), true, CancellationToken.None).AsTask();
        }
        else
        {
            var server = resources.Add(new TdsServer());
            server.Respond = statement => statement.Contains("WITH next AS") ? Task.FromResult(DbClaimReply.SqlServer(statement, new(Guid.NewGuid(), "{}")))
                : statement.Contains("dead_letter_reason = ") || statement.Contains("DELETE FROM") ? new TaskCompletionSource<TdsServer.Reply>().Task
                : Task.FromResult(TdsServer.Reply.Affected(1));
            var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions
            {
                ConnectionString = server.ConnectionString() + ";Command Timeout=0",
                DeadLetterEnabled = deadLetterEnabled
            })) { Clock = clock };
            DbQueueRig.Prelatch(store);
            var claimed = (await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None))!;
            buryAsync = () => claimed.DeadLetterAsync(new InvalidOperationException("poison"), true, CancellationToken.None).AsTask();
        }

        var burial = buryAsync();
        for (var began = DateTime.UtcNow; !burial.IsCompleted; clock.Advance(TimeSpan.FromSeconds(10)))
        {
            Assert.True(DateTime.UtcNow - began < HangGuard, "The burial waits for an answer without a limit.");
            await Task.Delay(10);
        }

        // Without a dead letter the store has nothing to report but the failure itself.
        if (deadLetterEnabled)
            Assert.False(await burial);
        else
            await Assert.ThrowsAsync<TimeoutException>(() => burial);
    }

    /// <summary>
    /// Asked for a large text at once, SqlClient starts over with every packet of it, and the time grows with the square of its size. The
    /// claim reads both documents as a stream.
    /// </summary>
    [Fact]
    public void SqlServer_TheDocumentsOfAClaim_AreReadAsAStream()
    {
        var calls = StateMachinesIn(typeof(SqlServerTransportStore))
            .Where(static machine => machine.Name.Contains("<ClaimAsync>", StringComparison.Ordinal)) // and those of its local functions
            .SelectMany(static machine => Decode(machine.GetInterfaceMap(typeof(IAsyncStateMachine)).TargetMethods.Single(static method => method.Name.EndsWith("MoveNext", StringComparison.Ordinal))))
            .Select(static instruction => instruction.Operand)
            .OfType<MethodBase>()
            .Select(static method => $"{method.DeclaringType?.Name}.{method.Name}")
            .ToArray();

        Assert.DoesNotContain("SqlDataReader.GetString", calls);
        Assert.Contains("SqlServerLargeText.ReadAsync", calls);

        static IEnumerable<Type> StateMachinesIn(Type type)
            => type.GetNestedTypes(BindingFlags.NonPublic).SelectMany(static nested => typeof(IAsyncStateMachine).IsAssignableFrom(nested) ? [nested] : StateMachinesIn(nested));
    }

    /// <summary>
    /// After a failed login SqlClient answers every open with the same error for a while, whether or not the server is back:
    /// 5 seconds at first, up to a minute later. A finished job whose ACK has to wait for that runs again. So the
    /// transport's own connections do without that pause after an outage. (One that the server refuses is another matter: see
    /// <see cref="Round71SqlServerLoginTests"/>.)
    /// </summary>
    [Fact]
    public async Task SqlServer_OnceTheServerIsBack_TheNextStatementGetsThrough()
    {
        await using var server = new TdsServer
        {
            Respond = static statement => Task.FromResult(statement.Contains("WITH next AS")
                ? DbClaimReply.SqlServer(statement, new(Guid.NewGuid(), "{}"))
                : TdsServer.Reply.Affected(1))
        };
        await using var address = new Round70MovingAddress(server.Port) { CloseNext = 1_000 };
        var connectionString = new SqlConnectionStringBuilder(server.ConnectionString())
        {
            DataSource = $"127.0.0.1,{address.Port}",
            Pooling = true,
            ApplicationName = $"round71-{Guid.NewGuid():N}"
        }.ConnectionString;
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = connectionString }));
        DbQueueRig.Prelatch(store);
        try
        {
            await Assert.ThrowsAsync<SqlException>(() => store.TryClaimAsync("worker", Lease, CancellationToken.None));
            address.CloseNext = 0;

            Assert.NotNull(await store.TryClaimAsync("worker", Lease, CancellationToken.None));
        }
        finally
        {
            DbQueueRig.ClearPools(connectionString);
        }
    }

    /// <summary>
    /// A publish in the caller's transaction needs the very connection that the caller has used, and SqlClient finds it by the text of
    /// the connection string. So that one is left as the application wrote it.
    /// </summary>
    [Fact]
    public async Task SqlServer_APublishInTheCallersTransaction_UsesTheConnectionStringAsItIs()
    {
        await using var server = new TdsServer();
        var logins = 0;
        server.Admit = () =>
        {
            Interlocked.Increment(ref logins);
            return Task.FromResult(true);
        };
        var connectionString = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round71-{Guid.NewGuid():N}" }.ConnectionString;
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = connectionString }));
        DbQueueRig.Prelatch(store);
        try
        {
            await using (var callers = new SqlConnection(connectionString))
                await callers.OpenAsync();
            Assert.Equal(1, logins);

            // In no transaction the transport has a connection of its own, with one it takes the caller's from the pool.
            using (new TransactionScope(TransactionScopeOption.Required, TransactionScopeAsyncFlowOption.Enabled))
                await Record.ExceptionAsync(() => store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));

            Assert.Equal(1, logins);
        }
        finally
        {
            DbQueueRig.ClearPools(connectionString);
        }
    }

    /// <summary>
    /// MongoDB opens a change stream only for a reader of what a majority has, and refuses any other. The application may have chosen
    /// another read concern for its own reads.
    /// </summary>
    [Fact]
    public async Task MongoDb_TheChangeStream_ReadsWhatAMajorityHas()
    {
        var opened = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (local, majority) = (Watched("the application's read concern"), Watched("majority"));
        local.Setup(collection => collection.WithReadConcern(ReadConcern.Majority)).Returns(majority.Object);
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        database.Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>())).Returns(local.Object);
        using var store = new MongoDbTransportStore(database.Object, Options.Create(new MongoDbAsyncResponseTransportOptions()));
        DbQueueRig.Prelatch(store);

        await Record.ExceptionAsync(() => store.WatchQueueAsync("worker", static () => Task.CompletedTask, CancellationToken.None));

        Assert.Equal("majority", await opened.Task.WaitAsync(HangGuard));

        Mock<IMongoCollection<MongoTransportMessageDocument>> Watched(string readConcern)
        {
            var collection = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
            collection
                .Setup(messages => messages.WatchAsync(
                    It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                    It.IsAny<ChangeStreamOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    opened.TrySetResult(readConcern);
                    throw new MongoException("enough");
                });
            return collection;
        }
    }

    /// <summary>
    /// The driver cannot write an <c>_id</c> whose text is not valid as it was, so its document cannot be asked for by it. It is removed by
    /// its lease, and of two that differ in nothing but the invalid byte each gets a dead letter of its own.
    /// </summary>
    [Fact]
    public async Task MongoDb_DocumentsWhoseIdsWereCut_AreRemovedByTheirLease()
    {
        var arguments = new RenderArgs<MongoTransportMessageDocument>(BsonSerializer.LookupSerializer<MongoTransportMessageDocument>(), BsonSerializer.SerializerRegistry);
        var rawArguments = new RenderArgs<BsonDocument>(BsonSerializer.LookupSerializer<BsonDocument>(), BsonSerializer.SerializerRegistry);
        var (copies, removals) = (new List<Guid>(), new List<BsonDocument>());
        var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
        messages
            .Setup(collection => collection.FindOneAndUpdateAsync(
                It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                It.IsAny<FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>>(),
                It.IsAny<CancellationToken>()))
            .Returns((FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> _, FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument> _, CancellationToken _) =>
            {
                copies.Add(filter.Render(arguments)["_id"].AsGuid);
                return Task.FromResult<BsonDocument>(null!);
            });
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        database.Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>())).Returns(messages.Object);
        var due = new Queue<byte[]>([DocumentWithId(0xC3), DocumentWithId(0xE9)]);
        database.WithRawTransportMessages()
            .AnswersClaims((_, _) => Task.FromResult(due.TryDequeue(out var document) ? document : null))
            .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<BsonDocument>>(), It.IsAny<CancellationToken>()))
            .Returns((FilterDefinition<BsonDocument> filter, CancellationToken _) =>
            {
                removals.Add(filter.Render(rawArguments));
                return Task.FromResult<DeleteResult>(new DeleteResult.Acknowledged(1));
            });
        using var store = new MongoDbTransportStore(database.Object, Options.Create(new MongoDbAsyncResponseTransportOptions()));
        DbQueueRig.Prelatch(store);

        Assert.Null(await store.TryClaimAsync("worker", Lease, CancellationToken.None));

        Assert.Equal(2, copies.Distinct().Count());
        Assert.Equal(2, removals.Count);
        Assert.All(removals, static filter => Assert.Equal(["queue", "lock_id"], filter.Names));

        static byte[] DocumentWithId(byte invalid)
        {
            var bytes = new BsonDocument { ["_id"] = "order @", ["queue"] = "worker", ["payload"] = "{}" }.ToBson();
            bytes[Array.IndexOf(bytes, (byte)'@')] = invalid;
            return bytes;
        }
    }

    private static PostgreSqlTransportStore Store(NpgsqlDataSource dataSource)
    {
        var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));
        DbQueueRig.Prelatch(store);
        return store;
    }

    private sealed class JobsOnly : IAsyncResponseIngress
    {
        private readonly TaskCompletionSource _hasRunOne = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task HasRunOne => _hasRunOne.Task;

        public Task HandleWorkerMessageAsync(string messageJson)
        {
            _hasRunOne.TrySetResult();
            return Task.CompletedTask;
        }

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;
    }

    private sealed class Resources : IAsyncDisposable
    {
        private readonly Stack<IAsyncDisposable> _all = new();

        public T Add<T>(T resource) where T : IAsyncDisposable
        {
            _all.Push(resource);
            return resource;
        }

        public async ValueTask DisposeAsync()
        {
            while (_all.TryPop(out var resource))
                await resource.DisposeAsync();
        }
    }

    /// <summary>The queue table as SQL Server's catalog describes it; a CREATE brings a part of it into being.</summary>
    private sealed class SqlServerQueueCatalog
    {
        public bool Table { get; set; } = true;

        public bool ReadyIndex { get; set; }

        public bool CreatedIndex { get; set; }

        /// <summary>An enabled trigger on the table: its name, and what it fires for.</summary>
        public (string Name, string Action)? Trigger { get; init; }

        /// <summary>Another session has the application locks of the DDL and does not let go of them.</summary>
        public bool LockIsHeld { get; init; }

        /// <summary>Another host builds an index: it has the table's application lock, and what the catalog says of the index is locked.</summary>
        public bool IsBeingBuilt { get; init; }

        public Task<TdsServer.Reply> AnswerAsync(TdsServer.Statement statement)
            => LockIsHeld && statement.Contains("sp_getapplock") ? new TaskCompletionSource<TdsServer.Reply>().Task : Task.FromResult(Answer(statement));

        private TdsServer.Reply Answer(TdsServer.Statement statement)
        {
            if (statement.Contains("sp_getapplock"))
                return IsBeingBuilt && ((string)statement["lock_resource"]!).EndsWith(QueueTable, StringComparison.Ordinal)
                    ? TdsServer.Reply.Error(51000, "Failed to acquire the AsyncResponse DDL application lock.")
                    : TdsServer.Reply.Affected(0);
            if (statement.Contains("CREATE TABLE"))
            {
                Table = true;
                return TdsServer.Reply.Affected(0);
            }

            if (statement.Contains("CREATE INDEX"))
            {
                ReadyIndex |= statement.Contains($"{QueueTable}_ready_idx");
                CreatedIndex |= statement.Contains($"{QueueTable}_created_idx");
                return TdsServer.Reply.Affected(0);
            }

            if (statement.Contains("sys.triggers"))
            {
                return TdsServer.Reply.Rows(
                    [("table", TdsServer.Type.NVarChar), ("trigger", TdsServer.Type.NVarChar), ("action", TdsServer.Type.NVarChar)],
                    [.. Trigger is { } trigger ? (object?[][])[[QueueTable, trigger.Name, trigger.Action]] : []]);
            }

            if (statement.Contains("RTRIM(o.type)"))
                return TdsServer.Reply.Rows([("name", TdsServer.Type.NVarChar), ("type", TdsServer.Type.NVarChar)], [.. Table ? (object?[][])[[QueueTable, "U"]] : []]);
            if (statement.Contains("c.max_length"))
                return Columns();
            if (statement.Contains("i.is_primary_key = 1"))
            {
                return TdsServer.Reply.Rows(
                    [("table", TdsServer.Type.NVarChar), ("column", TdsServer.Type.NVarChar), ("ordinal", TdsServer.Type.TinyInt)], [[QueueTable, "id", 1]]);
            }

            if (statement.Contains("sys.indexes") && IsBeingBuilt)
                return TdsServer.Reply.Error(1222, "Lock request time out period exceeded.");
            if (statement.Contains("i.is_unique"))
                return Indexes();
            if (statement.Contains("sys.indexes"))
                return TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [[(((string)statement["index"]!).EndsWith("_ready_idx", StringComparison.Ordinal) ? ReadyIndex : CreatedIndex) ? 1 : 0]]);
            if (statement.Contains("sys.objects"))
                return TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [[Table ? 1 : 0]]);
            return TdsServer.Reply.Affected(0);
        }

        private TdsServer.Reply Indexes()
        {
            var rows = new List<object?[]>();
            if (ReadyIndex)
                rows.AddRange(Index("ready", "queue", "available_at", "created_at"));
            if (CreatedIndex)
                rows.AddRange(Index("created", "created_at"));
            return TdsServer.Reply.Rows(
                [
                    ("name", TdsServer.Type.NVarChar), ("table", TdsServer.Type.NVarChar), ("type", TdsServer.Type.TinyInt), ("is_unique", TdsServer.Type.Bit),
                    ("has_filter", TdsServer.Type.Bit), ("is_disabled", TdsServer.Type.Bit), ("ordinal", TdsServer.Type.TinyInt), ("column", TdsServer.Type.NVarChar)
                ],
                [.. rows]);

            static IEnumerable<object?[]> Index(string name, params string[] columns)
                => columns.Select((column, at) => new object?[] { $"{QueueTable}_{name}_idx", QueueTable, 2, false, false, false, at + 1, column });
        }

        private static TdsServer.Reply Columns()
        {
            const string binary = "Latin1_General_100_BIN2";
            (string Name, string Type, int Length, int Scale, bool Nullable, string Collation, string Default)[] columns =
            [
                ("id", "uniqueidentifier", 16, 0, false, "", ""), ("queue", "nvarchar", 400, 0, false, binary, ""),
                ("payload_json", "nvarchar", -1, 0, false, binary, ""), ("headers_json", "nvarchar", -1, 0, false, binary, "(N'{}')"),
                ("created_at", "datetime2", 8, 7, false, "", "(sysutcdatetime())"), ("available_at", "datetime2", 8, 7, false, "", "(sysutcdatetime())"),
                ("locked_until", "datetime2", 8, 7, true, "", ""), ("lock_id", "uniqueidentifier", 16, 0, true, "", ""),
                ("attempts", "int", 4, 0, false, "", "((0))"), ("dead_letter_reason", "nvarchar", -1, 0, true, binary, "")
            ];
            return TdsServer.Reply.Rows(
                [
                    ("table", TdsServer.Type.NVarChar), ("name", TdsServer.Type.NVarChar), ("type", TdsServer.Type.NVarChar), ("max_length", TdsServer.Type.SmallInt),
                    ("scale", TdsServer.Type.TinyInt), ("is_nullable", TdsServer.Type.Bit), ("collation", TdsServer.Type.NVarChar), ("writable", TdsServer.Type.Int),
                    ("definition", TdsServer.Type.NVarChar), ("hidden", TdsServer.Type.Int)
                ],
                [.. columns.Select(static column => new object?[]
                {
                    QueueTable, column.Name, column.Type, column.Length, column.Scale, column.Nullable, column.Collation, column.Default.Length > 0 ? 1 : 0, column.Default, 0
                })]);
        }
    }
}
