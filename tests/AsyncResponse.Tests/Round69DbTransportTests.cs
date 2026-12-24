using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Npgsql;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using System.Transactions;
using Xunit;
using static AsyncResponse.Tests.SqlServerTransportStorePruneTests;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using Rig = AsyncResponse.Tests.Round68DbTransportTests.Rig;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 (dbtransport): a publish inside the caller's transaction, what the SQL Server insert locks
/// and how it declares its texts, the jobs a stop leaves running, and the PostgreSQL store on a schema or
/// a cluster that somebody else runs. Over scripted servers; what only a real server can show is in
/// <c>Round69DbTransportIntegrationTests</c>.
/// </summary>
public sealed class Round69DbTransportTests
{
    private const string ClosedSqlServer = "Server=tcp:127.0.0.1,1;Database=none;User ID=sa;Password=unused;Encrypt=False;Connect Timeout=1";
    private const string QueueTable = "asyncresponse_transport_messages";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- the caller's transaction

    /// <summary>
    /// A publish that is part of the caller's transaction is the caller's to repeat, together with everything
    /// else in it. PostgreSQL refuses every further statement of a failed transaction, so a second attempt only
    /// replaced the retriable error (a deadlock here) by 25P02. In a scope without async flow it was worse: the
    /// second attempt ran on another thread, outside the transaction, and committed the job on its own. Red
    /// before: two INSERTs, and the publish reported success.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSqlPublish_ThatFailsInTheCallersTransaction_IsNotRepeated(bool asyncFlow)
    {
        await using var rig = PublishRig.Create(Provider.PostgreSql);
        rig.Deadlocks = static insert => insert == 1;

        var failure = await PublishInAScopeAsync(asyncFlow, () => rig.PublishAsync());

        Assert.Single(rig.Inserted);
        Assert.Equal("40P01", Assert.IsType<PostgresException>(failure).SqlState);
    }

    /// <summary>
    /// The SQL Server half. There the deadlock victim's connection has lost its transaction and is still taken
    /// for enlisted, so the second attempt, and every later statement of the caller, committed by itself: see
    /// <c>SqlServerPublish_AsTheDeadlockVictimInAScope_LeavesNothingBehind</c>. The scripted server knows no
    /// client transactions, so nothing listens here: that is a transient fault as well, and a second attempt
    /// would be an hour away. Red before: the publish waits for it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServerPublish_ThatFailsInTheCallersTransaction_IsNotRepeated(bool asyncFlow)
    {
        var options = Options.Create(new SqlServerAsyncResponseTransportOptions
        {
            ConnectionString = ClosedSqlServer,
            PublishRetryBaseDelay = TimeSpan.FromHours(1),
            PublishRetryMaxDelay = TimeSpan.FromHours(1)
        });
        using var store = new SqlServerTransportStore(options);
        Prelatch(store);
        var transport = new SqlServerWorkerTransport(options, store);
        using var giveUp = new CancellationTokenSource();

        var publish = PublishInAScopeAsync(asyncFlow, () => transport.PublishAsync(Job(), giveUp.Token));
        var ended = await Task.WhenAny(publish, Task.Delay(HangGuard)) == publish;
        await giveUp.CancelAsync();
        var failure = await publish;

        Assert.True(ended, "The failed publish was waiting for a second attempt.");
        Assert.True(SqlServerTransportRetry.IsTransient(Assert.IsType<SqlException>(failure)), "This fault is never repeated, so the test shows nothing.");
    }

    /// <summary>
    /// The control: a publish that is no part of the caller's transaction is still repeated, under one id. There
    /// may be none, or the connection string may keep the store's connections out of it (<c>Enlist=false</c>),
    /// where every attempt commits or fails on its own.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    public async Task Publish_OutsideTheCallersTransaction_IsStillRepeated(Provider provider, bool inAScopeItStaysOutOf)
    {
        await using var rig = PublishRig.Create(provider, inAScopeItStaysOutOf ? ";Enlist=false" : "");
        rig.Deadlocks = static insert => insert == 1;

        var failure = inAScopeItStaysOutOf
            ? await PublishInAScopeAsync(asyncFlow: true, () => rig.PublishAsync())
            : await Record.ExceptionAsync(() => rig.PublishAsync());

        Assert.Null(failure);
        Assert.Equal(2, rig.Inserted.Length);
        Assert.Equal(rig.Inserted[0], rig.Inserted[1]);
    }

    /// <summary>
    /// A scope without async flow is ambient on the thread that opened it only. The first publish of a process
    /// may have to ask for its table before it opens the connection of its INSERT, and by then it runs on another
    /// thread: the job was committed whatever became of the caller's transaction. That transaction has ended
    /// here, which a connection that joins it cannot miss. Red before: the INSERT was sent, and the publish
    /// reported success.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    public async Task Publish_ThatHadToWaitForItsTable_StillBelongsToTheCallersThreadBoundScope(Provider provider, bool completeAlready)
    {
        await using var rig = PublishRig.Create(provider, tableIsThere: false);

        var failure = await Task.Run(() => PublishInAnEndedScopeOfThisThread(() => rig.PublishAsync(), completeAlready));

        Assert.Empty(rig.Inserted);
        if (completeAlready)
            Assert.IsType<InvalidOperationException>(failure);
        else
            Assert.IsAssignableFrom<TransactionException>(failure);
    }

    /// <summary>
    /// Carrying the caller's transaction over to that thread must not decide about it: a connection that cannot
    /// be opened there fails the publish, and the transaction stays the caller's to complete.
    /// </summary>
    [Fact]
    public async Task Publish_ThatCannotConnectAfterThatWait_LeavesTheTransactionToTheCaller()
    {
        var connections = 0;
        await using var rig = PublishRig.Create(Provider.PostgreSql, ";Pooling=false", tableIsThere: false);
        rig.Admit = () => Task.FromResult(Interlocked.Increment(ref connections) == 1);

        var (failure, status) = await Task.Run(() => PublishInAScopeThatGoesOn(() => rig.PublishAsync()));

        Assert.Equal("57P03", Assert.IsType<PostgresException>(failure).SqlState);
        Assert.Equal(TransactionStatus.Active, status);
        Assert.Empty(rig.Inserted);
    }

    // ---------------------------------------------------------------- the SQL Server insert

    /// <summary>
    /// The duplicate check read under <c>UPDLOCK, HOLDLOCK</c>, which locks the next key of the id index, and in
    /// a nearly empty queue that is most of it. In the caller's transaction the lock stayed until its end, and
    /// every other publish, and the ACK or renewal of the job behind that key, waited for it. READ COMMITTED
    /// takes no such lock, whatever the isolation level of the scope or of the pooled session; the primary key
    /// decides. Red before: the two hints. What waits for what is shown against a real server.
    /// </summary>
    [Fact]
    public async Task SqlServerInserts_ReadTheirDuplicateCheckAtReadCommitted()
    {
        await using var rig = PublishRig.Create(Provider.SqlServer);

        await rig.PublishAsync();
        await rig.PublishAsync(TimeSpan.FromMinutes(1));
        Assert.True(await rig.WriteEarlyAckCopyAsync());

        Assert.Equal(3, rig.InsertStatements.Length);
        Assert.All(rig.InsertStatements, static sql =>
        {
            Assert.Contains($"WHERE NOT EXISTS (SELECT 1 FROM [dbo].[{QueueTable}] WITH (READCOMMITTED) WHERE id = @id)", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("LOCK", sql, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// Without the lock two attempts of one publish can both find the id free, for example when the first one's
    /// reply was lost while it was still running. The key refuses the second, and that is a success: the job is there.
    /// </summary>
    [Theory]
    [InlineData(2627)]
    [InlineData(2601)]
    public async Task SqlServerPublish_ThatLosesTheRaceForItsOwnId_Succeeds(int duplicateKey)
    {
        await using var rig = PublishRig.Create(Provider.SqlServer);
        rig.SqlServerInsertError = duplicateKey;

        await rig.PublishAsync();

        Assert.Single(rig.Inserted);
    }

    /// <summary>
    /// SqlClient declares a text parameter by the length of its value unless told otherwise, and SQL Server
    /// compiles and caches a plan for every declaration it has not seen: up to 4,000 for the payload alone. Red
    /// before: a size of the value's own length.
    /// </summary>
    [Fact]
    public async Task SqlServerInserts_DeclareTheirTexts_WhateverTheirLength()
    {
        string[] texts = ["@payload_json", "@headers_json", "@dead_letter_reason"];
        await using var rig = PublishRig.Create(Provider.SqlServer);
        using var commands = new SqlCommandRecorder(rig.Port);

        await rig.PublishAsync();
        await rig.PublishAsync(TimeSpan.FromMinutes(1));
        Assert.True(await rig.WriteEarlyAckCopyAsync());

        var declared = commands.TextsOf("INSERT INTO", texts);
        Assert.Equal(3 * texts.Length, declared.Length);
        Assert.All(declared, static text => Assert.Equal((System.Data.SqlDbType.NVarChar, -1), (text.Type, text.Size)));

        // The burial that deletes the original in the same transaction. The scripted server has no
        // transactions, so its binding is read from the compiled method.
        var burial = Decode(AsyncBody(typeof(SqlServerTransportStore), "DeadLetterAsync")).ToArray();
        foreach (var text in texts)
        {
            var binding = burial
                .SkipWhile(instruction => instruction.Operand as string != text)
                .Select(static instruction => instruction.Operand)
                .OfType<MethodBase>()
                .First(static method => method.Name is "AddWithValue" or "AddText");
            Assert.True(binding.Name == "AddText", $"{text} is declared by the length of its value.");
        }
    }

    // ---------------------------------------------------------------- what a stop leaves running

    /// <summary>
    /// The row of an early-ACKed job is gone, so a job whose handler outlives the drain is lost with the process,
    /// and nothing said so: the stop spoke of the queued entries only. Its first line now counts both kinds, and
    /// the last one what still runs when the stop goes on. Red before: neither line has a count.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, 0)]
    [InlineData(Provider.PostgreSql, 0)]
    [InlineData(Provider.MongoDb, 0)]
    [InlineData(Provider.SqlServer, 2)]
    [InlineData(Provider.PostgreSql, 2)]
    [InlineData(Provider.MongoDb, 2)]
    public async Task EarlyAckStop_CountsTheJobsThatStillRun(Provider provider, int queued)
    {
        var rig = Rig.Build(provider, report: static () => ValueTask.CompletedTask);
        try
        {
            await rig.QueueBehindABusyWorkerAsync(queued);

            await rig.StopAsync();

            var lapse = Assert.Single(rig.Log.Messages, static message => message.Contains("did not drain within", StringComparison.Ordinal));
            Assert.Contains($"Pending={queued}, Running=1", lapse, StringComparison.Ordinal);
            Assert.Contains("may be interrupted by host shutdown", lapse, StringComparison.Ordinal);
            var left = Assert.Single(rig.Log.Messages, static message => message.Contains("still being handled", StringComparison.Ordinal));
            Assert.Contains("with 1 already-ACKed message(s) still being handled", left, StringComparison.Ordinal);
        }
        finally
        {
            rig.ReleaseHandler();
        }
    }

    /// <summary>
    /// The last line names the jobs that are lost if the process exits now, and somebody may run those by hand. A
    /// job whose handler has failed is not one of them: its copy is in the dead-letter queue, or there is a line that
    /// says there is none, and only the report of it takes long. Red before: it was counted, and the line said that
    /// no copy is written.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.MongoDb, true)]
    [InlineData(Provider.SqlServer, false)]
    public async Task EarlyAckStop_DoesNotCallAJobLost_WhoseFailureIsOnRecord(Provider provider, bool deadLetterEnabled)
    {
        var answered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var rig = Rig.Build(provider, report: () => new ValueTask(answered.Task), deadLetterEnabled: deadLetterEnabled);
        try
        {
            await rig.QueueBehindABusyWorkerAsync(0);
            rig.FailHandler();
            Assert.Equal(["copy 1", "report 1"], await rig.WaitForRecordsAsync(2));

            await rig.StopAsync();

            // The report is still being made, which the stop does say.
            Assert.Single(rig.Log.Messages, static message => message.Contains("Pending=0, Running=1", StringComparison.Ordinal));
            Assert.DoesNotContain(rig.Log.Messages, static message => message.Contains("still being handled", StringComparison.Ordinal));
        }
        finally
        {
            answered.TrySetResult();
        }
    }

    // ---------------------------------------------------------------- how long a finished job is acknowledged

    /// <summary>
    /// The ACK of a finished job must get through before the lease ends, or the job runs again, and after an early
    /// ACK beside itself. Its fence, <c>lock_id</c>, makes a repetition harmless, so nothing speaks against trying
    /// for as long as the lease can last. Red before: four tries within a second.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task AnAck_DuringAnOutage_IsRepeatedForAsLongAsTheLeaseCanLast(Provider provider, bool earlyAck)
    {
        var rig = new SettlementRig(provider, earlyAck) { AckedFrom = TimeSpan.FromSeconds(28) };
        await using (rig)
            await rig.HandleAsync();

        Assert.True(rig.Acked);
        Assert.DoesNotContain(rig.Log.Messages, static message => message.StartsWith("Failed to ACK", StringComparison.Ordinal));
        // It holds up what comes after it for all that time, which somebody should be able to see, once.
        Assert.Single(rig.Log.Messages, static message => message.Contains("takes one of this subscriber's places meanwhile", StringComparison.Ordinal));
    }

    /// <summary>A blip is not worth a line: the ACK gets through on its next try, as it does after most deadlocks.</summary>
    [Fact]
    public async Task AnAck_ThatFailsForAMoment_IsRepeatedQuietly()
    {
        var rig = new SettlementRig(Provider.SqlServer, earlyAck: false) { AckedFrom = TimeSpan.FromSeconds(3) };
        await using (rig)
            await rig.HandleAsync();

        Assert.True(rig.Acked);
        Assert.DoesNotContain(rig.Log.Messages, static message => message.Contains("places meanwhile", StringComparison.Ordinal));
    }

    /// <summary>
    /// And no longer. It holds up the deliveries behind it, so an end there must be, and the tries keep a distance
    /// from each other. A host that stops does not have the time: its other services wait behind this one, so there
    /// it is what startup validation counts, 5 seconds, or a third of a lease shorter than 15.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, "nothing", 30)]
    [InlineData(Provider.PostgreSql, "nothing", 30)]
    [InlineData(Provider.MongoDb, "nothing", 30)]
    [InlineData(Provider.SqlServer, "the subscriber", 5)]
    [InlineData(Provider.PostgreSql, "the host", 5)]
    public async Task AnAck_ThatNeverGetsThrough_IsGivenUpWithTheLease(Provider provider, string stops, int seconds)
    {
        var rig = new SettlementRig(provider, earlyAck: false) { Stops = stops };
        await using (rig)
            await rig.HandleAsync();

        Assert.False(rig.Acked);
        Assert.InRange(rig.Elapsed, TimeSpan.FromSeconds(seconds - 1), TimeSpan.FromSeconds(seconds));
        Assert.InRange(rig.Tries, seconds / 2, seconds * 3);
        Assert.Single(rig.Log.Messages, static message => message.StartsWith("Failed to ACK", StringComparison.Ordinal));
    }

    /// <summary>
    /// That limit holds for a try that gets no answer as well. The store ends such a try at a limit of its own, which
    /// knows nothing of the stop: a quarter of the lease, then half of it, so three quarters in all, and with a lease
    /// of a minute more than the 30 s that a host has for everything.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, "the host")]
    [InlineData(Provider.PostgreSql, "the host")]
    [InlineData(Provider.MongoDb, "the host")]
    [InlineData(Provider.MongoDb, "the subscriber")]
    public async Task AnAckWithoutAnAnswer_WhileStopping_EndsWithTheTimeOfTheStop(Provider provider, string stops)
    {
        var rig = new SettlementRig(provider, earlyAck: false) { Stops = stops, Hangs = true };
        await using (rig)
            await rig.HandleAsync(mayPass: static next => next <= TimeSpan.FromSeconds(5));

        Assert.False(rig.Acked);
        Assert.Equal(TimeSpan.FromSeconds(5), rig.Elapsed);
        Assert.Single(rig.Log.Messages, static message => message.StartsWith("Failed to ACK", StringComparison.Ordinal));
    }

    /// <summary>
    /// And for one that is under way when the stop begins: here that time is over by then, so nothing is left for it.
    /// Red before: it has another 10 s.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task AnAckWithoutAnAnswer_WhenTheStopBegins_IsNotWaitedForAnyLonger(Provider provider)
    {
        var rig = new SettlementRig(provider, earlyAck: false) { Hangs = true };
        await using (rig)
        {
            // Up to the second try, which begins at 7.5 s and has a limit of 15 s.
            var handling = rig.HandleAsync(mayPass: static next => next <= TimeSpan.FromSeconds(8));
            await rig.WaitForTriesAsync(2);
            rig.Clock.Advance(TimeSpan.FromSeconds(12) - rig.Elapsed);

            rig.StopTheHost();
            await handling;
        }

        Assert.False(rig.Acked);
        Assert.Equal(TimeSpan.FromSeconds(12), rig.Elapsed);
        Assert.Single(rig.Log.Messages, static message => message.StartsWith("Failed to ACK", StringComparison.Ordinal));
    }

    /// <summary>
    /// On a connection that dies without a word the ACK took as long as the driver's own command timeout, 30 s, and
    /// by then the lease was over and the job ran again. Now the first try gets a quarter of the lease, and the next
    /// one gets another connection. The same for the release of a failed job. Red before: one try, for 30 s.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    public async Task SqlSettlement_OnAConnectionThatGoesSilent_IsSentAgainOnAnother(Provider provider, bool handlerFails)
    {
        await using var server = new SilentSqlServer(provider, handlerFails ? "available_at" : "DELETE FROM");
        var rig = new SettlementRig(provider, earlyAck: false) { HandlerFails = handlerFails, Delivery = await server.ClaimAsync() };
        server.Clock = rig.Clock;
        await using (rig)
        {
            // The statements travel in real time, so the clock moves only while nothing is on its way: up to the
            // limit of the silent one, and over the pause before the next.
            await rig.HandleAsync(mayPass: next => server.Settlements == 1 && next <= TimeSpan.FromSeconds(8));
        }

        Assert.Equal(2, server.Settlements);
        Assert.InRange(rig.Elapsed, TimeSpan.FromSeconds(7.5), TimeSpan.FromSeconds(8));
        Assert.DoesNotContain(rig.Log.Messages, static message => message.StartsWith("Failed to", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- PostgreSQL: whose schema, which server

    /// <summary>
    /// A migration that has the table and the one index the page showed, but not the index on
    /// <c>created_at</c>, was refused with the advice to rename tables. The store says what is missing now, and
    /// the statement that adds it; once that has run, the next operation goes on. An index that is still being
    /// built is not taken for a missing one. Red before: "Rename the configured tables", or "Drop it and restart
    /// so the store can recreate it", which this store does not do.
    /// </summary>
    [Theory]
    [InlineData(false, "does not exist")]
    [InlineData(true, "is still running, or has failed")]
    public async Task PostgreSql_AManagedTableWithoutTheCreatedIndex_IsRefusedWithTheStatementToRun(bool isBeingBuilt, string problem)
    {
        await using var server = new PgServer { Respond = PostgreSqlCatalog(createdIndex: isBeingBuilt, createdIndexIsReady: false) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlTransportStore(
            dataSource,
            Options.Create(new PostgreSqlAsyncResponseTransportOptions { AutoCreateSchema = false }));

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => store.EnsureCreatedAsync());

        Assert.Contains($"CREATE INDEX \"{QueueTable}_created_idx\" ON \"public\".\"{QueueTable}\" (created_at);", failure.Message, StringComparison.Ordinal);
        Assert.Contains(problem, failure.Message, StringComparison.Ordinal);
        Assert.Contains("docs/postgresql.md", failure.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("Rename", failure.Message, StringComparison.Ordinal);

        server.Respond = PostgreSqlCatalog(createdIndex: true);
        await store.EnsureCreatedAsync();
    }

    /// <summary>
    /// PostgreSQL checks the right to create before it looks whether the object is there, so a role with data
    /// rights only could not run on a schema that lacked nothing. The catalog is read first now, and with nothing
    /// to create no DDL is sent, nor is the schema's advisory key taken, where hosts that start together queued.
    /// Red before: CREATE SCHEMA.
    /// </summary>
    [Fact]
    public async Task PostgreSql_OnACompleteSchema_OnlyReadsTheCatalog()
    {
        await using var server = new PgServer { Respond = PostgreSqlCatalog(createdIndex: true) };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));

        await store.EnsureCreatedAsync();

        Assert.NotEmpty(server.Statements);
        Assert.DoesNotContain(server.Statements, static statement => statement.Contains("CREATE ") || statement.Contains("pg_advisory"));

        // Verified once and for all, as after the DDL.
        var statements = server.Statements.Count;
        await store.EnsureCreatedAsync();
        Assert.Equal(statements, server.Statements.Count);
    }

    /// <summary>
    /// With several hosts Npgsql takes the first that answers, and after a failover that can be the old primary,
    /// now a standby, which refuses every write. The store asks for the primary, wherever it is listed. Red
    /// before: the INSERT went to the standby.
    /// </summary>
    [Fact]
    public async Task PostgreSql_OnAMultiHostSource_WritesToThePrimary()
    {
        await using var standby = new PgServer { Respond = PostgreSqlHost(isStandby: true) };
        await using var primary = new PgServer { Respond = PostgreSqlHost(isStandby: false) };
        var hosts = $"Host=127.0.0.1:{standby.Port},127.0.0.1:{primary.Port};" + Regex.Replace(primary.ConnectionString(), "^Host=[^;]*;Port=[^;]*;", "");
        await using var dataSource = new NpgsqlDataSourceBuilder(hosts).BuildMultiHost();
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));
        Prelatch(store);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);

        Assert.DoesNotContain(standby.Statements, static statement => statement.Contains("INSERT INTO"));
        Assert.Contains(primary.Statements, static statement => statement.Contains("INSERT INTO"));
    }

    /// <summary>
    /// With <c>AutoCreateSchema = false</c> an operator creates the queue table from the docs. The script there
    /// is the store's own DDL, both indexes included. Red before: postgresql.md had none.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public void TheDocumentedQueueTable_IsTheOneTheStoreCreates(Provider provider)
    {
        var (page, table, source, readyIndex, createdIndex) = provider == Provider.PostgreSql
            ? ("postgresql.md", $"public.{QueueTable}", "AsyncResponse.Transports.PostgreSQL/PostgreSqlTransportStore.cs",
                PostgreSqlTransportStore.IndexName(QueueTable, "ready"), PostgreSqlTransportStore.IndexName(QueueTable, "created"))
            : ("sqlserver.md", $"dbo.{QueueTable}", "AsyncResponse.Transports.SqlServer/SqlServerTransportStore.cs",
                SqlServerTransportStore.IndexName(QueueTable, "ready"), SqlServerTransportStore.IndexName(QueueTable, "created"));
        var root = FindRepoRoot();

        var scripts = Regex.Matches(File.ReadAllText(Path.Combine(root, "docs", page)), "```sql(.*?)```", RegexOptions.Singleline)
            .Select(static match => Flat(match.Groups[1].Value))
            .Where(script => script.Contains($"CREATE TABLE {table} ", StringComparison.Ordinal))
            .ToArray();
        Assert.True(scripts.Length == 1, $"docs/{page} has {scripts.Length} scripts that create {table}.");

        var ddl = Flat(File.ReadAllText(Path.Combine(root, "src", "Transports", source))
            .Replace("{MessageTable}", table, StringComparison.Ordinal)
            .Replace("{EmptyJsonObjectLiteral}", "'{}'", StringComparison.Ordinal)
            .Replace("{EmptyJsonObject}", "{}", StringComparison.Ordinal)
            .Replace("IF NOT EXISTS ", "", StringComparison.Ordinal));
        var createTable = Regex.Match(ddl, $@"CREATE TABLE {Regex.Escape(table)} \([^;]*\);");
        Assert.True(createTable.Success, $"{source} has no CREATE TABLE any more.");
        Assert.Contains(createTable.Value, scripts[0], StringComparison.Ordinal);
        Assert.Contains($"CREATE INDEX {readyIndex} ON {table} (queue, available_at, created_at);", scripts[0], StringComparison.Ordinal);
        Assert.Contains($"CREATE INDEX {createdIndex} ON {table} (created_at);", scripts[0], StringComparison.Ordinal);

        static string Flat(string sql) => Regex.Replace(sql, @"\s+", " ");
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>
    /// One provider's dispatcher with one delivery, whose ACK fails like a lost round trip until
    /// <see cref="AckedFrom"/>. The lease of 30 s and every wait run on a virtual clock, which moves from timer to
    /// timer.
    /// </summary>
    private sealed class SettlementRig : IAsyncDisposable
    {
        private readonly CancellationTokenSource _subscriberStop = new();
        private readonly CancellationTokenSource _hostStop = new();
        private readonly DateTimeOffset _started;
        private readonly IAsyncDisposable _dispatcher;
        private readonly Func<object?, Task> _handle;
        private int _tries;

        public SettlementRig(Provider provider, bool earlyAck)
        {
            _started = Clock.GetUtcNow();
            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            switch (provider)
            {
                case Provider.SqlServer:
                {
                    var subscriber = new SqlServerSubscriberOptions();
                    if (earlyAck)
                        subscriber.UseAckAfterEnqueue(1, 8, HangGuard);
                    var dispatcher = new SqlServerMessageDispatcher(
                        (_, _) => HandleOneAsync(), new() { ConnectionString = ClosedSqlServer, HostShutdownTimeout = null }, subscriber, Log, SqlServerSubscriberRole.Worker, Clock, _hostStop.Token);
                    _dispatcher = dispatcher;
                    _handle = delivery => dispatcher.HandleAsync(
                        (SqlServerTransportDelivery?)delivery ?? new(Guid.NewGuid(), "worker", "{}", headers, 1, AckAsync, Released, Buried, Renewed), _subscriberStop.Token);
                    break;
                }

                case Provider.PostgreSql:
                {
                    var subscriber = new PostgreSqlSubscriberOptions();
                    if (earlyAck)
                        subscriber.UseAckAfterEnqueue(1, 8, HangGuard);
                    var dispatcher = new PostgreSqlMessageDispatcher(
                        (_, _) => HandleOneAsync(), new() { HostShutdownTimeout = null }, subscriber, Log, PostgreSqlSubscriberRole.Worker, Clock, _hostStop.Token);
                    _dispatcher = dispatcher;
                    _handle = delivery => dispatcher.HandleAsync(
                        (PostgreSqlTransportDelivery?)delivery ?? new(Guid.NewGuid(), "worker", "{}", headers, 1, AckAsync, Released, Buried, Renewed), _subscriberStop.Token);
                    break;
                }

                default:
                {
                    var subscriber = new MongoDbSubscriberOptions();
                    if (earlyAck)
                        subscriber.UseAckAfterEnqueue(1, 8, HangGuard);
                    var dispatcher = new MongoDbMessageDispatcher(
                        (_, _) => HandleOneAsync(), new() { HostShutdownTimeout = null }, subscriber, Log, MongoDbSubscriberRole.Worker, Clock, _hostStop.Token);
                    _dispatcher = dispatcher;
                    _handle = delivery => dispatcher.HandleAsync(
                        (MongoDbTransportDelivery?)delivery ?? new(Guid.NewGuid(), "worker", "{}", headers, 1, AckAsync, Released, Buried, Renewed), _subscriberStop.Token);
                    break;
                }
            }
        }

        public VirtualTimeProvider Clock { get; } = new();

        public CollectingLogger Log { get; } = new();

        /// <summary>When the first ACK gets through; none does unless this is set.</summary>
        public TimeSpan? AckedFrom { get; init; }

        /// <summary>What begins to stop while the handler runs: <c>nothing</c>, <c>the subscriber</c> or <c>the host</c>.</summary>
        public string Stops { get; init; } = "nothing";

        public bool HandlerFails { get; init; }

        /// <summary>An ACK gets no answer, and ends at the limits the stores give it with this lease.</summary>
        public bool Hangs { get; init; }

        /// <summary>A delivery that a store claimed, in the place of the rig's own.</summary>
        public object? Delivery { get; init; }

        public bool Acked { get; private set; }

        public int Tries => Volatile.Read(ref _tries);

        public TimeSpan Elapsed => Clock.GetUtcNow() - _started;

        /// <summary>Settles the delivery, moving the clock to each next timer that <paramref name="mayPass"/> lets it.</summary>
        public async Task HandleAsync(Func<TimeSpan, bool>? mayPass = null)
        {
            var work = _handle(Delivery);
            var deadline = DateTime.UtcNow + HangGuard;
            while (!work.IsCompleted)
            {
                Assert.True(DateTime.UtcNow < deadline, $"The delivery is not settled after {Tries} tries and {Elapsed}.");
                if (Clock.NextTimerDueAt is { } due && mayPass?.Invoke(due - _started) != false)
                    Clock.AdvanceTo(due);
                await Task.Delay(1);
            }

            await work;
        }

        public void StopTheHost() => _hostStop.Cancel();

        public async Task WaitForTriesAsync(int count)
        {
            var deadline = DateTime.UtcNow + HangGuard;
            while (Tries < count)
            {
                Assert.True(DateTime.UtcNow < deadline, $"Only {Tries} of {count} tries were made.");
                await Task.Delay(1);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _dispatcher.DisposeAsync();
            _subscriberStop.Dispose();
            _hostStop.Dispose();
        }

        private Task HandleOneAsync()
        {
            if (Stops == "the subscriber")
                _subscriberStop.Cancel();
            if (Stops == "the host")
                _hostStop.Cancel();
            return HandlerFails ? throw new InvalidOperationException("handler failed") : Task.CompletedTask;
        }

        private ValueTask AckAsync()
        {
            var number = Interlocked.Increment(ref _tries);
            if (Hangs)
                return EndAtItsLimitAsync(TimeSpan.FromSeconds(number == 1 ? 7.5 : 15));
            if (AckedFrom is not { } from || Elapsed < from)
                throw new TimeoutException("the round trip was lost");
            Acked = true;
            return ValueTask.CompletedTask;
        }

        private async ValueTask EndAtItsLimitAsync(TimeSpan limit)
        {
            await Task.Delay(limit, Clock);
            throw new TimeoutException("no answer");
        }

        private static ValueTask Released(TimeSpan delay) => ValueTask.CompletedTask;

        private static ValueTask<bool> Buried(Exception exception, bool deleteOriginal, CancellationToken cancellationToken) => ValueTask.FromResult(true);

        private static ValueTask<bool> Renewed(CancellationToken cancellationToken) => ValueTask.FromResult(true);
    }

    /// <summary>A real store over a scripted server that hands out one job and does not answer the first statement that settles it.</summary>
    private sealed class SilentSqlServer : IAsyncDisposable
    {
        private readonly List<Func<ValueTask>> _resources = [];
        private readonly string _settles;
        private readonly Func<Task<object?>> _claim;
        private readonly Action<TimeProvider> _setClock;
        private int _settlements;

        public SilentSqlServer(Provider provider, string settles)
        {
            _settles = settles;
            if (provider == Provider.PostgreSql)
            {
                var server = new PgServer();
                server.Respond = statement => statement.Contains("FOR UPDATE SKIP LOCKED")
                    ? Task.FromResult(PgServer.Reply.Rows(
                        [("id", PgServer.Uuid), ("queue", PgServer.Text), ("payload_json", PgServer.Text), ("headers_json", PgServer.Text), ("attempts", PgServer.Int4)],
                        [Guid.NewGuid(), "worker", "{}", "{}", 1]))
                    : IsSilent(statement.Sql) ? new TaskCompletionSource<PgServer.Reply>().Task : Task.FromResult(PgServer.Reply.Command(statement.Sql));
                var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
                var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));
                Prelatch(store);
                _claim = async () => await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None);
                _setClock = clock => store.Clock = clock;
                _resources.AddRange([server.DisposeAsync, dataSource.DisposeAsync]);
            }
            else
            {
                var server = new TdsServer();
                server.Respond = statement => statement.Contains("WITH next AS")
                    ? Task.FromResult(TdsServer.Reply.Rows(
                        [("id", TdsServer.Type.Guid), ("payload_json", TdsServer.Type.NVarCharMax), ("headers_json", TdsServer.Type.NVarCharMax), ("attempts", TdsServer.Type.Int)],
                        [Guid.NewGuid(), "{}", "{}", 1]))
                    : IsSilent(statement.Sql) ? new TaskCompletionSource<TdsServer.Reply>().Task : Task.FromResult(TdsServer.Reply.Affected(1));
                var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));
                Prelatch(store);
                _claim = async () => await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None);
                _setClock = clock => store.Clock = clock;
                _resources.Add(server.DisposeAsync);
            }
        }

        public TimeProvider Clock { set => _setClock(value); }

        public int Settlements => Volatile.Read(ref _settlements);

        public Task<object?> ClaimAsync() => _claim();

        public async ValueTask DisposeAsync()
        {
            foreach (var dispose in _resources)
                await dispose();
        }

        private bool IsSilent(string sql)
            => sql.Contains(_settles, StringComparison.Ordinal) && sql.Contains("lock_id", StringComparison.Ordinal) && Interlocked.Increment(ref _settlements) == 1;
    }

    /// <summary>
    /// What <paramref name="publish"/> throws in a scope that is left without completing it: one that flows with
    /// the code, or one of this thread alone, the way synchronous code uses it.
    /// </summary>
    private static async Task<Exception?> PublishInAScopeAsync(bool asyncFlow, Func<Task> publish)
    {
        if (asyncFlow)
        {
            using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            return await Record.ExceptionAsync(publish);
        }

        return await Task.Run(() =>
        {
            using var scope = new TransactionScope();
            return Wait(publish);
        });
    }

    private static Exception? PublishInAnEndedScopeOfThisThread(Func<Task> publish, bool completeAlready)
    {
        using var transaction = new CommittableTransaction();
        using var scope = new TransactionScope(transaction);
        if (completeAlready)
            scope.Complete();
        else
            transaction.Rollback();
        return Wait(publish);
    }

    private static (Exception? Failure, TransactionStatus Status) PublishInAScopeThatGoesOn(Func<Task> publish)
    {
        using var scope = new TransactionScope();
        var failure = Wait(publish);
        var status = Transaction.Current!.TransactionInformation.Status;
        scope.Complete();
        return (failure, status);
    }

    private static Exception? Wait(Func<Task> publish)
    {
        try
        {
            publish().GetAwaiter().GetResult();
            return null;
        }
        catch (Exception failure)
        {
            return failure;
        }
    }

    private static void Prelatch(object store)
        => store.GetType().GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);

    private static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "IOrders", MethodName = "Ship", Params = [] }
    };

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
            directory = directory.Parent;
        return directory?.FullName ?? throw new InvalidOperationException("AsyncResponse.slnx is not above the test's directory.");
    }

    /// <summary>Answers Npgsql's question for the role of a host; everything else is just completed.</summary>
    private static Func<PgServer.Statement, Task<PgServer.Reply>> PostgreSqlHost(bool isStandby)
        => statement => Task.FromResult(statement switch
        {
            _ when statement.Contains("pg_is_in_recovery") => PgServer.Reply.Rows([("pg_is_in_recovery", PgServer.Bool)], [isStandby]),
            _ when statement.Contains("default_transaction_read_only") => PgServer.Reply.Rows([("default_transaction_read_only", PgServer.Text)], ["off"]),
            _ => PgServer.Reply.Command(statement.Sql)
        });

    /// <summary>
    /// The catalog of a schema that holds the queue table as the store wants it, with the index on
    /// <c>created_at</c>, with one that is not valid and ready, or without.
    /// </summary>
    private static Func<PgServer.Statement, Task<PgServer.Reply>> PostgreSqlCatalog(bool createdIndex, bool createdIndexIsReady = true)
    {
        const int TextArray = 1009;
        (string, int)[] relationColumns =
        [
            ("relname", PgServer.Text), ("relkind", PgServer.Text), ("relpersistence", PgServer.Text), ("owner", PgServer.Text), ("amname", PgServer.Text),
            ("indisunique", PgServer.Bool), ("partial", PgServer.Bool), ("usable", PgServer.Bool), ("keys", TextArray),
            ("seqtype", PgServer.Text), ("increment", PgServer.Int8), ("cache", PgServer.Int8), ("cycle", PgServer.Bool), ("max", PgServer.Int8), ("primary_key", TextArray)
        ];
        (string, int)[] columnColumns =
        [
            ("relname", PgServer.Text), ("attname", PgServer.Text), ("type", PgServer.Text), ("not_null", PgServer.Bool),
            ("default", PgServer.Text), ("writable", PgServer.Bool), ("collname", PgServer.Text), ("deterministic", PgServer.Bool)
        ];
        object?[][] columns =
        [
            Column("id", "uuid"), Column("queue", "text"), Column("payload_json", "text"), Column("headers_json", "text", "'{}'::text"),
            Column("created_at", "timestamp with time zone", "now()"), Column("available_at", "timestamp with time zone", "now()"),
            Column("locked_until", "timestamp with time zone", notNull: false), Column("lock_id", "uuid", notNull: false),
            Column("attempts", "integer", "0"), Column("dead_letter_reason", "text", notNull: false)
        ];
        List<object?[]> relations = [Relation(QueueTable, "r", "", "heap", [], ["id"]), Relation($"{QueueTable}_ready_idx", "i", QueueTable, "btree", ["queue", "available_at", "created_at"], [])];
        if (createdIndex)
            relations.Add(Relation($"{QueueTable}_created_idx", "i", QueueTable, "btree", ["created_at"], [], createdIndexIsReady));

        return statement => Task.FromResult(statement switch
        {
            _ when statement.Contains("SELECT EXISTS") => PgServer.Reply.Rows([("exists", PgServer.Bool)], [true]),
            _ when statement.Contains("information_schema.columns") => PgServer.Reply.Rows([("payload", PgServer.Bool), ("headers", PgServer.Bool)], [false, false]),
            _ when statement.Contains("c.relkind::text") => PgServer.Reply.Rows(relationColumns, [.. relations]),
            _ when statement.Contains("format_type(") => PgServer.Reply.Rows(columnColumns, columns),
            _ when statement.Contains("i.indisvalid") && !statement.Text(1)!.EndsWith("_created_idx", StringComparison.Ordinal)
                => PgServer.Reply.Rows([("usable", PgServer.Bool)], [true]),
            _ when statement.Contains("i.indisvalid") => createdIndex
                ? PgServer.Reply.Rows([("usable", PgServer.Bool)], [createdIndexIsReady])
                : PgServer.Reply.Rows([("usable", PgServer.Bool)]),
            _ => PgServer.Reply.Command(statement.Sql)
        });

        static object?[] Relation(string name, string kind, string owner, string accessMethod, string[] keys, string[] primaryKey, bool usable = true)
            => [name, kind, "p", owner, accessMethod, false, false, usable, BinaryTextArray(keys), "", 1L, 1L, false, long.MaxValue, BinaryTextArray(primaryKey)];

        static object?[] Column(string name, string type, string defaultExpression = "", bool notNull = true)
            => [QueueTable, name, type, notNull, defaultExpression, defaultExpression.Length > 0, "", true];
    }

    /// <summary>A <c>text[]</c> in the server's binary format, as the string with these bytes in UTF-8 (none is above 0x7F).</summary>
    private static string BinaryTextArray(string[] items)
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

    /// <summary>
    /// A provider's worker transport over a scripted server that records its INSERTs. With
    /// <c>tableIsThere: false</c> the schema is the operator's and the table not there yet, so every publish asks
    /// for it first.
    /// </summary>
    private sealed class PublishRig : IAsyncDisposable
    {
        private readonly List<Func<ValueTask>> _resources = [];
        private readonly ConcurrentQueue<(Guid Id, string Sql)> _inserts = new();
        private Func<TimeSpan?, Task> _publish = null!;
        private Func<Task<bool>> _writeCopy = null!;
        private Action<Func<Task<bool>>> _admit = null!;

        /// <summary>Whether an INSERT, numbered from 1, is chosen as the victim of a deadlock.</summary>
        public Func<int, bool> Deadlocks { get; set; } = static _ => false;

        /// <summary>The error SQL Server answers every INSERT with.</summary>
        public int? SqlServerInsertError { get; set; }

        /// <summary>Asked for every connection; <c>false</c> refuses it.</summary>
        public Func<Task<bool>> Admit { set => _admit(value); }

        public int Port { get; private set; }

        /// <summary>The ids the INSERTs carried, in order.</summary>
        public Guid[] Inserted => [.. _inserts.Select(static insert => insert.Id)];

        public string[] InsertStatements => [.. _inserts.Select(static insert => insert.Sql)];

        public Task PublishAsync(TimeSpan? delay = null) => _publish(delay);

        /// <summary>Claims a job and writes the dead-letter copy it gets when it fails after an early ACK.</summary>
        public Task<bool> WriteEarlyAckCopyAsync() => _writeCopy();

        public static PublishRig Create(Provider provider, string connectionStringSuffix = "", bool tableIsThere = true)
        {
            var rig = new PublishRig();
            var failure = new InvalidOperationException("handler failed");
            if (provider == Provider.PostgreSql)
            {
                var server = new PgServer();
                server.Respond = statement => Task.FromResult(rig.Answer(statement));
                var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + connectionStringSuffix);
                var options = Options.Create(new PostgreSqlAsyncResponseTransportOptions
                {
                    AutoCreateSchema = tableIsThere,
                    PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                    PublishRetryMaxDelay = TimeSpan.FromMilliseconds(1)
                });
                var store = new PostgreSqlTransportStore(dataSource, options);
                if (tableIsThere)
                    Prelatch(store);
                var transport = new PostgreSqlWorkerTransport(options, store);
                rig.Port = server.Port;
                rig._publish = delay => delay is { } pending ? transport.PublishAsync(Job(), pending) : transport.PublishAsync(Job());
                rig._writeCopy = async () => await (await store.TryClaimAsync("worker", HangGuard, CancellationToken.None))!.DeadLetterAsync(failure, false, CancellationToken.None);
                rig._admit = admit => server.Admit = admit;
                rig._resources.AddRange([dataSource.DisposeAsync, server.DisposeAsync]);
            }
            else
            {
                var server = new TdsServer();
                server.Respond = statement => Task.FromResult(rig.Answer(statement));
                var options = Options.Create(new SqlServerAsyncResponseTransportOptions
                {
                    ConnectionString = server.ConnectionString() + connectionStringSuffix,
                    AutoCreateSchema = tableIsThere,
                    PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                    PublishRetryMaxDelay = TimeSpan.FromMilliseconds(1)
                });
                var store = new SqlServerTransportStore(options);
                if (tableIsThere)
                    Prelatch(store);
                var transport = new SqlServerWorkerTransport(options, store);
                rig.Port = server.Port;
                rig._publish = delay => delay is { } pending ? transport.PublishAsync(Job(), pending) : transport.PublishAsync(Job());
                rig._writeCopy = async () => await (await store.TryClaimAsync("worker", HangGuard, CancellationToken.None))!.DeadLetterAsync(failure, false, CancellationToken.None);
                rig._admit = admit => server.Admit = admit;
                rig._resources.Add(server.DisposeAsync);
            }

            return rig;
        }

        private PgServer.Reply Answer(PgServer.Statement statement)
        {
            if (statement.Contains("SELECT EXISTS"))
                return PgServer.Reply.Rows([("exists", PgServer.Bool)], [false]);
            if (!statement.Contains("INSERT INTO"))
                return PgServer.Reply.Command(statement.Sql);

            return Record(statement.Uuid(0), statement.Sql)
                ? PgServer.Reply.Error("40P01", "deadlock detected")
                : PgServer.Reply.Command("INSERT");
        }

        private TdsServer.Reply Answer(TdsServer.Statement statement)
        {
            if (statement.Contains("sys.objects"))
                return TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [0]);
            if (statement.Contains("WITH next AS"))
            {
                return TdsServer.Reply.Rows(
                    [("id", TdsServer.Type.Guid), ("payload_json", TdsServer.Type.NVarCharMax), ("headers_json", TdsServer.Type.NVarCharMax), ("attempts", TdsServer.Type.Int)],
                    [Guid.NewGuid(), "{}", "{}", 1]);
            }

            if (!statement.Contains("INSERT INTO"))
                return TdsServer.Reply.Affected(1);

            if (Record((Guid)statement["id"]!, statement.Sql))
                return TdsServer.Reply.Error(1205, "chosen as the deadlock victim");
            return SqlServerInsertError is { } number ? TdsServer.Reply.Error(number, "scripted") : TdsServer.Reply.Affected(1);
        }

        private bool Record(Guid id, string sql)
        {
            _inserts.Enqueue((id, sql));
            return Deadlocks(_inserts.Count);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var dispose in _resources)
                await dispose();
        }
    }

    /// <summary>
    /// Every command SqlClient sends to one port while this is alive. Taken from the driver's own diagnostics,
    /// since a parameter's declared type is not in what the scripted server records.
    /// </summary>
    private sealed class SqlCommandRecorder : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
    {
        private readonly string _dataSource;
        private readonly ConcurrentQueue<(string Sql, string Name, System.Data.SqlDbType Type, int Size)> _parameters = new();
        private readonly ConcurrentBag<IDisposable> _subscriptions = [];

        public SqlCommandRecorder(int port)
        {
            _dataSource = $"127.0.0.1,{port}";
            _subscriptions.Add(DiagnosticListener.AllListeners.Subscribe(this));
        }

        /// <summary>How the parameters <paramref name="names"/> were declared in every command that contains <paramref name="fragment"/>.</summary>
        public (string Name, System.Data.SqlDbType Type, int Size)[] TextsOf(string fragment, string[] names)
            => [.. _parameters
                .Where(parameter => parameter.Sql.Contains(fragment, StringComparison.Ordinal) && names.Contains(parameter.Name))
                .Select(static parameter => (parameter.Name, parameter.Type, parameter.Size))];

        void IObserver<DiagnosticListener>.OnNext(DiagnosticListener listener)
        {
            if (listener.Name == "SqlClientDiagnosticListener")
                _subscriptions.Add(listener.Subscribe(this));
        }

        void IObserver<KeyValuePair<string, object?>>.OnNext(KeyValuePair<string, object?> diagnostic)
        {
            if (diagnostic.Key != "Microsoft.Data.SqlClient.WriteCommandBefore"
                || diagnostic.Value?.GetType().GetProperty("Command")?.GetValue(diagnostic.Value) is not SqlCommand command
                || command.Connection?.DataSource != _dataSource)
            {
                return;
            }

            foreach (SqlParameter parameter in command.Parameters)
                _parameters.Enqueue((command.CommandText, parameter.ParameterName, parameter.SqlDbType, parameter.Size));
        }

        void IObserver<DiagnosticListener>.OnCompleted()
        {
        }

        void IObserver<DiagnosticListener>.OnError(Exception error)
        {
        }

        void IObserver<KeyValuePair<string, object?>>.OnCompleted()
        {
        }

        void IObserver<KeyValuePair<string, object?>>.OnError(Exception error)
        {
        }

        public void Dispose()
        {
            foreach (var subscription in _subscriptions)
                subscription.Dispose();
        }
    }
}
