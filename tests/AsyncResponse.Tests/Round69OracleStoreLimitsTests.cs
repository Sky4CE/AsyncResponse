using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.DurableFlows.Oracle;
using Microsoft.Extensions.Options;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the time limits of the Oracle flow store. ODP.NET ends a command by asking the server to stop
/// and waits for the answer, which never comes from a server that is gone, nor through a proxy or firewall
/// that swallows the request. So the server is given a limit for its lock waits, and the store keeps one of
/// its own around everything. A real lock and a real silent connection are in
/// <c>Round69OracleStoreIntegrationTests</c>.
/// </summary>
public sealed class Round69OracleStoreLimitsTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ------------------------------------------------------------------------- the store's limit

    /// <summary>
    /// The server accepts the connection and says nothing. The driver waits for the connection timeout, a
    /// minute here; the store does not, neither for the first look at the table nor for any operation.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AServerThatFallsSilent_EndsEveryOperationAtTheStoresOwnLimit(bool tableIsVerified)
    {
        await using var server = new SilentTcpServer();
        var store = new OracleFlowStateStore(Options.Create(new OracleDurableFlowOptions
        {
            ConnectionString = $"User Id=u;Password=p;Data Source=127.0.0.1:{server.Port}/X;Connection Timeout=60;Pooling=false"
        }));
        typeof(OracleFlowStateStore).GetProperty("OperationLimit", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(store, TimeSpan.FromMilliseconds(200));
        if (tableIsVerified)
            typeof(OracleFlowStateStore).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);

        foreach (var operation in EveryOperation(store))
        {
            var lapse = await Assert.ThrowsAsync<TimeoutException>(() => operation().WaitAsync(HangGuard));
            Assert.StartsWith("The Oracle durable-flow store's ", lapse.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// An operation may first wait for a pooled connection, as long as the connection string allows, and then
    /// has its commands' time. Cut off before the driver would have answered by itself, a host that is only
    /// busy would fail, and nobody would know whether its checkpoint was written.
    /// </summary>
    [Theory]
    [InlineData("", 15 + 30 + 10)]
    [InlineData(";Connection Timeout=60", 60 + 30 + 10)]
    [InlineData(";Connection Timeout=0", 86_400 + 30 + 10)] // the driver's word for no limit
    public void AnOperationsLimit_LeavesTheDriverTheTimeToAnswerItself(string connectionTimeout, int seconds)
    {
        var store = new OracleFlowStateStore(Options.Create(new OracleDurableFlowOptions
        {
            ConnectionString = "User Id=u;Password=p;Data Source=unused" + connectionTimeout
        }));

        Assert.Equal(TimeSpan.FromSeconds(seconds), Required("LimitOf").Invoke(store, [30]));
    }

    /// <summary>The application's own limit counts, but one that says "for ever" with a huge number is more than a timer takes.</summary>
    [Theory]
    [InlineData(0, 30)]
    [InlineData(5, 5)]
    [InlineData(600, 600)]
    [InlineData(int.MaxValue, 86_400)]
    public void TheApplicationsOwnCommandTimeout_Counts_UpToADay(int configured, int seconds)
        => Assert.Equal(seconds, Required("TimeoutOf").Invoke(null, [configured, 30]));

    /// <summary>
    /// The statement may still be running when its caller has been told to give up. Its connection must not
    /// go back to the pool then: the next caller would find a session in the middle of somebody else's work.
    /// </summary>
    [Fact]
    public async Task AnOperationThatIsGivenUp_KeepsItsConnection_UntilItReallyEnds()
    {
        var connection = new ObservedConnection();
        var answer = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await Assert.ThrowsAsync<TimeoutException>(() => RunAsync(connection, (_, _) => answer.Task, limit: TimeSpan.FromMilliseconds(50)).WaitAsync(HangGuard));
        Assert.False(connection.GivenBack.IsCompleted);

        answer.SetResult(true);
        await connection.GivenBack.WaitAsync(HangGuard);
    }

    /// <summary>
    /// Some of ODP.NET's network calls are synchronous: a ledger that does not fit into a PL/SQL string becomes
    /// a temporary LOB while the statement is prepared. Made on the caller's own thread, such a call came before
    /// the limit had begun, and on a silent connection it does not come back.
    /// </summary>
    [Fact]
    public async Task AnOperationThatBlocksItsThread_EndsAtTheLimitToo()
    {
        var connection = new ObservedConnection();
        using var answer = new ManualResetEventSlim();
        try
        {
            var run = Task.Run(() => RunAsync(
                connection,
                (_, _) =>
                {
                    answer.Wait();
                    return Task.FromResult(true);
                },
                limit: TimeSpan.FromMilliseconds(50)));

            var lapse = await Assert.ThrowsAsync<TimeoutException>(() => run.WaitAsync(HangGuard));
            Assert.StartsWith("The store's test did not finish within", lapse.Message, StringComparison.Ordinal);
        }
        finally
        {
            answer.Set();
        }

        await connection.GivenBack.WaitAsync(HangGuard);
    }

    /// <summary>The caller has been told that the operation was given up: a connection that comes then must not start it.</summary>
    [Fact]
    public async Task AConnectionThatComesAfterTheLimit_IsGivenBackUnused()
    {
        var connection = new ObservedConnection();
        var arrival = new TaskCompletionSource<ObservedConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var toldToStop = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var used = false;

        await Assert.ThrowsAsync<TimeoutException>(() => RunAsync(
            connection,
            (_, _) =>
            {
                used = true;
                return Task.FromResult(true);
            },
            limit: TimeSpan.FromMilliseconds(50),
            open: token =>
            {
                token.Register(toldToStop.SetResult);
                return arrival.Task;
            }).WaitAsync(HangGuard));

        await toldToStop.Task.WaitAsync(HangGuard);
        arrival.SetResult(connection);
        await connection.GivenBack.WaitAsync(HangGuard);
        Assert.False(used);
    }

    /// <summary>
    /// What the engine does after a checkpoint it cancelled depends on whether the checkpoint was written,
    /// and it reads the ledger to find out. A command that is still on its way would be missed there, so the
    /// driver gets a moment to say how it ended.
    /// </summary>
    [Fact]
    public async Task ACancelledOperation_ReportsHowTheDriverEndedIt()
    {
        using var caller = new CancellationTokenSource();
        var connection = new ObservedConnection();
        var ended = new InvalidOperationException("ORA-01013: user requested cancel of current operation");
        // An operation that is cancelled before it has begun never reaches the driver.
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var run = RunAsync(
            connection,
            async (_, token) =>
            {
                started.SetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                throw ended;
            },
            limit: TimeSpan.FromMinutes(5),
            cancellationToken: caller.Token);
        await started.Task.WaitAsync(HangGuard);
        await caller.CancelAsync();

        Assert.Same(ended, await Assert.ThrowsAsync<InvalidOperationException>(() => run.WaitAsync(HangGuard)));
        Assert.True(connection.GivenBack.IsCompleted);
    }

    [Fact]
    public async Task ACancelledOperationTheDriverDoesNotEnd_IsLeftBehind()
    {
        using var caller = new CancellationTokenSource();
        var connection = new ObservedConnection();
        var answer = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var run = RunAsync(
            connection,
            (_, _) =>
            {
                started.SetResult();
                return answer.Task;
            },
            limit: TimeSpan.FromMinutes(5),
            grace: TimeSpan.FromMilliseconds(50),
            cancellationToken: caller.Token);
        await started.Task.WaitAsync(HangGuard);
        await caller.CancelAsync();

        var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run.WaitAsync(HangGuard));
        Assert.Equal(caller.Token, cancelled.CancellationToken);
        Assert.False(connection.GivenBack.IsCompleted);
        answer.SetResult(true);
        await connection.GivenBack.WaitAsync(HangGuard);
    }

    /// <summary>
    /// A driver stops its command on the thread that cancels, and on a connection that has gone silent it may
    /// not come back from that. The engine cancels on paths of its own: a lease that was lost, a host that stops.
    /// </summary>
    [Fact]
    public async Task ACancellation_DoesNotWaitForTheDriver()
    {
        using var caller = new CancellationTokenSource();
        using var sent = new ManualResetEventSlim();
        var connection = new ObservedConnection();
        var answer = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var run = RunAsync(
            connection,
            (_, token) =>
            {
                token.Register(sent.Wait);
                started.SetResult();
                return answer.Task;
            },
            limit: TimeSpan.FromMinutes(5),
            grace: TimeSpan.FromMilliseconds(50),
            cancellationToken: caller.Token);
        try
        {
            await started.Task.WaitAsync(HangGuard);
            await Task.Run(caller.Cancel).WaitAsync(HangGuard);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run.WaitAsync(HangGuard));
        }
        finally
        {
            sent.Set();
            answer.SetResult(true);
        }

        await connection.GivenBack.WaitAsync(HangGuard);
    }

    // ------------------------------------------------------------------- a checkpoint's outcome

    /// <summary>
    /// A checkpoint whose answer never came may be written all the same. Reported as failed, one that marks
    /// a step as waiting leaves the next execution waiting for a request that was never sent, for the whole
    /// step timeout. Found in the ledger, it counts.
    /// </summary>
    [Fact]
    public async Task ACheckpointWhoseAnswerIsMissing_CountsAsWritten_OnlyWhenTheLedgerShowsIt()
    {
        var lapse = new TimeoutException("no answer");

        Assert.True(await SettleAsync(() => Task.FromException<bool>(lapse), () => Task.FromResult(true)));
        Assert.Same(lapse, await Assert.ThrowsAsync<TimeoutException>(() => SettleAsync(() => Task.FromException<bool>(lapse), () => Task.FromResult(false))));
        Assert.Same(lapse, await Assert.ThrowsAsync<TimeoutException>(
            () => SettleAsync(() => Task.FromException<bool>(lapse), () => Task.FromException<bool>(new InvalidOperationException("the server is gone")))));

        // An answer is an answer: nothing is looked up after one, nor after an error that is one.
        static Task<bool> NobodyAsks() => throw new InvalidOperationException("asked");
        Assert.True(await SettleAsync(() => Task.FromResult(true), NobodyAsks));
        Assert.False(await SettleAsync(() => Task.FromResult(false), NobodyAsks));
        var refused = new InvalidOperationException("ORA-30006");
        Assert.Same(refused, await Assert.ThrowsAsync<InvalidOperationException>(() => SettleAsync(() => Task.FromException<bool>(refused), NobodyAsks)));
    }

    /// <summary>
    /// A commit cannot be taken back. One that stalls, on a standby that has vanished or a full redo log, is
    /// still written after the driver's own limit has ended the call with ORA-01013, and after a connection that
    /// broke nobody knows. Any other error is the server's word that nothing was written.
    /// </summary>
    [Theory]
    [InlineData(1013, true)] // user requested cancel of current operation
    [InlineData(28, true)] // your session has been killed
    [InlineData(1092, true)] // ORACLE instance terminated
    [InlineData(3113, true)] // end-of-file on communication channel
    [InlineData(3114, true)] // not connected to ORACLE
    [InlineData(3135, true)] // connection lost contact
    [InlineData(12537, true)] // connection closed
    [InlineData(12547, true)] // lost contact
    [InlineData(12570, true)] // packet reader failure
    [InlineData(12571, true)] // packet writer failure
    [InlineData(30006, false)] // the wait for the row's lock is over
    [InlineData(6550, false)] // the block does not compile
    [InlineData(1, false)]
    public void ACheckpointsOutcome_IsOpen_AfterTheseErrors(int number, bool open)
        => Assert.Equal(open, Required("LeavesOutcomeOpen").Invoke(null, [number]));

    // ---------------------------------------------------------------------- the server's limit

    /// <summary>
    /// Oracle waits for a locked row for ever and leaves the queue only on a request that may not reach it.
    /// A checkpoint left in that queue is applied when the lock goes, long after its execution was given up.
    /// Asked for the lock with a limit, the server ends the wait itself, and before the driver's own limit.
    /// </summary>
    [Theory]
    [InlineData(30, 25)]
    [InlineData(120, 115)]
    [InlineData(3, 1)]
    public void ARowsChange_WaitsForItsLock_NoLongerThanItsCommandMay(int commandTimeout, int lockWait)
    {
        var sql = (string)Required("RowChangeSql").Invoke(null, ["FLOWS", "UPDATE FLOWS SET revision = :new_revision", "flow_id = :flow_id AND revision = :expected_revision", commandTimeout])!;

        Assert.Contains(
            $"SELECT 1 INTO row_found FROM FLOWS WHERE flow_id = :flow_id AND revision = :expected_revision FOR UPDATE WAIT {lockWait};",
            sql,
            StringComparison.Ordinal);
        Assert.Contains("UPDATE FLOWS SET revision = :new_revision WHERE flow_id = :flow_id AND revision = :expected_revision;", sql, StringComparison.Ordinal);
        // Every way out ends the transaction the lock was taken in.
        Assert.Contains("COMMIT", sql, StringComparison.Ordinal);
        Assert.Equal(2, Regex.Matches(sql, @"\bROLLBACK;").Count);
    }

    /// <summary>
    /// The prune runs every few minutes on every host. Behind a locked row it would wait as long as the lock
    /// lasts, each time on one more connection, until the pool had none left.
    /// </summary>
    [Fact]
    public void ThePrune_LeavesLockedRowsForTheNextTime()
    {
        var sql = (string)Required("PruneSql").Invoke(null, ["FLOWS"])!;

        // The batch counts the rows it could lock. ROWNUM counts before the lock: a locked row took a place in
        // every batch, and one that is not full is read as the last. But ROWNUM also told the optimizer that a
        // batch is all it wants; without it the query has to name the index, or it may read the whole table.
        Assert.Contains(
            "SELECT /*+ INDEX(run (expires_at_utc)) */ run.flow_id FROM FLOWS run WHERE run.expires_at_utc <= SYS_EXTRACT_UTC(SYSTIMESTAMP) FOR UPDATE SKIP LOCKED;",
            sql,
            StringComparison.Ordinal);
        Assert.Contains("LIMIT 1000;", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("ROWNUM", sql, StringComparison.Ordinal);
        // Under the lock the expiry counts once more: a run created again in between has the same id.
        Assert.Contains(
            "DELETE FROM FLOWS WHERE flow_id = expired_flow_ids(expired_index) AND expires_at_utc <= SYS_EXTRACT_UTC(SYSTIMESTAMP);",
            sql,
            StringComparison.Ordinal);
        Assert.Contains("COMMIT", sql, StringComparison.Ordinal);
        Assert.Single(Regex.Matches(sql, @"\bROLLBACK;"));
    }

    /// <summary>An UPDATE or a DELETE sent by itself has no limit on the server. (The create is a MERGE: it waits only for the row of its own run.)</summary>
    [Fact]
    public void NoStatement_ChangesRows_OutsideThoseLimits()
    {
        var source = File.ReadAllText(Path.Combine(
            Round69FlowStoreDocsTests.FindRepoRoot(), "src", "DurableFlows", "AsyncResponse.DurableFlows.Oracle", "OracleDurableFlows.cs"));

        Assert.Empty(Regex.Matches(source, """CommandText\s*=\s*\$?"+\s*(?<sql>(UPDATE|DELETE)[^;]*?)"+;""").Select(match => match.Groups["sql"].Value));
    }

    // ------------------------------------------------------------------------------- helpers

    private static Func<Task>[] EveryOperation(IFlowStateStore store)
    {
        var ttl = TimeSpan.FromMinutes(5);
        var state = new FlowState { FlowId = "flow", Status = FlowRunStatus.Running };
        return
        [
            () => store.LoadAsync("flow"),
            () => store.TryCreateAsync("flow", state, ttl),
            () => store.TryUpdateAsync("flow", new FlowState { FlowId = "flow", Status = FlowRunStatus.Running, Revision = 1 }, 0, ttl, "owner"),
            () => store.TryAcquireLeaseAsync("flow", "owner", TimeSpan.FromMinutes(1)),
            () => store.TryRenewLeaseAsync("flow", "owner", TimeSpan.FromMinutes(1)),
            () => store.ObserveLeaseAsync("flow"),
            () => store.ReleaseLeaseAsync("flow", "owner"),
            () => store.TryDeleteAsync("flow")
        ];
    }

    private static MethodInfo Required(string method)
    {
        var found = typeof(OracleFlowStateStore).GetMethods(BindingFlags.Static | BindingFlags.Instance | BindingFlags.NonPublic)
            .SingleOrDefault(candidate => candidate.Name == method);
        Assert.True(found is not null, $"The Oracle store has no {method}.");
        return found;
    }

    private static Task<bool> RunAsync(
        ObservedConnection connection,
        Func<ObservedConnection, CancellationToken, Task<bool>> operation,
        TimeSpan limit,
        TimeSpan? grace = null,
        CancellationToken cancellationToken = default,
        Func<CancellationToken, Task<ObservedConnection>>? open = null)
        => (Task<bool>)Required("RunOnOwnConnectionAsync").MakeGenericMethod(typeof(ObservedConnection), typeof(bool)).Invoke(
            null,
            [open ?? (_ => Task.FromResult(connection)), operation, limit, grace ?? TimeSpan.FromMinutes(5), "The store's test", cancellationToken])!;

    private static Task<bool> SettleAsync(Func<Task<bool>> write, Func<Task<bool>> isStored)
        => (Task<bool>)Required("SettleAsync").Invoke(null, [write, isStored, (Func<Exception, bool>)(failure => failure is TimeoutException)])!;

    /// <summary>A connection that tells when it is given back.</summary>
    private sealed class ObservedConnection : DbConnection
    {
        private readonly TaskCompletionSource _givenBack = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task GivenBack => _givenBack.Task;

        [AllowNull]
        public override string ConnectionString { get; set; } = "";

        public override string Database => "observed";
        public override string DataSource => "observed";
        public override string ServerVersion => "1";
        public override ConnectionState State => ConnectionState.Open;

        public override ValueTask DisposeAsync()
        {
            _givenBack.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public override void Open() { }
        public override void Close() { }
        public override void ChangeDatabase(string databaseName) => throw new NotSupportedException();
        protected override DbTransaction BeginDbTransaction(System.Data.IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }
}
