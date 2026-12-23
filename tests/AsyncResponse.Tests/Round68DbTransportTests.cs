using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using MongoDB.Driver;
using System.Collections.Concurrent;
using System.Reflection;
using Xunit;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using Rig = AsyncResponse.Tests.Round68DbTransportTests.Rig;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68 (dbtransport), the dispatcher half: what a stop does with the already-ACKed entries that
/// no background worker gets to, and which MongoDB faults the settlement retry covers. The dispatcher
/// (<c>src/Transports/Shared/DbTransportShared.cs</c>) compiles separately into the three database
/// transports, so the stop facts run against all of them.
/// </summary>
public sealed class Round68DbTransportTests
{
    public enum Provider
    {
        SqlServer,
        PostgreSql,
        MongoDb
    }

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// An entry is still queued when the drain lapses exactly because every worker is inside a
    /// handler, and the real handler takes no token. The routing lived only in the worker loop, so it
    /// never ran before the stop returned: the entries, whose rows the early ACK had deleted, were
    /// gone with the process. The stop routes them itself now — every copy, then every report. Red
    /// before: nothing recorded when DisposeAsync returned.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task EarlyAckStop_WithEveryWorkerBusy_WritesEveryCopyThenEveryReport_BeforeItReturns(Provider provider)
    {
        var rig = Rig.Build(provider, report: static () => ValueTask.CompletedTask);
        try
        {
            await rig.QueueBehindABusyWorkerAsync(3);

            await rig.StopAsync();

            Assert.Equal(["copy 2", "copy 3", "copy 4", "report 2", "report 3", "report 4"], rig.Records);
            Assert.DoesNotContain(rig.Log.Messages, IsLossLine);
        }
        finally
        {
            rig.ReleaseHandler();
        }

        Assert.Equal(1, rig.HandlerRuns);
    }

    /// <summary>
    /// A callback that never returns (an alert stuck on HTTP) was awaited between two burials, with no
    /// bound. Now it can cost neither the copies nor the stop: every copy is written before the first
    /// report, the stop ends within its budget, and the reports behind the stuck one are still
    /// started. Red before: nothing recorded when DisposeAsync returned.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task EarlyAckStop_WithAReportThatNeverReturns_StillWritesEveryCopy_AndEnds(Provider provider)
    {
        var stuck = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var rig = Rig.Build(provider, report: () => new ValueTask(stuck.Task));
        try
        {
            await rig.QueueBehindABusyWorkerAsync(3);

            await rig.StopAsync();

            Assert.Equal(["copy 2", "copy 3", "copy 4", "report 2", "report 3", "report 4"], rig.Records);

            // No report completed, but every job has its copy: nothing is lost.
            Assert.DoesNotContain(rig.Log.Messages, IsLossLine);
        }
        finally
        {
            stuck.TrySetResult();
            rig.ReleaseHandler();
        }
    }

    /// <summary>
    /// What the reserve does not cover is one Error with the number of jobs left with no record: read
    /// without a copy or a completed report, or never read at all. With dead-lettering on, the first
    /// copy here never returns (the write ignores its token, as a driver waiting for a dead server
    /// may) and no callback is configured; with it off, the callback never returns. Red before: the
    /// line carried no count, and the write was not bounded by the reserve because it was never made.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.MongoDb, true)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.MongoDb, false)]
    public async Task EarlyAckStop_CountsTheJobsLeftWithNoRecord(Provider provider, bool deadLetterEnabled)
    {
        var stuck = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationToken copyToken = default;
        var rig = deadLetterEnabled
            ? Rig.Build(provider, report: null, copy: token => { copyToken = token; return new ValueTask<bool>(stuck.Task); })
            : Rig.Build(provider, report: () => new ValueTask(stuck.Task), deadLetterEnabled: false);
        try
        {
            await rig.QueueBehindABusyWorkerAsync(3);

            await rig.StopAsync();

            var loss = Assert.Single(rig.Log.Messages, IsLossLine);
            Assert.Contains("3 already-ACKed message(s)", loss, StringComparison.Ordinal);
            Assert.Equal(deadLetterEnabled, loss.Contains("neither a dead-letter copy nor", StringComparison.Ordinal));
            Assert.Equal(!deadLetterEnabled, loss.Contains("DeadLetterEnabled is false", StringComparison.Ordinal));

            // The copy runs under the reserve, so its transient-fault retries end with it.
            Assert.Equal(deadLetterEnabled, copyToken.IsCancellationRequested);
        }
        finally
        {
            stuck.TrySetResult(true);
            rig.ReleaseHandler();
        }
    }

    /// <summary>
    /// The same when the workers had already ended with a fault: a stuck report can cost the entries
    /// behind it neither their copies nor their own reports. Red before: only the first of the two was
    /// copied.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task EarlyAckStop_AfterTheWorkersFaulted_WritesEveryCopyBeforeAStuckReport(Provider provider)
    {
        var stuck = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var rig = Rig.Build(provider, report: () => new ValueTask(stuck.Task));
        try
        {
            await rig.QueueBehindABusyWorkerAsync(2);
            rig.FaultTheWorker();

            await rig.StopAsync();

            Assert.Equal(["copy 2", "copy 3", "report 2", "report 3"], rig.Records);
        }
        finally
        {
            stuck.TrySetResult();
            rig.ReleaseHandler();
        }
    }

    /// <summary>
    /// An operation caught waiting for a connection when a primary change clears the pool fails with
    /// <see cref="MongoConnectionPoolPausedException"/>, which is not a
    /// <see cref="MongoConnectionException"/>: it counted as permanent, so the ACK of a finished job
    /// was not retried and the job ran again. Red before: one ACK attempt, and both packages'
    /// classifiers answered "permanent".
    /// </summary>
    [Fact]
    public async Task MongoDb_AnAckCaughtByAPausedConnectionPool_IsRetried()
    {
        var acks = 0;
        var log = new CollectingLogger();
        await using (var dispatcher = new MongoDbMessageDispatcher(
            static (_, _) => Task.CompletedTask,
            new MongoDbAsyncResponseTransportOptions(),
            new MongoDbSubscriberOptions(),
            log,
            MongoDbSubscriberRole.Worker))
        {
            await dispatcher.HandleAsync(
                new MongoDbTransportDelivery(
                    Guid.NewGuid(),
                    "worker",
                    "{}",
                    new Dictionary<string, string>(),
                    1,
                    () => ++acks == 1 ? throw new MongoConnectionPoolPausedException("the pool is paused") : ValueTask.CompletedTask,
                    static _ => ValueTask.CompletedTask,
                    static (_, _, _) => ValueTask.FromResult(true),
                    static _ => ValueTask.FromResult(true)),
                CancellationToken.None);
        }

        Assert.Equal(2, acks);
        Assert.DoesNotContain(log.Messages, message => message.StartsWith("Failed to ACK", StringComparison.Ordinal));

        // The channel package compiles its own copy of the classifier, for its publish retry.
        Assert.True(MongoDbChannelStore.IsTransient(new MongoConnectionPoolPausedException("the pool is paused")));
    }

    private static bool IsLossLine(string message) => message.Contains("are lost at process exit", StringComparison.Ordinal);

    /// <summary>
    /// One provider's early-ACK dispatcher with a single background worker. Its handler, like the real
    /// one, takes no notice of the token and runs until the test releases it. Deliveries are numbered
    /// from 1 by their attempt (which has no cap here), and <see cref="Records"/> lists the copies and
    /// reports in the order they were made.
    /// </summary>
    internal sealed class Rig
    {
        // Three quarters for the handlers and one, half a second, to route a few entries whose copies
        // and reports complete at once.
        private static readonly TimeSpan Drain = TimeSpan.FromSeconds(2);

        private readonly TaskCompletionSource _handlerRunning = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _handlerReleased = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentQueue<string> _records = new();
        private readonly Func<CancellationToken, ValueTask<bool>> _copy;
        private IAsyncDisposable _dispatcher = null!;
        private Func<int, Task> _handle = null!;
        private int _handlerRuns;

        private Rig(Func<CancellationToken, ValueTask<bool>> copy) => _copy = copy;

        public CollectingLogger Log { get; } = new();

        public string[] Records => _records.ToArray();

        public int HandlerRuns => Volatile.Read(ref _handlerRuns);

        public void ReleaseHandler() => _handlerReleased.TrySetResult();

        public void FailHandler() => _handlerReleased.TrySetException(new InvalidOperationException("handler failed"));

        /// <summary>Delivery 1 occupies the worker; the next <paramref name="count"/> are ACKed and left queued.</summary>
        public async Task QueueBehindABusyWorkerAsync(int count)
        {
            await _handle(1);
            await _handlerRunning.Task.WaitAsync(HangGuard);
            for (var number = 2; number <= count + 1; number++)
                await _handle(number);
        }

        // On another thread: a stop that blocks the one it is called on would never get to the guard.
        public Task StopAsync() => Task.Run(() => _dispatcher.DisposeAsync().AsTask()).WaitAsync(HangGuard);

        /// <summary>The records, as soon as there are <paramref name="count"/> of them.</summary>
        public async Task<string[]> WaitForRecordsAsync(int count)
        {
            using var hangGuard = new CancellationTokenSource(HangGuard);
            while (_records.Count < count)
                await Task.Delay(10, hangGuard.Token);
            return Records;
        }

        /// <summary>Makes the drain see its one worker as having ended with a fault.</summary>
        public void FaultTheWorker()
        {
            var workers = (Task[])_dispatcher.GetType().BaseType!
                .GetField("_backgroundWorkers", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(_dispatcher)!;
            workers[0] = Task.FromException(new InvalidOperationException("worker died"));
        }

        /// <param name="provider">Which provider's copy of the dispatcher to build.</param>
        /// <param name="report">What <c>OnBackgroundFailure</c> returns; <c>null</c> configures none.</param>
        /// <param name="copy">What the dead-letter write returns; written at once when omitted.</param>
        /// <param name="deadLetterEnabled">The transport's <c>DeadLetterEnabled</c>.</param>
        public static Rig Build(
            Provider provider,
            Func<ValueTask>? report,
            Func<CancellationToken, ValueTask<bool>>? copy = null,
            bool deadLetterEnabled = true)
        {
            var rig = new Rig(copy ?? (static _ => ValueTask.FromResult(true)));
            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            switch (provider)
            {
                case Provider.SqlServer:
                {
                    var options = new SqlServerAsyncResponseTransportOptions
                    {
                        ConnectionString = "Server=localhost;Database=unused;User ID=sa;Password=unused;TrustServerCertificate=True",
                        DeadLetterEnabled = deadLetterEnabled
                    };
                    var subscriber = new SqlServerSubscriberOptions { MaxDeliveryAttempts = 0 };
                    subscriber.UseAckAfterEnqueue(1, 64, Drain);
                    if (report is not null)
                        subscriber.OnBackgroundFailure = context => rig.ReportAsync(context.Attempt, report);
                    var dispatcher = new SqlServerMessageDispatcher((_, _) => rig.HandleOneAsync(), options, subscriber, rig.Log, SqlServerSubscriberRole.Worker);
                    rig._dispatcher = dispatcher;
                    rig._handle = number => dispatcher.HandleAsync(
                        new SqlServerTransportDelivery(
                            Guid.NewGuid(), "worker", "{}", headers, number, Settled, Released, (_, _, token) => rig.CopyAsync(number, token), Renewed),
                        CancellationToken.None);
                    break;
                }

                case Provider.PostgreSql:
                {
                    var options = new PostgreSqlAsyncResponseTransportOptions { DeadLetterEnabled = deadLetterEnabled };
                    var subscriber = new PostgreSqlSubscriberOptions { MaxDeliveryAttempts = 0 };
                    subscriber.UseAckAfterEnqueue(1, 64, Drain);
                    if (report is not null)
                        subscriber.OnBackgroundFailure = context => rig.ReportAsync(context.Attempt, report);
                    var dispatcher = new PostgreSqlMessageDispatcher((_, _) => rig.HandleOneAsync(), options, subscriber, rig.Log, PostgreSqlSubscriberRole.Worker);
                    rig._dispatcher = dispatcher;
                    rig._handle = number => dispatcher.HandleAsync(
                        new PostgreSqlTransportDelivery(
                            Guid.NewGuid(), "worker", "{}", headers, number, Settled, Released, (_, _, token) => rig.CopyAsync(number, token), Renewed),
                        CancellationToken.None);
                    break;
                }

                default:
                {
                    var options = new MongoDbAsyncResponseTransportOptions { DeadLetterEnabled = deadLetterEnabled };
                    var subscriber = new MongoDbSubscriberOptions { MaxDeliveryAttempts = 0 };
                    subscriber.UseAckAfterEnqueue(1, 64, Drain);
                    if (report is not null)
                        subscriber.OnBackgroundFailure = context => rig.ReportAsync(context.Attempt, report);
                    var dispatcher = new MongoDbMessageDispatcher((_, _) => rig.HandleOneAsync(), options, subscriber, rig.Log, MongoDbSubscriberRole.Worker);
                    rig._dispatcher = dispatcher;
                    rig._handle = number => dispatcher.HandleAsync(
                        new MongoDbTransportDelivery(
                            Guid.NewGuid(), "worker", "{}", headers, number, Settled, Released, (_, _, token) => rig.CopyAsync(number, token), Renewed),
                        CancellationToken.None);
                    break;
                }
            }

            return rig;
        }

        private Task HandleOneAsync()
        {
            Interlocked.Increment(ref _handlerRuns);
            _handlerRunning.TrySetResult();
            return _handlerReleased.Task;
        }

        private ValueTask<bool> CopyAsync(int number, CancellationToken cancellationToken)
        {
            _records.Enqueue($"copy {number}");
            return _copy(cancellationToken);
        }

        private ValueTask ReportAsync(int number, Func<ValueTask> report)
        {
            _records.Enqueue($"report {number}");
            return report();
        }

        private static ValueTask Settled() => ValueTask.CompletedTask;

        private static ValueTask Released(TimeSpan delay) => ValueTask.CompletedTask;

        private static ValueTask<bool> Renewed(CancellationToken cancellationToken) => ValueTask.FromResult(true);
    }
}

/// <summary>
/// The stop with an <c>OnBackgroundFailure</c> that works on the thread it is called on, instead of
/// handing back a task. A class of its own, so that it runs beside the one above: every fact here waits
/// out a real drain.
/// </summary>
public sealed class Round68DbTransportStopTests
{
    /// <summary>
    /// A callback that blocks for good (a synchronous call that is never answered). The reports were made
    /// on the stop's own path, where no time limit applies before the callback has handed back its task,
    /// so the stop never ended. Now they are made apart from it: every copy is still written first, the
    /// stop ends, and the reports behind the blocked one follow as soon as it returns. With
    /// <paramref name="workersFaulted"/> the stop comes to the reports the other way, through the entries
    /// that faulted workers left. Red before: the stop does not return.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task EarlyAckStop_WithAReportThatBlocksItsThread_Ends_AndTheOthersFollow(Provider provider, bool workersFaulted)
    {
        using var answered = new ManualResetEventSlim();
        var rig = Rig.Build(provider, report: () =>
        {
            answered.Wait();
            return ValueTask.CompletedTask;
        });
        try
        {
            await rig.QueueBehindABusyWorkerAsync(3);
            if (workersFaulted)
                rig.FaultTheWorker();

            await rig.StopAsync();

            Assert.Equal(["copy 2", "copy 3", "copy 4", "report 2"], rig.Records);
        }
        finally
        {
            answered.Set();
            rig.ReleaseHandler();
        }

        Assert.Equal(["copy 2", "copy 3", "copy 4", "report 2", "report 3", "report 4"], await rig.WaitForRecordsAsync(6));
    }

    /// <summary>
    /// A callback that is only slow, but synchronous: the stop took as long as all fifty together, twelve
    /// seconds against a reserve of half a second. And making them apart from the stop must not cost a
    /// thread for each, so they are still made one at a time, in order. Red before: all fifty had been
    /// made by the time the stop returned.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task EarlyAckStop_WithManySlowSynchronousReports_EndsBeforeTheyDo_AndTheyTakeOneThread(Provider provider)
    {
        const int entries = 50;
        using var hurry = new ManualResetEventSlim();
        var inside = 0;
        var overlapped = false;
        var rig = Rig.Build(provider, report: () =>
        {
            if (Interlocked.Increment(ref inside) > 1)
                Volatile.Write(ref overlapped, true);
            hurry.Wait(TimeSpan.FromMilliseconds(250));
            Interlocked.Decrement(ref inside);
            return ValueTask.CompletedTask;
        });
        string[] copies = [.. Enumerable.Range(2, entries).Select(static number => $"copy {number}")];
        string[] reports = [.. Enumerable.Range(2, entries).Select(static number => $"report {number}")];
        try
        {
            await rig.QueueBehindABusyWorkerAsync(entries);

            await rig.StopAsync();

            var records = rig.Records;
            Assert.InRange(records.Length, entries, 2 * entries - 1);
            Assert.Equal(copies, records[..entries]);
        }
        finally
        {
            hurry.Set();
            rig.ReleaseHandler();
        }

        var everything = await rig.WaitForRecordsAsync(2 * entries);
        Assert.Equal(reports, everything[entries..]);
        Assert.False(Volatile.Read(ref overlapped));
    }
}
