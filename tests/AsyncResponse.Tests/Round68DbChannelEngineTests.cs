using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson;
using MongoDB.Driver;
using Moq;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

public sealed partial class DbChannelSharedCoverageTests
{
    /// <summary>
    /// Round 68, the engine the PostgreSQL, SQL Server and MongoDB channels share: a stop with a
    /// delivery claim in flight, store calls that never answer, a burst of wakes, what restarts a
    /// scan, a registration that races disposal, a driver that reports a cancelled command as a
    /// failure, a store that is away for as long as the ingress retries, exceptions that cannot be
    /// read, and a wait that ends with its recovery registration kept. Nested only to reach the
    /// shared harness.
    /// </summary>
    public sealed class Round68DbChannelEngineTests
    {
        private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        // ---------------------------------------------------------------- stopping mid-claim

        /// <summary>
        /// The channel stops while the store is applying a delivery claim. Before: the claim ran on
        /// the channel's token, the driver reported the applied claim as cancelled, and disposal
        /// cancelled the waiter of a response whose publisher had been told "delivered".
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.SqlServer)]
        public async Task Stop_WithADeliveryClaimInFlight_StillDeliversTheResponse(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var claiming = NewSignal();
            var applied = NewSignal();
            ServeOneResponse(fixture, startedAt, async token =>
            {
                claiming.TrySetResult();
                await applied.Task.WaitAsync(token);
                return true;
            });

            harness.Invoke("EnsureListenerStarted");
            // Registered before the claim starts, so it runs after whatever the stop does to the claim.
            var stopped = NewSignal();
            using var stopping = harness.ListenerCancellation!.Token.Register(() => stopped.TrySetResult());
            harness.Invoke("SignalDispatcher", "corr");
            await claiming.Task.WaitAsync(HangGuard);

            var disposal = harness.Channel.DisposeAsync().AsTask();
            await stopped.Task.WaitAsync(HangGuard);
            applied.TrySetResult();

            Assert.Equal("live", (await completion.Task.WaitAsync(HangGuard)).Message);
            await disposal.WaitAsync(HangGuard);
        }

        /// <summary>
        /// The claim was sent, and its reply is lost once the stop has begun, so nobody knows whether
        /// the server applied it. Before: the waiter ended cancelled, which reads as "nothing was
        /// delivered", and a durable flow went back to waiting for a response that may already be
        /// consumed.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task Stop_WithADeliveryClaimThatFails_FaultsItsWaiterAsIndeterminate(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var (sibling, siblingCompletion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", sibling);
            var claiming = NewSignal();
            var stopping = NewSignal();
            var response = ServeOneResponse(fixture, startedAt, async _ =>
            {
                claiming.TrySetResult();
                await stopping.Task;
                throw new IOException("the connection broke before the reply"); // The scripted servers drop it.
            });
            // This one has had the response already, so the claim is not made for it.
            Assert.True((bool)sibling.GetType().GetMethod("MarkSeen")!.Invoke(sibling, [response])!);

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "corr");
            await claiming.Task.WaitAsync(HangGuard);
            var disposal = harness.Channel.DisposeAsync().AsTask(); // The stop has begun when this returns.
            stopping.TrySetResult();

            await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => completion.Task.WaitAsync(HangGuard));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => siblingCompletion.Task.WaitAsync(HangGuard));
            await disposal.WaitAsync(HangGuard);
            Assert.Contains(harness.Logger.Messages, message => message.Contains("failed while the channel was stopping", StringComparison.Ordinal));
        }

        /// <summary>
        /// The claim has not gone out when the channel stops: it is still waiting for its connection
        /// (on MongoDB, for the sequence number it draws first), which the server then refuses or
        /// never grants. Nothing was taken, so the waiter ends like any other at a stop and its
        /// registration stays. Before: it was reported as indeterminate too, and a durable flow gave
        /// up a request whose answer recovery still had. (No row for a PostgreSQL server that never
        /// answers: once connected, Npgsql waits for it until its own connect timeout.)
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, true)]
        [InlineData(Provider.MongoDb, false)]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, true)]
        [InlineData(Provider.SqlServer, false)]
        public async Task Stop_WithADeliveryClaimNotSentYet_CancelsItsWaiter_AndKeepsTheRegistration(Provider provider, bool refused)
        {
            // Every store call opens a connection of its own, and waits ten minutes for it.
            await using var fixture = GapFixture.Create(provider, LongPoll, connectionOptions: ";Pooling=false;Timeout=600");
            var harness = fixture.Harness;
            harness.SetOption("SubscriberHeartbeatInterval", TimeSpan.FromHours(1)); // It would open some too.
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var sent = 0;
            ServeOneResponse(fixture, startedAt, _ =>
            {
                Interlocked.Increment(ref sent);
                return Task.FromResult(true);
            });
            var claiming = NewSignal();
            var refusal = NewSignal();
            RefuseConnectionsOnceRead(fixture, async token =>
            {
                claiming.TrySetResult();
                await (refused ? refusal.Task : refusal.Task.WaitAsync(token));
            });

            harness.Invoke("EnsureListenerStarted");
            if (provider == Provider.PostgreSql)
                await UntilAsync(() => fixture.Store!.Ran("other") > 0); // Its LISTEN has a connection by now.
            harness.Invoke("SignalDispatcher", "corr");
            await claiming.Task.WaitAsync(HangGuard);
            var disposal = harness.Channel.DisposeAsync().AsTask(); // The stop has begun when this returns.
            if (refused)
                refusal.TrySetResult();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.Task.WaitAsync(HangGuard));
            refusal.TrySetResult(); // For the subscriber delete, which needs a connection as well.
            await disposal.WaitAsync(HangGuard);
            Assert.Equal(0, sent);
            VerifyRegistrationDeletes(harness, Times.Never());
        }

        // ---------------------------------------------------------------- store calls that never answer

        /// <summary>
        /// Before: a heartbeat round that hung held the loop for as long as the driver did (for good
        /// on MongoDB), past the expiry of the subscriber rows it was to renew.
        /// </summary>
        [Fact]
        public async Task Heartbeat_ARoundThatHangs_IsCutOffAndRetried()
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.AddWaiters("corr");
            ShortenHeartbeatLimit(harness);
            var rounds = 0;
            var retried = NewSignal();
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (IEnumerable<WriteModel<MongoChannelSubscriberDocument>> _, BulkWriteOptions _, CancellationToken token) =>
                {
                    if (Interlocked.Increment(ref rounds) == 1)
                        await Task.Delay(Timeout.InfiniteTimeSpan, token);
                    retried.TrySetResult();
                    return null!;
                });

            harness.Invoke("EnsureListenerStarted");
            await retried.Task.WaitAsync(HangGuard);

            Assert.Contains(harness.Logger.Messages, message => message.Contains("subscriber heartbeat failed", StringComparison.Ordinal));
        }

        /// <summary>
        /// A call that needs half as long again as its limit. Before: the limit never grew, so every
        /// round was cut at the same place, and the rows lapsed although the database was only slow.
        /// </summary>
        [Fact]
        public async Task Heartbeat_ACallThatNeedsLongerThanItsLimit_GetsThroughOnALaterRound()
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.AddWaiters("corr");
            ShortenHeartbeatLimit(harness);
            var renewed = NewSignal();
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (IEnumerable<WriteModel<MongoChannelSubscriberDocument>> _, BulkWriteOptions _, CancellationToken token) =>
                {
                    await Task.Delay(TimeSpan.FromSeconds(1.5), token);
                    renewed.TrySetResult();
                    return null!;
                });

            harness.Invoke("EnsureListenerStarted");
            await renewed.Task.WaitAsync(HangGuard);
        }

        /// <summary>
        /// Before: one call renewed every row of the process under one limit, so a round grew with
        /// the number of waiters until that limit cut it.
        /// </summary>
        [Fact]
        public async Task Heartbeat_RenewsAtMostAThousandRowsPerCall_EachCallUnderItsOwnLimit()
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.AddWaiters(Enumerable.Range(0, 2500).Select(i => $"corr-{i}").ToArray());
            var calls = new ConcurrentQueue<(int Rows, CancellationToken Token)>();
            var wholeRound = NewSignal();
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((IEnumerable<WriteModel<MongoChannelSubscriberDocument>> writes, BulkWriteOptions _, CancellationToken token) =>
                {
                    calls.Enqueue((writes.Count(), token));
                    if (calls.Count >= 3)
                        wholeRound.TrySetResult();
                    return Task.FromResult<BulkWriteResult<MongoChannelSubscriberDocument>>(null!);
                });

            harness.Invoke("EnsureListenerStarted");
            await wholeRound.Task.WaitAsync(HangGuard);

            var round = calls.Take(3).ToList();
            Assert.Equal(new[] { 1000, 1000, 500 }, round.Select(call => call.Rows));
            Assert.Equal(3, round.Select(call => call.Token).Distinct().Count());
        }

        /// <summary>
        /// On the default interval and timeout, then on a timeout too short to divide. Before: a
        /// third of the difference between the two, whatever had happened.
        /// </summary>
        [Theory]
        [InlineData(10d, 30d, 0, 20d, 10d)] // A round that starts on time.
        [InlineData(10d, 30d, 0, 2d, 10d)] // A late call of a long round has the plain limit too.
        [InlineData(10d, 30d, 1, 25d, 20d)] // Doubled after a call ran into it,
        [InlineData(10d, 30d, 1, 9.5d, 8.5d)] // within what the rows have left, less a second,
        [InlineData(10d, 30d, 1, 1.5d, 20d)] // unless that is nothing useful any more,
        [InlineData(10d, 30d, 2, -5d, 30d)] // and never longer than a row lives.
        [InlineData(0.5d, 2d, 0, 1.5d, 1d)]
        [InlineData(0.5d, 2d, 1, 0.5d, 2d)]
        public void HeartbeatCallLimit_DoublesAfterALapse_WithinTheTimeTheRowsHaveLeft(double interval, double timeout, int lapsedRounds, double rowsLeft, double expected)
        {
            var limit = (TimeSpan)typeof(MongoDbAsyncResponseChannel).BaseType!
                .GetMethod("HeartbeatCallLimit", BindingFlags.Static | BindingFlags.NonPublic)!
                .Invoke(null, [TimeSpan.FromSeconds(interval), TimeSpan.FromSeconds(timeout), lapsedRounds, TimeSpan.FromSeconds(rowsLeft)])!;

            Assert.Equal(TimeSpan.FromSeconds(expected), limit);
        }

        /// <summary>
        /// Before: the delete of one waiter dropped mid-round, run inside the heartbeat loop, held
        /// the next round of every live waiter for as long as it hung.
        /// </summary>
        [Fact]
        public async Task Heartbeat_ACompensatingDeleteThatHangs_DoesNotHoldTheNextRound()
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.AddWaiters("corr-live");
            var dropped = harness.Subscription("corr-dropped").Instance;
            harness.AddSubscription("corr-dropped", dropped);
            ShortenHeartbeatLimit(harness);
            var rounds = 0;
            var nextRound = NewSignal();
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    if (Interlocked.Increment(ref rounds) == 1)
                        SetField(dropped, "_dropped", true);
                    else
                        nextRound.TrySetResult();
                    return Task.FromResult<BulkWriteResult<MongoChannelSubscriberDocument>>(null!);
                });
            harness.MongoSubscribers
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(), It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<MongoChannelSubscriberDocument> _, CancellationToken token) =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                    return null!;
                });

            harness.Invoke("EnsureListenerStarted");
            await nextRound.Task.WaitAsync(HangGuard);

            Assert.Contains(harness.Logger.Messages, message => message.Contains("for correlationId corr-dropped after its heartbeat-round drop", StringComparison.Ordinal));
        }

        /// <summary>
        /// One loop reads for every waiter of the process. Before: a read that never answered held it
        /// for the driver's command timeout (for good on MongoDB), and nothing was delivered meanwhile.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, false)]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.SqlServer, true)]
        public async Task DispatchPass_AReadThatNeverAnswers_IsAbandoned(Provider provider, bool envelopeRead)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            // Half of it is the read limit: the one second this test waits.
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            var startedAt = ScriptedRelationalStore.Now();
            harness.AddSubscription("corr", harness.Subscription("corr", startedAt).Instance);
            var answered = NewSignal();
            if (envelopeRead)
            {
                // Acknowledged after the waiter started: its page row comes without the envelope.
                fixture.Store!.Rows.Add(new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt, startedAt.AddSeconds(1), 1));
                fixture.Store.LoadById = async (_, _) =>
                {
                    await answered.Task;
                    return [];
                };
            }
            else
            {
                OnPageRead(fixture, () => answered.Task);
            }

            try
            {
                var failure = await Assert.ThrowsAsync<TimeoutException>(() => PassOverAsync(harness, "corr").WaitAsync(HangGuard));
                // The guard lapses with a TimeoutException too.
                Assert.Contains("dispatch read for correlationId corr did not answer", failure.Message, StringComparison.Ordinal);
                Assert.Equal(1, LapsedReads(harness, "corr"));
            }
            finally
            {
                answered.TrySetResult();
            }

            // Once a pass is answered, the id's reads are back on the plain limit. A page read goes on without
            // the loop, and passes that find it still under way leave it to it.
            using var guard = new CancellationTokenSource(HangGuard);
            while (LapsedReads(harness, "corr") != 0)
            {
                await Task.Delay(5, guard.Token);
                await PassOverAsync(harness, "corr").WaitAsync(HangGuard);
            }
        }

        /// <summary>
        /// Half the confirmation budget, doubled for each read of the id that lapsed; and the
        /// drivers' own limit where that half is too short to judge a read by. Before: no limit.
        /// </summary>
        [Theory]
        [InlineData(5d, 0, 2.5d)]
        [InlineData(5d, 1, 5d)]
        [InlineData(5d, 4, 40d)]
        [InlineData(5d, 100, 40d)]
        [InlineData(2d, 0, 1d)]
        [InlineData(1d, 0, 30d)]
        [InlineData(1d, 3, 30d)]
        public void DispatchReadLimit_IsHalfTheConfirmationBudget_DoubledPerLapsedRead(double confirmationSeconds, int lapsedReads, double expectedSeconds)
            => Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), ReadLimit(TimeSpan.FromSeconds(confirmationSeconds), lapsedReads));

        /// <summary>The confirmation budget is bounded only as a stored lifetime, far past what a timer accepts.</summary>
        [Fact]
        public void DispatchReadLimit_StaysWithinWhatATimerAccepts()
            => Assert.Equal(AsyncResponseChannelOptions.MaxTimerBackedTimeout, ReadLimit(TimeSpan.FromDays(3650), 4));

        // ---------------------------------------------------------------- a burst of wakes

        /// <summary>
        /// Every read waits until a whole wave is in flight. Before: the ids a burst of wakes named
        /// were read one after another, so the first read waited for good, and on a busy database
        /// the last ids were reached after their publishers had given up on live delivery.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task TargetedPass_DispatchesItsCorrelationIdsConcurrently(Provider provider)
        {
            const int width = 8;
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var ids = Enumerable.Range(0, 2 * width).Select(i => $"corr-{i}").ToArray();
            harness.AddWaiters(ids);
            var arrived = 0;
            var wholeWave = NewSignal();
            OnPageRead(fixture, () =>
            {
                if (Interlocked.Increment(ref arrived) >= width)
                    wholeWave.TrySetResult();
                return wholeWave.Task;
            });

            try
            {
                await PassOverAsync(harness, ids).WaitAsync(HangGuard);
            }
            finally
            {
                wholeWave.TrySetResult();
            }

            Assert.Equal(2 * width, Volatile.Read(ref arrived));
        }

        // ---------------------------------------------------------------- what restarts a scan

        /// <summary>
        /// Before: any change of the id's waiters restarted its scan, so each fan-out waiter that
        /// finished made the remaining ones read the whole retained history again.
        /// </summary>
        [Fact]
        public async Task DispatchSweep_AWaiterThatLeaves_DoesNotRestartTheScanOfItsSiblings()
        {
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var harness = Harness.Create(Provider.MongoDb, false, LongPoll, timeProvider: clock);
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromHours(1));
            var started = clock.GetUtcNow();
            var rows = Enumerable.Range(1, 5).Select(i => HistoryRow(started, i)).ToList();
            var delivered = 0;
            var staying = harness.Subscription("corr", started).Instance;
            harness.SetProcessHook(staying, () => { Interlocked.Increment(ref delivered); return Task.CompletedTask; });
            harness.AddSubscription("corr", staying);
            var leaving = harness.Subscription("corr", started).Instance;
            harness.SetProcessHook(leaving, () => Task.CompletedTask);
            harness.AddSubscription("corr", leaving);
            var reads = new List<int>();
            ServeHistory(harness, rows, reads);
            await SweepAndDrainAsync(harness);
            Assert.Equal(5, delivered);

            harness.Invoke("RemoveSubscription", "corr", SubscriptionId(leaving));
            reads.Clear();
            await SweepAndDrainAsync(harness);
            Assert.Equal(1, reads.Sum()); // The last tick, not the five rows of the history.

            rows.Add(HistoryRow(started, 6));
            await SweepAndDrainAsync(harness);
            Assert.Equal(6, delivered);
        }

        /// <summary>
        /// Before: a delivery whose claim failed sent the scan back to the start of the retained
        /// history, and it forgot which rows were already waiting in the executor and queued them
        /// again.
        /// </summary>
        [Fact]
        public async Task DispatchSweep_AFailedClaim_RewindsToItsOwnRow_AndQueuesNothingTwice()
        {
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var harness = Harness.Create(Provider.MongoDb, false, LongPoll, timeProvider: clock);
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromHours(1));
            var started = clock.GetUtcNow();
            var rows = Enumerable.Range(1, 5).Select(i => HistoryRow(started, i)).ToList();
            var delivered = 0;
            var held = NewSignal();
            var release = NewSignal();
            var waiter = harness.Subscription("corr", started).Instance;
            harness.SetProcessHook(waiter, () =>
            {
                if (Interlocked.Increment(ref delivered) != 6)
                    return Task.CompletedTask;
                held.TrySetResult();
                return release.Task;
            });
            harness.AddSubscription("corr", waiter);
            var reads = new List<int>();
            ServeHistory(harness, rows, reads);
            await SweepAndDrainAsync(harness);
            Assert.Equal(5, delivered);

            // Row 6's claim fails, row 7 is held inside its waiter, and row 8 waits behind it.
            var claims = 0;
            harness.MongoMessages!
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => Interlocked.Increment(ref claims) == 1
                    ? Task.FromException<MongoChannelMessageDocument>(new IOException("claim unavailable"))
                    : Task.FromResult(rows[0]));
            rows.AddRange(Enumerable.Range(6, 3).Select(i => HistoryRow(started, i)));
            try
            {
                await PassOverAsync(harness, "corr");
                await held.Task.WaitAsync(HangGuard);

                reads.Clear();
                await PassOverAsync(harness, "corr");

                Assert.Equal(3, reads.Sum()); // Rows 6 to 8, not all eight.
                Assert.Equal(2, harness.PendingDispatches("corr")); // Row 8 once, and row 6 again.
            }
            finally
            {
                release.TrySetResult();
            }

            await DrainAsync(harness, "corr");
            Assert.Equal(8, delivered);
        }

        // ---------------------------------------------------------------- SQL Server reconciliation

        /// <summary>
        /// SQL Server has no push wake, so its reconciliation is held to half the confirmation
        /// budget. Before: the configured interval alone decided, and its default is the whole budget.
        /// </summary>
        [Theory]
        [InlineData(Provider.SqlServer, 250, 5000, 2500)]
        [InlineData(Provider.SqlServer, 250, 1000, 1000)]
        [InlineData(Provider.SqlServer, 3000, 5000, 5000)]
        [InlineData(Provider.PostgreSql, 250, 5000, 5000)]
        [InlineData(Provider.MongoDb, 250, 5000, 5000)]
        public async Task ReconciliationInterval_IsCappedAtHalfTheConfirmationBudget_WithoutAPushWake(Provider provider, int pollMs, int configuredMs, int expectedMs)
        {
            await using var harness = Harness.Create(provider, failing: true, TimeSpan.FromMilliseconds(pollMs));
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromMilliseconds(50));
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromMilliseconds(configuredMs));

            var effective = (TimeSpan)harness.Channel.GetType()
                .GetMethod("CurrentReconciliationInterval", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(harness.Channel, null)!;

            Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), effective);
        }

        /// <summary>
        /// A response that commits ten seconds behind the cursor, where the two-second lookback does
        /// not reach, three seconds after the last reconciliation. Before: it was left for five
        /// seconds, by which time its publisher had claimed it for recovery under the live waiter.
        /// </summary>
        [Fact]
        public async Task SqlServer_ACommitSlowerThanTheLookback_IsFoundWithinTheConfirmationBudget()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, TimeSpan.FromMilliseconds(250));
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromMilliseconds(50));
            var startedAt = ScriptedRelationalStore.Now();
            var delivered = 0;
            var waiter = harness.Subscription("corr", startedAt).Instance;
            harness.SetProcessHook(waiter, () => { Interlocked.Increment(ref delivered); return Task.CompletedTask; });
            harness.AddSubscription("corr", waiter);
            fixture.Store!.Rows.Add(new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt.AddSeconds(10)));
            await SweepAndDrainAsync(harness);
            Assert.Equal(1, delivered);

            fixture.Store.Rows.Add(new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt));
            var scan = ScanOf(harness, "corr");
            scan.GetType().GetField("ReconciledAt")!.SetValue(scan, Stopwatch.GetTimestamp() - 3 * Stopwatch.Frequency);
            await SweepAndDrainAsync(harness);

            Assert.Equal(2, delivered);
        }

        // ---------------------------------------------------------------- a registration that races disposal

        /// <summary>
        /// Disposal finds a waiter whose registration is just completing and cleans it up first,
        /// keeping its recovery registration as it does for every waiter. Before: that registration
        /// stayed although its caller got ObjectDisposedException and never sent the request, so the
        /// watchdog reported it as stuck until it expired.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task CreateWaiter_RacingDisposal_DeletesItsRegistration_EvenWhenDisposalCleansItUpFirst(Provider provider)
        {
            // Virtual: the deadline disposal puts on its subscriber deletes never lapses here.
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var fixture = GapFixture.Create(provider, LongPoll, timeProvider: clock);
            var harness = fixture.Harness;
            var saving = NewSignal();
            var saved = NewSignal();
            harness.RecoveryState
                .Setup(store => store.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    saving.TrySetResult();
                    return saved.Task;
                });
            var cleanedUp = NewSignal();
            fixture.Store!.SubscriberWrite = operation =>
            {
                if (operation == "delete-subscriber")
                    cleanedUp.TrySetResult();
                return Task.CompletedTask;
            };

            var creation = ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");
            await saving.Task.WaitAsync(HangGuard);
            var loopsEnded = NewSignal();
            harness.SetChannelField("_heartbeatTask", loopsEnded.Task);
            var delivery = await OccupyExecutorAsync(harness, "corr");
            var disposal = harness.Channel.DisposeAsync().AsTask(); // Disposed already, and waiting for its loops.
            try
            {
                // The registration completes on the disposed channel and drains, on the default budget…
                saved.TrySetResult();
                await UntilAsync(() => harness.PendingDispatches("corr") == 1);

                // …while disposal, whose own budget lapses at once, gets to clean the waiter up first.
                harness.SetOption("DisposalDrainTimeout", TimeSpan.FromMilliseconds(1));
                loopsEnded.TrySetResult();
                await cleanedUp.Task.WaitAsync(HangGuard);
                VerifyRegistrationDeletes(harness, Times.Never());
            }
            finally
            {
                saved.TrySetResult();
                loopsEnded.TrySetResult();
                delivery.TrySetResult();
            }

            await Assert.ThrowsAsync<ObjectDisposedException>(() => creation.WaitAsync(HangGuard));
            await disposal.WaitAsync(HangGuard);
            VerifyRegistrationDeletes(harness, Times.Once());
        }

        // ---------------------------------------------------------------- cancelled commands

        /// <summary>
        /// Before: SqlClient's SqlException for a cancelled command left the publish methods as a
        /// failed publish, logged at Error, for a caller that had only cancelled.
        /// </summary>
        [Theory]
        [InlineData("response")]
        [InlineData("raw response")]
        [InlineData("exception")]
        public async Task Publish_CancelledWhileAQueryRuns_ReportsCancellation_NotAFailedPublish(string published)
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            var counting = NewSignal();
            var never = NewSignal();
            fixture.Store!.Count = async _ =>
            {
                counting.TrySetResult();
                await never.Task;
                return 0L;
            };
            using var caller = new CancellationTokenSource();

            var publish = published switch
            {
                "response" => ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr", caller.Token),
                "raw response" => ((IRawAsyncResponsePublisher)harness.Channel).SetRawResponseJson("""{"Status":2}""", "corr", caller.Token),
                _ => ((IAsyncResponsePublisher)harness.Channel).SetException(new InvalidOperationException("the job failed"), "corr", caller.Token)
            };
            await counting.Task.WaitAsync(HangGuard);
            await caller.CancelAsync();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish.WaitAsync(HangGuard));
            Assert.DoesNotContain(harness.Logger.Messages, message => message.Contains("Failed to publish", StringComparison.Ordinal));
        }

        /// <summary>
        /// Before: for the same reason, every stop that found a sweep or a heartbeat running on SQL
        /// Server logged it as failed.
        /// </summary>
        [Theory]
        [InlineData("load")]
        [InlineData("heartbeat")]
        public async Task Stop_WithAQueryRunning_IsNotLoggedAsAFailure(string operation)
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            harness.AddWaiters("corr");
            // Out of the way: only the stop is to end the heartbeat round.
            harness.SetOption("SubscriberHeartbeatTimeout", TimeSpan.FromMinutes(30));
            var running = NewSignal();
            var never = NewSignal();
            fixture.Store!.Load = async _ =>
            {
                if (operation == "load")
                {
                    running.TrySetResult();
                    await never.Task;
                }

                return [];
            };
            fixture.Store.SubscriberWrite = async written =>
            {
                if (written == operation)
                {
                    running.TrySetResult();
                    await never.Task;
                }
            };

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "corr");
            await running.Task.WaitAsync(HangGuard);
            await harness.Channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

            Assert.DoesNotContain(harness.Logger.Messages, message => message.Contains("dispatch loop failed", StringComparison.Ordinal));
            Assert.DoesNotContain(harness.Logger.Messages, message => message.Contains("heartbeat failed", StringComparison.Ordinal));
        }

        /// <summary>
        /// Every package's copy of the prune. Before: the driver's exception for a delete its caller
        /// had cancelled was logged as a failed prune, a warning on every such stop.
        /// </summary>
        [Theory]
        [MemberData(nameof(OpportunisticPruneTests.AnchorTypes), MemberType = typeof(OpportunisticPruneTests))]
        public async Task Prune_CutShortByItsCaller_IsNotAFailure_WhateverTheDriverThrows(Type anchor)
        {
            var logger = new CollectingLogger();
            using var caller = new CancellationTokenSource();
            Func<CancellationToken, Task<int>> batch = _ =>
            {
                caller.Cancel();
                return Task.FromException<int>(new InvalidOperationException("Operation cancelled by user."));
            };

            await (Task)anchor.Assembly
                .GetType("AsyncResponse.Internal.OpportunisticPrune", throwOnError: true)!
                .GetMethod("DrainQuietlyAsync", BindingFlags.Public | BindingFlags.Static)!
                .Invoke(null, [batch, logger, "test prune", caller.Token, null])!;

            Assert.Contains("was cancelled", Assert.Single(logger.Messages), StringComparison.Ordinal);
        }

        // ---------------------------------------------------------------- a store that is away

        /// <summary>
        /// The store is away for exactly as long as the ingress retries. Before: the ingress then
        /// published the driver's error as the response's failure, into the store that had just come
        /// back, and acknowledged the delivery: a response that succeeded ended as a database error.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, "count", 0)]
        [InlineData(Provider.MongoDb, "insert", 0)]
        [InlineData(Provider.PostgreSql, "count", 0)]
        [InlineData(Provider.PostgreSql, "lookup", 0)]
        [InlineData(Provider.PostgreSql, "insert", 0)]
        [InlineData(Provider.PostgreSql, "recovery-claim", 4)] // Stored by each attempt, then unconfirmed.
        [InlineData(Provider.SqlServer, "count", 0)]
        [InlineData(Provider.SqlServer, "lookup", 0)]
        [InlineData(Provider.SqlServer, "insert", 0)]
        [InlineData(Provider.SqlServer, "recovery-claim", 4)]
        public async Task Ingress_WhenTheStoreIsAwayForAsLongAsItRetries_LeavesTheResponseToTheTransport(Provider provider, string failing, int responsesStored)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var stored = ArrangePublish(fixture, failing, transient: true);

            var failure = await Assert.ThrowsAnyAsync<Exception>(() => DeliverThroughIngressAsync(fixture.Harness));

            // Still the driver's own exception, for whoever publishes directly.
            Assert.IsType(
                provider switch
                {
                    Provider.MongoDb => typeof(TimeoutException),
                    Provider.PostgreSql => typeof(Npgsql.PostgresException),
                    _ => typeof(Microsoft.Data.SqlClient.SqlException)
                },
                failure);
            Assert.Equal(responsesStored, stored().Count);
            Assert.All(stored(), envelope => Assert.Contains("\"Success\":true", envelope, StringComparison.Ordinal));
        }

        /// <summary>A response the store refuses for good can never arrive, so the waiter is still told, as before.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task Ingress_WhenTheStoreRefusesTheResponseForGood_StillFailsTheWaiter(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var stored = ArrangePublish(fixture, "insert", transient: false);

            await DeliverThroughIngressAsync(fixture.Harness);

            Assert.Contains("\"Success\":false", Assert.Single(stored()), StringComparison.Ordinal);
        }

        /// <summary>
        /// A resume callback runs inside the publish and may fail with the very type the store's
        /// outage has. That stays the callback's failure and is not marked as the channel's.
        /// </summary>
        [Fact]
        public async Task Publish_ARecoveryCallbackThatFailsLikeTheStoreWould_IsNotMarkedAsAnOutage()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            var callbacksOwn = new TimeoutException("the callback's own dependency timed out");
            await using var services = new ServiceCollection()
                .AddSingleton<IFailingRecovery>(new FailingRecovery(callbacksOwn))
                .BuildServiceProvider();
            harness.SetChannelField(
                "_lostSubscriberDispatcher",
                new LostSubscriberCallbackDispatcher(services.GetRequiredService<IServiceScopeFactory>(), new AsyncResponseContextPropagation([]), NullLogger.Instance));
            harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(
                [
                    new RecoveryState
                    {
                        CorrelationId = "corr",
                        RegistrationId = Guid.NewGuid(),
                        RegisteredAtUtc = DateTime.UtcNow,
                        PayloadTypeFullName = typeof(OperationResult).FullName,
                        ResumeCallback = new ReflectionCallDto
                        {
                            ServiceInterfaceFullName = typeof(IFailingRecovery).FullName!,
                            MethodName = nameof(IFailingRecovery.ResumeAsync),
                            Params = []
                        }
                    }
                ]);

            var failure = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(
                () => ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr"));

            Assert.Same(callbacksOwn, failure.InnerException);
            Assert.False(ChannelOutage.IsMarked(callbacksOwn));
            Assert.False(ChannelOutage.IsMarked(failure));
        }

        public interface IFailingRecovery
        {
            Task ResumeAsync();
        }

        private sealed class FailingRecovery(Exception failure) : IFailingRecovery
        {
            public Task ResumeAsync() => Task.FromException(failure);
        }

        /// <summary>
        /// Arranges a publish that finds one waiter, in another process (none for "lookup"). The first
        /// four calls of the store operation <paramref name="failing"/>, one per attempt the ingress
        /// makes, fail; then the store is back. Returns the envelopes stored so far.
        /// </summary>
        private static Func<IReadOnlyList<string>> ArrangePublish(GapFixture fixture, string failing, bool transient)
        {
            var harness = fixture.Harness;
            harness.SetOption("PublishMaxAttempts", 1); // The store's own retries, kept out of the count.
            var calls = 0;
            bool Fails(string operation) => operation == failing && Interlocked.Increment(ref calls) <= 4;

            if (fixture.Store is { } store)
            {
                Exception Refusal() => new ScriptedRelationalStore.Fault(transient, "scripted refusal");
                store.Count = _ => Fails("count") ? throw Refusal() : Task.FromResult(failing == "lookup" ? 0L : 1L);
                store.Insert = (_, _) => Fails("insert") ? throw Refusal() : Task.FromResult<DateTimeOffset?>(ScriptedRelationalStore.Now());
                store.ClaimForRecovery = _ => Fails("recovery-claim") ? throw Refusal() : Task.FromResult(true);
                store.RecoveryStates = () => Fails("lookup") ? throw Refusal() : Task.FromResult<IReadOnlyList<string>>([]);

                // The harness's registrations are a mock: hand the lookup to the provider's own store.
                IRecoveryStateStore registrations = store.Provider == Provider.PostgreSql
                    ? new PostgreSqlRecoveryStateStore(harness.PostgreSqlStore, NullLogger<PostgreSqlRecoveryStateStore>.Instance)
                    : new SqlServerRecoveryStateStore((SqlServerChannelSql)harness.ChannelField("_store")!, NullLogger<SqlServerRecoveryStateStore>.Instance);
                harness.RecoveryState
                    .Setup(mock => mock.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                    .Returns((string correlationId, CancellationToken token) => registrations.GetAllAsync(correlationId, token));
                return () => store.StoredEnvelopes;
            }

            var stored = new ConcurrentQueue<string>();
            Exception MongoRefusal() => transient ? new TimeoutException("server selection timed out") : new MongoException("not authorized");
            harness.MongoSubscribers!
                .Setup(collection => collection.CountDocumentsAsync(
                    It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(),
                    It.IsAny<CountOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => Fails("count") ? Task.FromException<long>(MongoRefusal()) : Task.FromResult(1L));
            harness.MongoMessages!
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.Is<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(options => options != null && options.IsUpsert),
                    It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    if (Fails("insert"))
                        return Task.FromException<MongoChannelMessageDocument>(MongoRefusal());
                    stored.Enqueue("an envelope");
                    return Task.FromResult(Stored(Guid.NewGuid(), "corr", DateTimeOffset.UtcNow));
                });
            return () => stored.ToArray();
        }

        /// <summary>Delivers a response through the ingress, whose retry delays pass on a clock of their own.</summary>
        private static async Task DeliverThroughIngressAsync(Harness harness)
        {
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var services = new ServiceCollection().BuildServiceProvider();
            var ingress = new AsyncResponseIngress(
                (IRawAsyncResponsePublisher)harness.Channel,
                (IAsyncResponsePublisher)harness.Channel,
                new WorkerJobExecutor(services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
                new AsyncResponseContextPropagation([]),
                NullLogger<AsyncResponseIngress>.Instance,
                _timeProvider: clock);

            var delivery = ingress.HandleResponseMessageAsync("""{"Status":2}""", "corr");
            using var guard = new CancellationTokenSource(HangGuard);
            while (!delivery.IsCompleted)
            {
                guard.Token.ThrowIfCancellationRequested();
                if (clock.NextTimerDueAt is not null)
                    clock.Advance(TimeSpan.FromSeconds(2));
                else
                    await Task.Delay(5, guard.Token);
            }

            await delivery;
        }

        // ---------------------------------------------------------------- failures that cannot be read

        /// <summary>
        /// Before: a getter that throws escaped SetException and the waiter was never told, and a
        /// null message reached it as an unknown error.
        /// </summary>
        [Theory]
        [InlineData("throwing message", nameof(ThrowingMessageFailure))]
        [InlineData("null message", nameof(NullMessageFailure))]
        [InlineData("throwing stack trace", "the job failed")]
        public async Task SetException_WithAnExceptionThatCannotBeRead_StillFailsTheWaiter(string unreadable, string expected)
        {
            Exception failure = unreadable switch
            {
                "throwing message" => new ThrowingMessageFailure(),
                "null message" => new NullMessageFailure(),
                _ => new ThrowingStackTraceFailure("the job failed")
            };
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(50));
            await using var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");

            await ((IAsyncResponsePublisher)harness.Channel).SetException(failure, "corr").WaitAsync(HangGuard);

            var received = await Assert.ThrowsAsync<Exception>(() => waiter.ResponseTask.WaitAsync(HangGuard));
            Assert.Equal(expected, received.Message);
        }

        private sealed class NullMessageFailure : Exception
        {
            public override string Message => null!;
        }

        private sealed class ThrowingStackTraceFailure(string message) : Exception(message)
        {
            public override string? StackTrace => throw new InvalidOperationException("stack trace getter");
        }

        // ---------------------------------------------------------------- ending a wait, recovery kept

        /// <summary>Before: the waiters had only the dispose that deletes the registration.</summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task EndingAWaitWithRecoveryKept_LeavesTheRegistration_AndNoLaterDisposeDeletesIt(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");

            await EndAsync(waiter, keepingRecovery: true).WaitAsync(HangGuard);

            Assert.True(waiter.ResponseTask.IsCanceled);
            Assert.Empty(harness.Subscriptions);
            await EndAsync(waiter, keepingRecovery: true).WaitAsync(HangGuard);
            await EndAsync(waiter, keepingRecovery: false).WaitAsync(HangGuard);
            VerifyRegistrationDeletes(harness, Times.Never());
        }

        /// <summary>A response the drain still lets through settles the wait, so nothing is left to recover.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task EndingAWaitWithRecoveryKept_DeletesTheRegistration_WhenTheDrainStillDeliversTheResponse(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var verdict = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var waiter = await WaiterHoldingAResponseAsync(fixture, verdict.Task);

            var ending = EndAsync(waiter, keepingRecovery: true);
            await UntilAsync(() => harness.PendingDispatches("corr") == 1); // The drain, behind the delivery.
            Assert.False(ending.IsCompleted);
            verdict.TrySetResult(true);
            await ending.WaitAsync(HangGuard);

            Assert.Equal("live", (await waiter.ResponseTask).Message);
            VerifyRegistrationDeletes(harness, Times.Once());
        }

        /// <summary>
        /// A response that reaches the ending waiter behind its drain is what the registration was
        /// kept for: claimed here, it would be acknowledged and then dropped.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task EndingAWaitWithRecoveryKept_LeavesAResponseQueuedBehindIt_Unclaimed(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var verdict = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var waiter = await WaiterHoldingAResponseAsync(fixture, verdict.Task);
            var ending = EndAsync(waiter, keepingRecovery: true);
            await UntilAsync(() => harness.PendingDispatches("corr") == 1);

            fixture.Store!.Rows.Add(new(Guid.NewGuid(), "corr", LiveEnvelope, fixture.Store.Rows[0].CreatedAtUtc.AddMilliseconds(5)));
            harness.Invoke("SignalDispatcher", "corr");
            await UntilAsync(() => harness.PendingDispatches("corr") == 2);
            verdict.TrySetResult(false); // The held one was a progress message: it ends nothing.
            await ending.WaitAsync(HangGuard);
            await harness.Channel.DisposeAsync().AsTask().WaitAsync(HangGuard); // Runs out the executor.

            Assert.True(waiter.ResponseTask.IsCanceled);
            Assert.Equal(1, fixture.Store.Ran("claim"));
            VerifyRegistrationDeletes(harness, Times.Never());
        }

        /// <summary>
        /// A durable flow reads <c>ResponseTask</c> as soon as its dispose returns, so the task is
        /// terminal before the cleanup first waits for anything. A second dispose joins that cleanup.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ADispose_FindsTheResponseTaskTerminal_WhileTheCleanupStillRuns(bool keepingRecovery)
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");
            var deleting = NewSignal();
            var deleted = NewSignal();
            fixture.Store!.SubscriberWrite = async operation =>
            {
                if (operation == "delete-subscriber")
                {
                    deleting.TrySetResult();
                    await deleted.Task;
                }
            };

            var first = EndAsync(waiter, keepingRecovery);
            await deleting.Task.WaitAsync(HangGuard);
            Assert.True(waiter.ResponseTask.IsCompleted);
            var second = EndAsync(waiter, !keepingRecovery);
            Assert.False(second.IsCompleted);

            deleted.TrySetResult();
            await Task.WhenAll(first, second).WaitAsync(HangGuard);
            VerifyRegistrationDeletes(harness, keepingRecovery ? Times.Never() : Times.Once());
        }

        // ---------------------------------------------------------------- helpers

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Waits for a state nothing signals; a state that never comes fails the test.</summary>
        private static async Task UntilAsync(Func<bool> reached)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while (!reached())
                await Task.Delay(5, guard.Token);
        }

        /// <summary>One targeted pass, as a wake for each of the ids starts it.</summary>
        private static Task PassOverAsync(Harness harness, params string[] correlationIds)
            => harness.InvokeAsync("DispatchPendingMessagesAsync", new HashSet<string>(correlationIds, StringComparer.Ordinal), CancellationToken.None);

        /// <summary>Half of it is under a second, which is then what a heartbeat call may take.</summary>
        private static void ShortenHeartbeatLimit(Harness harness)
            => harness.SetOption("SubscriberHeartbeatTimeout", TimeSpan.FromSeconds(2));

        private static Task EndAsync(IAsyncResponseWaiter<OperationResult> waiter, bool keepingRecovery)
            => keepingRecovery
                ? Assert.IsAssignableFrom<IRecoveryRetainingWaiter>(waiter).DisposeKeepingRecoveryAsync().AsTask()
                : waiter.DisposeAsync().AsTask();

        private static void VerifyRegistrationDeletes(Harness harness, Times times)
            => harness.RecoveryState.Verify(store => store.TryDeleteAsync("corr", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

        /// <summary>
        /// A waiter for "corr" whose Until predicate is holding the response the store already had
        /// for it, until <paramref name="verdict"/> says whether that one ends the wait.
        /// </summary>
        private static async Task<IAsyncResponseWaiter<OperationResult>> WaiterHoldingAResponseAsync(GapFixture fixture, Task<bool> verdict)
        {
            var startedAt = ScriptedRelationalStore.Now();
            fixture.Store!.SubscriptionStart = () => Task.FromResult((startedAt, 1L));
            fixture.Store.Rows.Add(new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt));
            var held = NewSignal();
            var waiter = await ((IAsyncResponseSubscriber)fixture.Harness.Channel).CreateResponseWaiter<OperationResult>("corr", async _ =>
            {
                held.TrySetResult();
                return await verdict;
            });
            await held.Task.WaitAsync(HangGuard);
            return waiter;
        }

        /// <summary>
        /// The store holds one response for "corr", and each delivery claim runs <paramref name="claim"/>
        /// with the token its store call was given. (A relational driver turns the token into a cancel
        /// request, which the scripted server answers itself, so the claim sees none there.) Returns
        /// the response's message id.
        /// </summary>
        private static Guid ServeOneResponse(GapFixture fixture, DateTimeOffset createdAt, Func<CancellationToken, Task<bool>> claim)
        {
            var id = Guid.NewGuid();
            if (fixture.Store is { } store)
            {
                store.Rows.Add(new(id, "corr", LiveEnvelope, createdAt));
                store.ClaimForDelivery = _ => claim(CancellationToken.None);
                return id;
            }

            var pending = Stored(id, "corr", createdAt);
            pending.EnvelopeJson = LiveEnvelope;
            var messages = fixture.Harness.MongoMessages!;
            messages
                .Setup(collection => collection.FindAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => Task.FromResult(Cursor(new List<MongoChannelMessageDocument> { pending })));
            messages
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<MongoChannelMessageDocument> _, UpdateDefinition<MongoChannelMessageDocument> _, FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> _, CancellationToken token) =>
                    await claim(token) ? pending : null!);
            return id;
        }

        /// <summary>
        /// Every connection opened once the response has been read is refused when
        /// <paramref name="waited"/> is over; the delivery claim's is the first. On MongoDB, where a
        /// claim draws a sequence number before anything else, that draw fails instead, and
        /// <paramref name="waited"/> runs with the token its store call was given.
        /// </summary>
        private static void RefuseConnectionsOnceRead(GapFixture fixture, Func<CancellationToken, Task> waited)
        {
            if (fixture.Store is { } store)
            {
                var read = NewSignal();
                store.Load = _ =>
                {
                    read.TrySetResult();
                    return Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>([.. store.Rows]);
                };
                store.Admit = async () =>
                {
                    if (!read.Task.IsCompleted)
                        return true;

                    await waited(CancellationToken.None);
                    return false;
                };
                return;
            }

            var counters = new Mock<IMongoCollection<BsonDocument>>();
            counters
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns<FilterDefinition<BsonDocument>, UpdateDefinition<BsonDocument>, FindOneAndUpdateOptions<BsonDocument, BsonDocument>, CancellationToken>(async (_, _, _, token) =>
                {
                    await waited(token);
                    throw new TimeoutException("no server could be selected");
                });
            SetField(fixture.Harness.ChannelField("_store")!, "_counters", counters.Object);
        }

        /// <summary>Every page read waits for <paramref name="answered"/> and then finds nothing.</summary>
        private static void OnPageRead(GapFixture fixture, Func<Task> answered)
        {
            if (fixture.Store is { } store)
            {
                store.Load = async _ =>
                {
                    await answered();
                    return [];
                };
                return;
            }

            fixture.Harness.MongoMessages!
                .Setup(collection => collection.FindAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await answered();
                    return Cursor(new List<MongoChannelMessageDocument>());
                });
        }

        private static TimeSpan ReadLimit(TimeSpan confirmationTimeout, int lapsedReads)
            => (TimeSpan)typeof(MongoDbAsyncResponseChannel).BaseType!
                .GetMethod("DispatchReadLimit", BindingFlags.Static | BindingFlags.NonPublic)!
                .Invoke(null, [confirmationTimeout, lapsedReads])!;

        private static int LapsedReads(Harness harness, string correlationId)
        {
            var scan = ScanOf(harness, correlationId);
            return (int)scan.GetType().GetField("LapsedReads")!.GetValue(scan)!;
        }

        /// <summary>The correlation id's dispatch scan (its cursor state), which exists once a pass has visited it.</summary>
        private static object ScanOf(Harness harness, string correlationId)
        {
            var table = harness.ChannelField("_dispatchScans")!;
            var arguments = new object?[] { harness.Subscriptions[correlationId]!, null };
            Assert.True((bool)table.GetType().GetMethod("TryGetValue")!.Invoke(table, arguments)!, $"No dispatch scan for {correlationId} yet.");
            return arguments[1]!;
        }
    }
}
