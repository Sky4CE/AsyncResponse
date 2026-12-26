using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Moq;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

public sealed partial class DbChannelSharedCoverageTests
{
    /// <summary>
    /// The engine that the PostgreSQL, SQL Server and MongoDB channels share: the order of a wait's responses when a
    /// delivery claim fails, what a standstill of the database leaves behind, what many idle waits cost, and the
    /// registrations of waits that ended while the database was away. Nested only to reach the shared harness.
    /// </summary>
    public sealed partial class Round71DbChannelEngineTests
    {
        private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        // ---------------------------------------------------------------- order behind a claim that fails

        /// <summary>
        /// Three responses of one wait are in the table, and the claim of the first one fails, once or twice. The other
        /// two wait for it: otherwise the last one would end the wait, and the first would never be delivered.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, 0)] // Control.
        [InlineData(Provider.PostgreSql, 1)]
        [InlineData(Provider.PostgreSql, 2)]
        [InlineData(Provider.SqlServer, 1)]
        public async Task AClaimThatFails_HoldsBackTheLaterResponsesOfItsWait(Provider provider, int failingClaims)
        {
            await using var fixture = GapFixture.Create(provider, pollInterval: TimeSpan.FromMilliseconds(50));
            var table = new ResponseTable(fixture.Store!) { FailingClaims = failingClaims };
            await using var waiter = await CollectingWaiter.StartAsync(fixture.Harness);

            table.Add((OperationStatus.Running, "part 1"), (OperationStatus.Running, "part 2"), (OperationStatus.Completed, "done"));
            await waiter.Response.WaitAsync(HangGuard);

            Assert.Equal(["part 1", "part 2", "done"], waiter.Seen);
        }

        /// <summary>
        /// The claim of a response from another process has failed, and the last response is published in the waiter's
        /// own process, which hands it out without a look at the table. It waits for the first one all the same.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AResponsePublishedInTheWaitersOwnProcess_DoesNotOvertakeOneWhoseClaimHasFailed(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            var table = new ResponseTable(fixture.Store!) { FailingClaims = 1 };
            await using var waiter = await CollectingWaiter.StartAsync(harness);
            table.Add((OperationStatus.Running, "part 1"));
            harness.Invoke("SignalDispatcher", "corr");
            await harness.Logger.WaitForAsync("response dispatch failed for correlationId corr");

            await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);
            await waiter.Response.WaitAsync(HangGuard);

            Assert.Equal(["part 1", "done"], waiter.Seen);
        }

        /// <summary>
        /// The pass that reads the row again comes while the two behind it still stand in line: they have not run
        /// between the failure and that pass. They step aside, and all three are handed out anew, in order.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ResponsesThatStandInLine_StepAside_WhenTheRowInFrontIsReadAgain(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new ResponseTable(fixture.Store!) { FailingClaims = 1 };
            var waiter = harness.Subscription("corr", ScriptedRelationalStore.Now()).Instance;
            harness.SetProcessHook(waiter, () => Task.CompletedTask);
            harness.AddSubscription("corr", waiter);
            var passed = 0;
            harness.Logger.OnMessage = message =>
            {
                // On the executor's own thread, in the moment the failure is reported.
                if (message.Contains("response dispatch failed for correlationId corr", StringComparison.Ordinal) && Interlocked.Exchange(ref passed, 1) == 0)
                    PassOverAsync(harness, "corr").GetAwaiter().GetResult();
            };

            table.Add((OperationStatus.Running, "part 1"), (OperationStatus.Running, "part 2"), (OperationStatus.Completed, "done"));
            await PassOverAsync(harness, "corr");
            await UntilAsync(() => table.Taken.Count == 3);

            Assert.Equal(1, passed);
            Assert.Equal(["part 1", "part 2", "done"], table.Taken);
        }

        /// <summary>
        /// The line of a busy waiter was full, and a response had to stay in the table. When there is room again, one that is
        /// published in the waiter's own process does not take it.
        /// </summary>
        [Fact]
        public async Task AResponsePublishedInTheWaitersOwnProcess_DoesNotOvertakeThoseTheFullLineHasLeftInTheTable()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            var table = new ResponseTable(fixture.Store!);
            harness.AddSubscription("corr", GoesOn(harness, ScriptedRelationalStore.Now(), []));
            var line = await OccupyExecutorAsync(harness, "corr");
            FillTheLine(harness, "corr");
            table.Add((OperationStatus.Running, "part 1"));
            await PassOverAsync(harness, "corr");
            line.TrySetResult();
            await DrainAsync(harness, "corr");

            var last = await PublishedInItsOwnProcessAsync(fixture, "corr");
            Assert.Empty(table.Taken);
            await PassesUntilAsync(harness, "corr", () => PassOverAsync(harness, "corr"), () => last.IsCompleted);

            await last;
            Assert.Equal(["part 1", "done"], table.Taken);
        }

        /// <summary>
        /// The same when a response of the waiter's own process is the one that finds the line full. No pass has been made
        /// since, and the next one, for which there is a place again, leaves itself to the passes as well.
        /// </summary>
        [Fact]
        public async Task AResponseThatHasFoundTheLineFull_IsNotOvertakenByTheNextOne()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            var table = new ResponseTable(fixture.Store!);
            var waiter = harness.Subscription("corr", ScriptedRelationalStore.Now()).Instance;
            harness.SetProcessHook(waiter, () => Task.CompletedTask);
            harness.AddSubscription("corr", waiter);
            var line = await OccupyExecutorAsync(harness, "corr");
            FillTheLine(harness, "corr");

            var first = await StoredAsync(OperationStatus.Running, "part 1");
            line.TrySetResult();
            await DrainAsync(harness, "corr");
            var last = await StoredAsync(OperationStatus.Completed, "done");
            await DrainAsync(harness, "corr");
            Assert.Empty(table.Taken);

            await PassOverAsync(harness, "corr");
            await Task.WhenAll(first, last).WaitAsync(HangGuard);
            Assert.Equal(["part 1", "done"], table.Taken);

            // A publish that waits for its confirmation, so it is past the attempt to hand the response out by itself.
            async Task<Task> StoredAsync(OperationStatus status, string message)
            {
                var publish = PublishAsync(harness, status, message);
                var polls = fixture.Store!.Ran("is-acknowledged");
                await UntilAsync(() => fixture.Store.Ran("is-acknowledged") >= polls + 2);
                return publish;
            }
        }

        /// <summary>Every claim of one id fails. The others get their responses, and so does that id once a claim gets through.</summary>
        [Fact]
        public async Task AnIdWhoseClaimsKeepFailing_HoldsUpNobodyElse()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, pollInterval: TimeSpan.FromMilliseconds(20));
            var harness = fixture.Harness;
            var table = new ResponseTable(fixture.Store!) { FailingClaims = int.MaxValue, FailingId = "failing" };
            await using var failing = await CollectingWaiter.StartAsync(harness, correlationId: "failing");
            table.Add("failing", (OperationStatus.Running, "part 1"), (OperationStatus.Completed, "done"));
            await UntilAsync(() => table.FailedClaims >= 3);

            await using var other = await CollectingWaiter.StartAsync(harness, correlationId: "other");
            table.Add("other", (OperationStatus.Completed, "done"));
            await other.Response.WaitAsync(HangGuard);
            Assert.Empty(failing.Seen);

            table.FailingClaims = 0;
            await failing.Response.WaitAsync(HangGuard);
            Assert.Equal(["part 1", "done"], failing.Seen);
        }

        /// <summary>
        /// One failed claim is no news. A claim that has been failing for half a minute keeps its wait from all later
        /// responses, and nothing else says so: that is one warning.
        /// </summary>
        [Fact]
        public async Task AClaimThatKeepsFailing_IsReported()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, pollInterval: TimeSpan.FromMilliseconds(20));
            var harness = fixture.Harness;
            var table = new ResponseTable(fixture.Store!) { FailingClaims = int.MaxValue, FailingId = "corr" };
            await using var waiter = await CollectingWaiter.StartAsync(harness);
            table.Add("corr", (OperationStatus.Running, "part 1"), (OperationStatus.Completed, "done"));
            await UntilAsync(() => table.FailedClaims >= 3);
            Assert.DoesNotContain(harness.Logger.Messages, IsTheWarning);

            SetScanField(harness, "corr", "_failingSince", Stopwatch.GetTimestamp() - 31 * Stopwatch.Frequency);
            var failed = table.FailedClaims;
            await UntilAsync(() => table.FailedClaims >= failed + 3);

            Assert.Single(harness.Logger.Messages, IsTheWarning);
            Assert.Empty(waiter.Seen);

            static bool IsTheWarning(string message) => message.Contains("holds back the later ones of that wait", StringComparison.Ordinal);
        }

        // ---------------------------------------------------------------- a standstill that another call saw the end of

        /// <summary>
        /// A process that only publishes. The database stands still for 25 seconds, and two of its publishes sit that out:
        /// one in its count, one in another call, which is answered a moment sooner. Nothing has failed, but the
        /// heartbeats of the live waiters elsewhere stood still as well, so the count's zero proves nothing yet.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, "insert")]
        [InlineData(Provider.SqlServer, "insert")]
        [InlineData(Provider.PostgreSql, "poll")]
        [InlineData(Provider.SqlServer, "poll")]
        public async Task ACountThatSatOutAStandstill_CountsLater_WhicheverCallWasAnsweredFirst(Provider provider, string answeredFirst)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration());
            var store = Watched(harness);
            var ends = NewSignal();
            var endsForTheCount = NewSignal();
            var otherHangs = NewSignal();
            var countHangs = NewSignal();
            fixture.Store!.Count = async id =>
            {
                if (id == "live")
                    return 1;
                if (countHangs.TrySetResult())
                    await endsForTheCount.Task;
                return 0; // The live waiter elsewhere has not renewed its row yet.
            };
            fixture.Store.Insert = async (_, _) =>
            {
                if (answeredFirst == "insert" && otherHangs.TrySetResult())
                    await ends.Task;
                return ScriptedRelationalStore.Now();
            };
            fixture.Store.IsAcknowledged = async _ =>
            {
                if (answeredFirst == "poll" && otherHangs.TrySetResult())
                    await ends.Task;
                return true;
            };

            var other = PublishAsync(harness, OperationStatus.Completed, "done", "live");
            await otherHangs.Task.WaitAsync(HangGuard);
            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await countHangs.Task.WaitAsync(HangGuard);
            store.Passes(25);
            ends.TrySetResult();
            await other.WaitAsync(HangGuard);
            endsForTheCount.TrySetResult();

            await HeldAsync(store, publish);
            Assert.Equal(0, flow.Resumed);
            store.Passes(20);
            await publish.WaitAsync(HangGuard);
            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// The call that hung through the standstill hangs still, on a connection that died in it. The next publish gets
        /// a new connection, and with it the first answer since.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ACallThatStillHangs_TellsTheNextPublishOfTheStandstill(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration());
            var store = Watched(harness);
            var ends = NewSignal();
            var hangs = NewSignal();
            fixture.Store!.Count = id => Task.FromResult(id == "live" ? 1L : 0L);
            fixture.Store.IsAcknowledged = _ => Task.FromResult<bool?>(true);
            fixture.Store.Insert = async (_, _) =>
            {
                hangs.TrySetResult();
                await ends.Task;
                return ScriptedRelationalStore.Now();
            };
            var other = PublishAsync(harness, OperationStatus.Completed, "done", "live");
            await hangs.Task.WaitAsync(HangGuard);
            store.Passes(25);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            try
            {
                for (var second = 0; second < 20; second++)
                {
                    await HeldAsync(store, publish); // It counts again every second, and is answered: that is no second standstill.
                    Assert.Equal(0, flow.Resumed);
                    store.Passes(1);
                }

                await publish.WaitAsync(HangGuard);
                Assert.Equal(1, flow.Resumed);
            }
            finally
            {
                ends.TrySetResult();
            }

            await other.WaitAsync(HangGuard);
        }

        // ---------------------------------------------------------------- what idle waits cost

        /// <summary>
        /// Many waits for which nothing arrives, for ten seconds of a SQL Server channel's default poll interval. They are asked
        /// for together, also those that have had a response already and whose history is due. (Fewer of these on SQL Server: the
        /// envelope of each response takes a connection, and SqlClient opens only a few unpooled ones at once.)
        /// </summary>
        [Theory]
        [InlineData(Provider.SqlServer, 400, false)]
        [InlineData(Provider.SqlServer, 24, true)]
        [InlineData(Provider.PostgreSql, 400, true)]
        public async Task ManyIdleWaits_CostOneStatementPerSweep(Provider provider, int waits, bool withHistory)
        {
            const int sweeps = 40;
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromTicks(1));
            var startedAt = ScriptedRelationalStore.Now();
            var delivered = 0;
            for (var i = 0; i < waits; i++)
            {
                var waiter = harness.Subscription($"corr-{i}", startedAt).Instance;
                harness.SetProcessHook(waiter, () => { Interlocked.Increment(ref delivered); return Task.CompletedTask; });
                harness.AddSubscription($"corr-{i}", waiter);
                if (withHistory)
                    fixture.Store!.Rows.Add(new(Guid.NewGuid(), $"corr-{i}", LiveEnvelope, startedAt.AddMilliseconds(i)));
            }

            await SweepAsync(harness);
            await UntilAsync(() => Volatile.Read(ref delivered) == (withHistory ? waits : 0));
            for (var i = 0; i < waits; i++)
                CloseLookbackWindow(harness, $"corr-{i}");
            var before = fixture.Store!.Operations.Count;

            for (var i = 0; i < sweeps; i++)
                await SweepAsync(harness);

            var statements = fixture.Store.Operations.Count - before;
            Assert.True(statements < 50, $"{waits} idle waits cost {statements} statements in {sweeps} sweeps.");
            Assert.Equal(withHistory ? waits : 0, delivered);
        }

        /// <summary>One of many idle waits gets a response: that costs a query for its envelope and the claim, and nothing for the others.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AmongManyIdleWaits_TheOneWithANewResponse_GetsIt(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var waits = ManyWaits(fixture, 30);
            await SweepAsync(fixture.Harness);
            fixture.Store!.Rows.Add(new(Guid.NewGuid(), "corr-7", LiveEnvelope, waits.StartedAt));
            var before = fixture.Store.Operations.Count;

            await SweepAsync(fixture.Harness);
            await UntilAsync(() => waits.Delivered.Count == 1);

            Assert.Equal("corr-7", Assert.Single(waits.Delivered));
            Assert.Equal(["load-together", "load-by-id", "claim"], fixture.Store.Operations.Skip(before));
        }

        /// <summary>
        /// The query for all waits fails, or gets no answer. The same sweep asks for each wait by itself, so the response
        /// arrives all the same, and so do the sweeps of the next seconds when it was refused or silent.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, "fails")]
        [InlineData(Provider.SqlServer, "is refused")]
        [InlineData(Provider.PostgreSql, "is silent")]
        public async Task WhenTheQueryForAllWaitsDoesNotWork_EachIsAskedForByItself(Provider provider, string whatHappens)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            // Half of this is what a read may take, and thirty at once take their time on a slow machine. The silent one has to run into that
            // limit, so it gets the longest there is. The others get the driver's half minute, which a read has below two seconds.
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(whatHappens == "is silent" ? 5 : 1), pollInterval: TimeSpan.FromMilliseconds(50));
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromHours(1));
            var waits = ManyWaits(fixture, 30);
            var silent = NewSignal();
            fixture.Store!.LoadTogether = async _ =>
            {
                if (whatHappens == "is silent")
                    await silent.Task;
                throw new ScriptedRelationalStore.Fault(transient: whatHappens == "fails", "the query for all waits");
            };
            fixture.Store.Rows.Add(new(Guid.NewGuid(), "corr-7", LiveEnvelope, waits.StartedAt));

            try
            {
                await SweepAsync(harness).WaitAsync(HangGuard);
                await UntilAsync(() => waits.Delivered.Count == 1);
                var asked = fixture.Store.Ran("load-together");
                await SweepAsync(harness).WaitAsync(HangGuard);

                // Not tried again so soon, but for one that failed at once for want of the store.
                Assert.Equal(whatHappens == "fails" ? asked + 1 : asked, fixture.Store.Ran("load-together"));
                Assert.Equal(60, fixture.Store.Ran("load"));
                Assert.Contains(harness.Logger.Messages, message => message.Contains("could not ask for the responses of all its waits in one query", StringComparison.Ordinal));
            }
            finally
            {
                silent.TrySetResult();
            }
        }

        /// <summary>
        /// A response whose transaction committed long after its insert lies behind what its waiter has read, where only
        /// the look through the history finds it. The looks of all waits are part of the common query as well.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AResponseThatCommittedLate_IsFoundByTheCommonQuery(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            fixture.Harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromTicks(1));
            var waits = ManyWaits(fixture, 30);
            fixture.Store!.Rows.Add(new(Guid.NewGuid(), "corr-7", LiveEnvelope, waits.StartedAt.AddSeconds(30)));
            await SweepAsync(fixture.Harness);
            await UntilAsync(() => waits.Delivered.Count == 1);
            CloseLookbackWindow(fixture.Harness, "corr-7");
            var before = fixture.Store.Operations.Count;

            fixture.Store.Rows.Add(new(Guid.NewGuid(), "corr-7", LiveEnvelope, waits.StartedAt));
            await SweepAsync(fixture.Harness);
            await UntilAsync(() => waits.Delivered.Count == 2);

            Assert.Equal(["load-together", "load-by-id", "claim"], fixture.Store.Operations.Skip(before));
        }

        /// <summary>
        /// A wait with far more new responses than a page of the common query holds gets all of them, in order; so does
        /// one whose history has outgrown such a page, also what commits late in it.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, null)]
        [InlineData(Provider.SqlServer, null)]
        [InlineData(Provider.PostgreSql, 5)]
        public async Task AWaitWithMoreThanAPageOfResponses_GetsAllOfThem_InOrder(Provider provider, int? pageSize)
        {
            const int responses = 70;
            await using var fixture = GapFixture.Create(provider, LongPoll, pendingMessageBatchSize: pageSize);
            fixture.Harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromTicks(1));
            var waits = ManyWaits(fixture, 30);
            var claimed = new ConcurrentQueue<Guid>();
            fixture.Store!.ClaimForDelivery = id =>
            {
                claimed.Enqueue(id);
                return Task.FromResult(true);
            };
            var rows = Enumerable.Range(0, responses)
                .Select(i => new ScriptedRelationalStore.Row(Guid.NewGuid(), "corr-7", LiveEnvelope, waits.StartedAt.AddMilliseconds(2 * i)))
                .ToList();
            fixture.Store.Rows.AddRange(rows);

            for (var sweep = 0; sweep < 3; sweep++)
                await SweepAsync(fixture.Harness);
            await UntilAsync(() => waits.Delivered.Count == responses);
            Assert.Equal(rows.Select(row => row.Id), claimed);

            var late = new ScriptedRelationalStore.Row(Guid.NewGuid(), "corr-7", LiveEnvelope, waits.StartedAt.AddMilliseconds(2 * responses - 9));
            fixture.Store.Rows.Add(late);
            CloseLookbackWindow(fixture.Harness, "corr-7");
            for (var sweep = 0; sweep < 20; sweep++)
                await SweepAsync(fixture.Harness);
            await UntilAsync(() => waits.Delivered.Count == responses + 1);
            Assert.Equal(late.Id, claimed.Last());
        }

        /// <summary>
        /// MongoDB: the waits that have had no document share one condition, with the earliest of their instants; each of
        /// the others has its own. What comes back is sorted out here: each wait gets what is new for it, without envelopes.
        /// </summary>
        [Fact]
        public async Task MongoDb_TheQueryForManyWaits_AsksEachForWhatIsNew()
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            var store = (MongoDbChannelStore)harness.ChannelField("_store")!;
            var at = new DateTimeOffset(2026, 12, 24, 12, 0, 0, TimeSpan.Zero);
            var (low, high) = (new Guid("00000000-0000-0000-0000-000000000001"), new Guid("ff000000-0000-0000-0000-000000000000"));
            MongoChannelMessageDocument Document(string correlationId, int second, Guid? id = null) => new()
            {
                Id = id ?? Guid.NewGuid(), CorrelationId = correlationId, CreatedAtUtc = at.AddSeconds(second).UtcDateTime, ExpiresAtUtc = at.AddHours(1).UtcDateTime
            };
            BsonDocument? filter = null;
            harness.MongoMessages!
                .Setup(collection => collection.FindAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoChannelMessageDocument> asked, FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> _, CancellationToken _) =>
                {
                    filter = asked.Render(new RenderArgs<MongoChannelMessageDocument>(BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry));
                    return Task.FromResult(Cursor(new List<MongoChannelMessageDocument>
                    {
                        Document("new-2", 5), Document("read", 21, high), Document("read", 21, low), Document("new-1", 7), Document("read", 22), Document("new-2", 12)
                    }));
                });

            var pages = await store.LoadFirstPagesAsync(
                [("new-1", at, false), ("read", at.AddSeconds(20), true), ("new-2", at.AddSeconds(10), false), ("read", at, true)], pageSize: 2, CancellationToken.None);

            Assert.Equal(3, filter!["$or"].AsBsonArray.Count);
            Assert.All(filter["$or"].AsBsonArray, condition => Assert.Contains("expires_at", condition.ToString(), StringComparison.Ordinal));
            var together = filter["$or"][0].AsBsonDocument;
            Assert.Equal(["new-1", "new-2"], together["correlation_id"]["$in"].AsBsonArray.Select(id => id.AsString));
            Assert.Equal(at.UtcDateTime, together["created_at"]["$gt"].ToUniversalTime());
            Assert.Equal("read", filter["$or"][1]["correlation_id"].AsString);
            Assert.Equal(at.AddSeconds(20).UtcDateTime, filter["$or"][1]["created_at"]["$gt"].ToUniversalTime());
            Assert.Equal([7], pages[0]!.Select(message => (message.CreatedAtUtc - at).Seconds));
            Assert.Equal([low, high], pages[1]!.Select(message => message.Id)); // The server's order, and no more than a page.
            Assert.Equal([12], pages[2]!.Select(message => (message.CreatedAtUtc - at).Seconds));
            Assert.Equal(2, pages[3]!.Count);
            Assert.All(pages.SelectMany(page => page!), message => Assert.Null(message.EnvelopeJson));
        }

        /// <summary>MongoDB cannot limit what a query returns of each wait. An answer that is too large is not used, and each wait reads for itself.</summary>
        [Fact]
        public async Task MongoDb_AnAnswerThatIsTooLarge_IsNotUsed()
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            var at = DateTimeOffset.UtcNow;
            var row = new MongoChannelMessageDocument { Id = Guid.NewGuid(), CorrelationId = "corr", CreatedAtUtc = at.UtcDateTime, ExpiresAtUtc = at.UtcDateTime };
            harness.MongoMessages!
                .Setup(collection => collection.FindAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoChannelMessageDocument> _, FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> options, CancellationToken _) =>
                    Task.FromResult(Cursor(Enumerable.Repeat(row, options.Limit!.Value).ToList())));

            var pages = await ((MongoDbChannelStore)harness.ChannelField("_store")!).LoadFirstPagesAsync(
                [("corr", at.AddSeconds(-1), false), ("other", at, false)], pageSize: 64, CancellationToken.None);

            Assert.Equal([null, null], pages);
        }

        // ---------------------------------------------------------------- registrations of waits that are over

        /// <summary>
        /// The wait ends while the database is away, so its registration cannot be deleted. The channel deletes it later,
        /// without another call by the application, and a late response runs no callback of the wait that is over.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        [InlineData(Provider.MongoDb)]
        public async Task ARegistrationThatCouldNotBeDeleted_IsDeletedLater(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            var registrations = new Registrations(harness) { FailingDeletes = 2 };
            var waiter = await StartRecoverableAsync(harness);
            Assert.Equal(1, registrations.Count);

            await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);

            Assert.True(await ReachedAsync(() => registrations.Count == 0), "The registration of the wait that is over is still armed.");
            Assert.Equal(3, registrations.Deletes);
            if (fixture.Store is not null) // The mocks of a MongoDB publish add nothing to that.
                await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>The database is back when the host stops, but no repetition was due yet: the stop tries once more.</summary>
        [Fact]
        public async Task ARegistrationThatCouldNotBeDeleted_IsTriedOnceMore_WhenTheChannelStops()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            var registrations = new Registrations(harness) { FailingDeletes = int.MaxValue };
            var waiter = await StartRecoverableAsync(harness);
            await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);
            Assert.Equal(1, registrations.Count);

            registrations.FailingDeletes = 0;
            await harness.Channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

            Assert.Equal(0, registrations.Count);
        }

        /// <summary>
        /// Many waits have ended in one outage. A round over them is a few calls and not hundreds, because the first
        /// failure speaks for all; a registration that cannot be deleted for a reason of its own does not keep the others.
        /// </summary>
        [Theory]
        [InlineData(true, 0)]
        [InlineData(false, 1)]
        [InlineData(false, 20)]
        public async Task ARoundOverTheRegistrations_EndsWithTheFirstSignOfAnOutage(bool isAway, int refused)
        {
            await using var harness = Harness.Create(Provider.PostgreSql, failing: false, LongPoll);
            var refusedIds = Enumerable.Range(0, refused).Select(_ => Guid.NewGuid()).ToHashSet();
            var deletes = 0;
            harness.RecoveryState
                .Setup(states => states.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
                .Returns((string _, Guid id, CancellationToken _) =>
                {
                    Interlocked.Increment(ref deletes);
                    return isAway ? Task.FromException<bool>(new TimeoutException("the database is away"))
                        : refusedIds.Contains(id) ? Task.FromException<bool>(new InvalidOperationException("not this one"))
                        : Task.FromResult(true);
                });
            var owed = (OwedDeletes)harness.ChannelField("_owedDeletes")!;
            foreach (var id in refusedIds.Concat(Enumerable.Range(0, 300).Select(_ => Guid.NewGuid())))
                owed.Add("corr", id, TimeSpan.FromDays(7));

            // Twenty that are refused end the first rounds early, and then stand behind the others.
            for (var round = 0; round < (refused > 1 ? 4 : 1); round++)
                await harness.InvokeAsync("DeleteOwedAsync", owed.TakeAll(), CancellationToken.None).WaitAsync(HangGuard);

            if (isAway)
                Assert.InRange(deletes, 1, 15); // Eight at a time, and at most one more by each of the others.
            Assert.Equal(isAway ? 300 : refused, owed.Count);
            Assert.NotNull(owed.UntilDue);
        }

        /// <summary>
        /// The wait's subscriber row could not be written, so its registration was never sent. There is nothing to delete,
        /// and nobody has to wait for a second call to a database that is away.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AWaitThatCouldNotBegin_DeletesNoRegistration(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var registrations = new Registrations(harness);
            fixture.Store!.SubscriberWrite = _ => throw new ScriptedRelationalStore.Fault(transient: true, "the database is away");

            await Assert.ThrowsAnyAsync<Exception>(() => StartRecoverableAsync(harness));

            Assert.Equal(0, registrations.Deletes);
        }

        /// <summary>
        /// Only the application's own registration store is away. A flow whose wait cannot begin tries again and again, and each try
        /// leaves a registration that hardly ever exists. However many they are, the one of a wait that has really ended is deleted
        /// once the store is back.
        /// </summary>
        [Fact]
        public async Task TriesOfWaitsThatCannotBegin_DoNotPushOutWhatIsLeftOfARealOne()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            var registrations = new Registrations(harness) { FailingDeletes = int.MaxValue };
            var waiter = await StartRecoverableAsync(harness);
            await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);
            var owed = (OwedDeletes)harness.ChannelField("_owedDeletes")!;
            for (var i = 1; i < OwedDeletes.Capacity; i++)
                owed.Add("corr", Guid.NewGuid(), TimeSpan.FromDays(7));

            registrations.RefusesSaves = true;
            for (var attempt = 0; attempt < 3; attempt++)
                await Assert.ThrowsAsync<TimeoutException>(() => StartRecoverableAsync(harness).WaitAsync(HangGuard));

            registrations.FailingDeletes = 0;
            await UntilAsync(async () =>
            {
                await harness.InvokeAsync("DeleteOwedAsync", owed.TakeAll(), CancellationToken.None);
                return registrations.Count == 0;
            });
            Assert.DoesNotContain(harness.Logger.Levels, static line => line.Level == LogLevel.Warning && line.Message.Contains($"{OwedDeletes.Capacity}", StringComparison.Ordinal));
        }

        /// <summary>
        /// The channel stops while that store is away. It names the registrations that stay, and those of the tries are none: hardly any
        /// exists, so nobody is told to look for them.
        /// </summary>
        [Theory]
        [InlineData(0)]
        [InlineData(2)]
        public async Task AChannelThatStops_DoesNotReportWhatTheStoreMayNeverHaveHad(int stored)
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            var registrations = new Registrations(harness) { FailingDeletes = int.MaxValue };
            for (var wait = 0; wait < stored; wait++)
                await (await StartRecoverableAsync(harness)).DisposeAsync().AsTask().WaitAsync(HangGuard);
            registrations.RefusesSaves = true;
            for (var attempt = 0; attempt < 3; attempt++)
                await Assert.ThrowsAsync<TimeoutException>(() => StartRecoverableAsync(harness).WaitAsync(HangGuard));

            await harness.Channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

            var reports = harness.Logger.Messages.Where(static message => message.Contains("recovery registrations of waits that are over could not be deleted before", StringComparison.Ordinal)).ToList();
            Assert.Equal(stored > 0 ? 1 : 0, reports.Count);
            Assert.All(reports, report => Assert.StartsWith($"{stored} ", report, StringComparison.Ordinal));
        }

        /// <summary>
        /// Hundreds of waits can end in one outage, and each has a registration and a row that it cannot delete. So can waits end
        /// while a heartbeat round is under way, which then deletes the rows that it has written once more.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, true)]
        [InlineData(Provider.PostgreSql, false)]
        public async Task WaitsThatEnd_AreReportedOnceAMinute_WhileTheDatabaseIsAway(Provider provider, bool isAway)
        {
            const int waits = 5;
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = new Registrations(harness)
            {
                FailingDeletes = int.MaxValue,
                Failure = isAway ? new TimeoutException("the database is away") : new InvalidOperationException("no right to delete")
            };
            fixture.Store!.SubscriberWrite = operation => operation == "delete-subscriber"
                ? throw new ScriptedRelationalStore.Fault(isAway, isAway ? "the database is away" : "no right to delete")
                : Task.CompletedTask;
            for (var wait = 0; wait < waits; wait++)
            {
                var waiter = await StartRecoverableAsync(harness);
                await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);
            }

            var ended = Enumerable.Range(0, waits).Select(static _ => ("corr", Guid.NewGuid())).ToList();
            await harness.InvokeAsync("DeleteRegistrationsDroppedDuringHeartbeatAsync", ended, CancellationToken.None).WaitAsync(HangGuard);

            AssertReported(" recovery state for correlationId", lines: waits);
            AssertReported(" subscriber ", lines: 2 * waits);

            void AssertReported(string what, int lines)
            {
                var levels = harness.Logger.Levels
                    .Where(line => line.Message.StartsWith("Failed to delete ", StringComparison.Ordinal) && line.Message.Contains(what, StringComparison.Ordinal))
                    .Select(static line => line.Level)
                    .ToList();
                Assert.Equal(lines, levels.Count);
                Assert.Equal(isAway ? 1 : lines, levels.Count(static level => level == LogLevel.Error));
            }
        }

        // ---------------------------------------------------------------- a wait that cannot begin

        /// <summary>
        /// The database is away when a wait begins, whichever of its calls finds out. The failure says so, like that of a
        /// publish: a durable flow then waits for the channel instead of losing an attempt. A statement that the database
        /// refuses, for want of a right say, is no outage, and waiting is no use.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, "start")]
        [InlineData(Provider.PostgreSql, "subscriber")]
        [InlineData(Provider.PostgreSql, "registration")]
        [InlineData(Provider.SqlServer, "start")]
        [InlineData(Provider.SqlServer, "subscriber")]
        [InlineData(Provider.SqlServer, "registration")]
        [InlineData(Provider.MongoDb, "subscriber")]
        [InlineData(Provider.MongoDb, "registration")]
        public async Task AWaitThatCannotBegin_SaysWhetherTheDatabaseIsAway(Provider provider, string failing)
        {
            foreach (var isAway in new[] { false, true })
            {
                await using var fixture = GapFixture.Create(provider, LongPoll);
                BeginsToWaitUnless(fixture, failing, static () => true, isAway);

                var failure = await Assert.ThrowsAnyAsync<Exception>(() => StartRecoverableAsync(fixture.Harness).WaitAsync(HangGuard));

                Assert.True(ChannelOutage.IsMarked(failure) == isAway, isAway ? "An outage does not say that it is one." : "A refusal is taken for an outage.");
            }
        }

        /// <summary>
        /// A recovery callback begins a wait of its own, and the database is away for that. It has failed like any callback:
        /// for the publish that it runs in the channel is no further away than before.
        /// </summary>
        [Fact]
        public async Task ARecoveryCallbackThatCannotBeginAWait_LeavesThePublishUnmarked()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness) { Begins = () => StartRecoverableAsync(harness) };
            Registered(harness, Registration());
            BeginsToWaitUnless(fixture, "subscriber", static () => true, isAway: true);

            var failure = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard));

            Assert.True(ChannelOutage.IsMarked(failure.InnerException!));
            Assert.False(ChannelOutage.IsMarked(failure));
        }

        /// <summary>
        /// A durable flow comes to an awaited step while the database is away. Nothing has failed that is the flow's: the run
        /// waits for the database, asks its question then, and ends under the attempt that it began with.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, "subscriber")]
        [InlineData(Provider.SqlServer, "start")]
        [InlineData(Provider.SqlServer, "registration")]
        public async Task AFlowWhoseWaitCannotBeginInAnOutage_KeepsItsAttempt(Provider provider, string failing)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            _ = new ResponseTable(fixture.Store!);
            var (isAway, tries) = (true, 0);
            BeginsToWaitUnless(fixture, failing, () => Interlocked.Increment(ref tries) > 0 && Volatile.Read(ref isAway), isAway: true);
            var asked = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton(asked);
            services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<AskingFlow, DurableFlowContextTestSupport.ParkInput>();
            services.AddSingleton<IWorkerTransport>(new DurableFlowContextTestSupport.RecordingTransport());
            services.Replace(ServiceDescriptor.Singleton((IRecoverableAsyncResponseSubscriber)harness.Channel));
            await using var host = services.BuildServiceProvider();
            var ledgers = host.GetRequiredService<IFlowStateStore>();
            var ledger = DurableFlowContextTestSupport.State("flow");
            ledger.FlowTypeName = typeof(AskingFlow).FullName;
            Assert.True(await ledgers.TryCreateAsync("flow", ledger, TimeSpan.FromDays(1)));

            var run = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("flow");
            await UntilAsync(() => run.IsCompleted || Volatile.Read(ref tries) >= 3);
            Assert.False(run.IsCompleted, $"The outage has ended the attempt: {run.Exception?.InnerException?.Message}");
            Assert.False(asked.Task.IsCompleted);

            Volatile.Write(ref isAway, false);
            await PublishAsync(harness, OperationStatus.Completed, "yes", await asked.Task.WaitAsync(HangGuard)).WaitAsync(HangGuard);
            await run.WaitAsync(HangGuard);
            ledger = await ledgers.LoadAsync("flow");
            Assert.Equal((FlowRunStatus.Succeeded, 1), (ledger!.Status, ledger.Attempts));
        }

        /// <summary>Asks one question and waits for the answer.</summary>
        internal sealed class AskingFlow(TaskCompletionSource<string> asked) : IDurableFlow<DurableFlowContextTestSupport.ParkInput>
        {
            public Task ExecuteAsync(IDurableFlowContext flow, DurableFlowContextTestSupport.ParkInput input)
                => flow.AwaitStepAsync<OperationResult>("question", correlationId => { asked.TrySetResult(correlationId); return Task.CompletedTask; }, TimeSpan.FromMinutes(5));
        }

        /// <summary>
        /// Lets one of the calls with which a wait begins fail for as long as <paramref name="fails"/> says so: because the
        /// database is away, or because it refuses the statement.
        /// </summary>
        private static void BeginsToWaitUnless(GapFixture fixture, string failing, Func<bool> fails, bool isAway)
        {
            if (fixture.Store is { } store && failing != "registration")
            {
                void Answer()
                {
                    if (fails())
                        throw isAway ? new ScriptedRelationalStore.Fault(transient: true, "the database is away") : new ScriptedRelationalStore.Fault(transient: false, "permission denied");
                }

                if (failing == "start")
                    store.SubscriptionStart = () => { Answer(); return Task.FromResult((ScriptedRelationalStore.Now(), 1L)); };
                else
                    store.SubscriberWrite = _ => { Answer(); return Task.CompletedTask; };
                return;
            }

            Exception Failure() => isAway ? new TimeoutException("the database is away") : new MongoException("not authorized");
            if (failing == "registration")
            {
                fixture.Harness.RecoveryState
                    .Setup(states => states.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
                    .Returns(() => fails() ? Task.FromException(Failure()) : Task.CompletedTask);
                return;
            }

            fixture.Harness.MongoSubscribers!
                .Setup(collection => collection.UpdateOneAsync(
                    It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelSubscriberDocument>>(),
                    It.IsAny<UpdateOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => fails() ? Task.FromException<UpdateResult>(Failure()) : Task.FromResult<UpdateResult>(null!));
        }

        // ---------------------------------------------------------------- seen messages

        /// <summary>
        /// The publisher keeps its responses for an hour, and this host's own retention is over (as if the row had been
        /// seen longer ago than that). The row is read again with every look at the last tick, and is not handed out again.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        [InlineData(Provider.MongoDb)]
        public async Task AProgressMessageThatOutlivesThisHostsRetention_IsHandedOutOnce(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromHours(1));
            harness.SetOption("MessageRetention", TimeSpan.FromMinutes(-1)); // An entry is kept for a minute longer than that.
            var startedAt = ScriptedRelationalStore.Now();
            var delivered = 0;
            var waiter = harness.Subscription("corr", startedAt).Instance;
            harness.SetProcessHook(waiter, () => { Interlocked.Increment(ref delivered); return Task.CompletedTask; });
            harness.AddSubscription("corr", waiter);
            if (fixture.Store is { } store)
                store.Rows.Add(new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt, startedAt.AddSeconds(1), 7));
            else
                ServeHistory(harness, [HistoryRow(startedAt, 0)], []);

            for (var pass = 0; pass < 3; pass++)
                await SweepAndDrainAsync(harness);

            Assert.Equal(1, delivered);
        }

        // ---------------------------------------------------------------- the engine's own time limits

        /// <summary>
        /// Predicates may take half a minute, so the operator has raised <c>DeliveryConfirmationTimeout</c> to 40 seconds.
        /// A read on a dead connection keeps the loop for as long as ever, a few seconds, and not for twenty.
        /// </summary>
        [Fact]
        public async Task ALongConfirmationTimeout_DoesNotMakeOneSilentReadHoldUpTheOtherWaiters()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, pollInterval: TimeSpan.FromMilliseconds(250), fullSweepInterval: TimeSpan.FromSeconds(5));
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(40), pollInterval: TimeSpan.FromMilliseconds(50));
            var silent = NewSignal();
            var asked = NewSignal();
            var answer = new ScriptedRelationalStore.Row(Guid.NewGuid(), "other", LiveEnvelope, ScriptedRelationalStore.Now().AddSeconds(1));
            fixture.Store!.Load = async request =>
            {
                if (request.CorrelationId != "silent")
                    return request.AfterCreatedAtUtc is null ? [answer] : [];
                asked.TrySetResult();
                await silent.Task;
                return [];
            };

            try
            {
                await using var first = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("silent");
                await asked.Task.WaitAsync(HangGuard);
                await using var second = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("other");

                Assert.True(
                    await Task.WhenAny(second.ResponseTask, Task.Delay(TimeSpan.FromSeconds(15))) == second.ResponseTask,
                    "One silent read has kept the loop for more than 15 seconds.");
            }
            finally
            {
                silent.TrySetResult();
            }
        }

        /// <summary>What the default of five seconds gives is the most that the loop waits for one page, and a claim before it is made again.</summary>
        [Theory]
        [InlineData(5)]
        [InlineData(40)]
        [InlineData(300)]
        public void ALongConfirmationTimeout_LeavesTheEnginesOwnLimitsAlone(double confirmationSeconds)
        {
            foreach (var channel in Channels)
            {
                var limit = channel.BaseType!
                    .GetMethod("DispatchReadLimit", BindingFlags.Static | BindingFlags.NonPublic)!
                    .Invoke(null, [TimeSpan.FromSeconds(confirmationSeconds), 0]);

                Assert.Equal(TimeSpan.FromSeconds(2.5), limit);
            }
        }

        /// <summary>The same for the MongoDB store's own limit, of a poll for an acknowledgement.</summary>
        [Theory]
        [InlineData(1, 1d)]
        [InlineData(4, 2d)]
        [InlineData(5, 2.5d)]
        [InlineData(300, 2.5d)]
        public async Task ALongConfirmationTimeout_LeavesMongoDbsPollLimitAlone(int confirmationSeconds, double expectedSeconds)
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(confirmationSeconds), pollInterval: TimeSpan.FromMilliseconds(50));

            var limit = typeof(MongoDbChannelStore).GetProperty("AcknowledgementPollTimeLimit", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(harness.ChannelField("_store"));

            Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), limit);
        }

        // ---------------------------------------------------------------- MongoDB: a failed look at the registrations

        /// <summary>
        /// The look at the registrations fails once. A job that publishes its own response is not run again for that:
        /// the look is made again. MongoDB's store wraps what the driver threw, and that is what is judged.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)] // Control.
        [InlineData(Provider.MongoDb)]
        public async Task ALookAtTheRegistrationsThatFailsOnce_IsMadeAgain(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            var registration = Registration();
            var looks = 0;
            harness.RecoveryState
                .Setup(states => states.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(() => Interlocked.Increment(ref looks) == 1
                    ? Task.FromException<IReadOnlyList<RecoveryState>>(LookThatFailed(provider, new TimeoutException("A timeout occurred selecting a server")))
                    : Task.FromResult<IReadOnlyList<RecoveryState>>([registration]));

            await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);

            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// Such a look failed for 30 seconds, and nothing else that this process did ran into the outage. The next
        /// publish knows of it, and leaves a live waiter elsewhere the time to renew its row.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)] // Control.
        [InlineData(Provider.MongoDb)]
        public async Task ALookAtTheRegistrationsThatFailedThroughAnOutage_IsKnownToTheNextPublish(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            var store = Watched(harness);
            var registration = Registration();
            var away = true;
            harness.RecoveryState
                .Setup(states => states.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    if (!away)
                        return Task.FromResult<IReadOnlyList<RecoveryState>>([registration]);
                    store.Passes(30);
                    return Task.FromException<IReadOnlyList<RecoveryState>>(LookThatFailed(provider, new TimeoutException("A timeout occurred selecting a server")));
                });
            await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard));

            away = false;
            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            Assert.Equal(0, flow.Resumed);
            store.Passes(20);
            await publish.WaitAsync(HangGuard);
            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// A look that could not be confirmed by a majority in time is not made again: the same replica set would keep it
        /// waiting as long once more.
        /// </summary>
        [Fact]
        public async Task MongoDb_ALookThatNoMajorityConfirms_IsNotMadeAgain()
        {
            await using var fixture = GapFixture.Create(Provider.MongoDb, LongPoll);
            var harness = fixture.Harness;
            var looks = 0;
            harness.RecoveryState
                .Setup(states => states.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    Interlocked.Increment(ref looks);
                    return Task.FromException<IReadOnlyList<RecoveryState>>(LookThatFailed(Provider.MongoDb, MongoReplicationTimeouts.Command()));
                });

            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard));

            Assert.Equal(1, looks);
        }

        // ---------------------------------------------------------------- what an outage writes into the log

        /// <summary>
        /// The database is away for many passes of the dispatch loop. That is one warning, with one of the failures
        /// attached, and one line when the loop works again; what is between them is for Debug. So is what follows within
        /// the same minute, when the database comes and goes.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, 3)]
        [InlineData(Provider.SqlServer, 20)]
        public async Task AnOutageOfManyPasses_IsReportedOnce_AndSoIsItsEnd(Provider provider, int waits)
        {
            await using var fixture = GapFixture.Create(provider, pollInterval: TimeSpan.FromMilliseconds(15));
            var harness = fixture.Harness;
            var away = true;
            var (failed, answered) = (0, 0);
            void Answer()
            {
                if (Volatile.Read(ref away))
                {
                    Interlocked.Increment(ref failed);
                    throw new ScriptedRelationalStore.Fault(transient: true, "the database is away");
                }

                Interlocked.Increment(ref answered);
            }

            fixture.Store!.Load = _ =>
            {
                Answer();
                return Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>([]);
            };
            fixture.Store.LoadTogether = requests =>
            {
                Answer();
                return Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>[]>([.. requests.Select(_ => Array.Empty<ScriptedRelationalStore.Row>())]);
            };
            harness.AddWaiters([.. Enumerable.Range(0, waits).Select(i => $"corr-{i}")]);

            harness.Invoke("EnsureListenerStarted");
            await UntilAsync(() => Volatile.Read(ref failed) >= 20 * Math.Min(waits, 8));
            var warning = Assert.Single(harness.Logger.Entries, entry => IsTheWarning(entry.Message));
            Assert.InRange(warning.Exception is AggregateException several ? several.InnerExceptions.Count : 1, 0, 1);

            Volatile.Write(ref away, false);
            Assert.True(await ReachedAsync(() => harness.Logger.Messages.Any(IsTheEnd)), "Nothing says that the loop works again.");

            for (var i = 0; i < 5; i++)
            {
                var before = Volatile.Read(ref failed);
                Volatile.Write(ref away, true);
                await UntilAsync(() => Volatile.Read(ref failed) > before);
                before = Volatile.Read(ref answered);
                Volatile.Write(ref away, false);
                await UntilAsync(() => Volatile.Read(ref answered) > before + 3 * Math.Min(waits, 8)); // Whole sweeps, however they ask.
            }

            Assert.Single(harness.Logger.Messages, IsTheWarning);
            Assert.Single(harness.Logger.Messages, IsTheEnd);

            static bool IsTheWarning(string message) => message.Contains("response dispatch loop failed; retrying after poll delay", StringComparison.Ordinal);
            static bool IsTheEnd(string message) => message.Contains("response dispatch loop works again", StringComparison.Ordinal);
        }

        // ---------------------------------------------------------------- the sweep histogram

        /// <summary>
        /// The buckets OpenTelemetry would choose by itself begin at 5 and are meant for milliseconds: every sweep that is
        /// not a disaster would be in the first one. The instrument brings its own, around the 2.5 s of the warning.
        /// </summary>
        [Fact]
        public void TheSweepHistogram_AdvisesBucketsInSeconds()
        {
            foreach (var channel in Channels)
            {
                var histogram = (Histogram<double>)channel.BaseType!.GetField("FullSweepDuration", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;

                var boundaries = histogram.Advice?.HistogramBucketBoundaries;

                Assert.NotNull(boundaries);
                Assert.Equal((0.005, 10d), (boundaries[0], boundaries[^1]));
                Assert.Contains(2.5, boundaries);
                Assert.Equal(boundaries.Order(), boundaries);
            }
        }

        // ---------------------------------------------------------------- helpers

        /// <summary>Waits "corr-0", "corr-1", … that go on for good, and the ids of the ones that something was delivered to.</summary>
        private static (DateTimeOffset StartedAt, ConcurrentQueue<string> Delivered) ManyWaits(GapFixture fixture, int count)
        {
            var (startedAt, delivered) = (ScriptedRelationalStore.Now(), new ConcurrentQueue<string>());
            foreach (var correlationId in Enumerable.Range(0, count).Select(i => $"corr-{i}"))
            {
                var waiter = fixture.Harness.Subscription(correlationId, startedAt).Instance;
                fixture.Harness.SetProcessHook(waiter, () => { delivered.Enqueue(correlationId); return Task.CompletedTask; });
                fixture.Harness.AddSubscription(correlationId, waiter);
            }

            return (startedAt, delivered);
        }

        /// <summary>Takes every place in the line of an executor that is busy, with work that does nothing.</summary>
        private static void FillTheLine(Harness harness, string correlationId)
        {
            while (harness.Executors.TryEnqueue(harness.ChannelName(correlationId), () => Task.CompletedTask) == SerialExecutorRegistry.TryEnqueueOutcome.Accepted)
            {
            }
        }

        private static Type[] Channels => [typeof(PostgreSqlAsyncResponseChannel), typeof(SqlServerAsyncResponseChannel), typeof(MongoDbAsyncResponseChannel)];

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Waits for a state that nothing signals; one that never comes fails the test.</summary>
        private static async Task UntilAsync(Func<bool> reached)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while (!reached())
                await Task.Delay(5, guard.Token);
        }

        /// <summary>The same for a state that decides the test: <c>false</c> when it does not come.</summary>
        private static async Task<bool> ReachedAsync(Func<bool> reached)
        {
            for (var since = System.Diagnostics.Stopwatch.GetTimestamp(); System.Diagnostics.Stopwatch.GetElapsedTime(since) < HangGuard; await Task.Delay(5))
            {
                if (reached())
                    return true;
            }

            return false;
        }

        /// <summary>One targeted pass, as a wake for the id starts it.</summary>
        private static Task PassOverAsync(Harness harness, string correlationId)
            => harness.InvokeAsync("DispatchPendingMessagesAsync", new HashSet<string>(StringComparer.Ordinal) { correlationId }, CancellationToken.None);

        /// <summary>One full sweep.</summary>
        private static Task SweepAsync(Harness harness) => harness.InvokeAsync("DispatchPendingMessagesAsync", null, CancellationToken.None);

        private static Task PublishAsync(Harness harness, OperationStatus status, string message, string correlationId = "corr")
            => ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = status, Message = message }, correlationId);

        /// <summary>The channel's watch over its store, on a clock of the test's own; the store has answered this process before.</summary>
        private static Round69DbChannelOutageTests.WatchedStore Watched(Harness harness)
        {
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            return store;
        }

        /// <summary>Waits until the publish waits for the time after an outage to pass, and fails when it has ended instead.</summary>
        private static async Task HeldAsync(Round69DbChannelOutageTests.WatchedStore store, Task publish)
        {
            await UntilAsync(() => publish.IsCompleted || store.IsWaitedOn);
            Assert.False(publish.IsCompleted, $"The publish has ended: {publish.Exception?.InnerException?.Message ?? "it was accepted"}");
        }

        /// <summary>Ends the time in which the rows shortly before the id's last one are looked at again, as if it had come long ago.</summary>
        private static void CloseLookbackWindow(Harness harness, string correlationId) => SetScanField(harness, correlationId, "ForwardAdvancedAt", null);

        private static void SetScanField(Harness harness, string correlationId, string field, object? value)
        {
            var table = harness.ChannelField("_dispatchScans")!;
            var arguments = new object?[] { harness.Subscriptions[correlationId]!, null };
            Assert.True((bool)table.GetType().GetMethod("TryGetValue")!.Invoke(table, arguments)!, $"No dispatch scan for {correlationId} yet.");
            arguments[1]!.GetType().GetField(field, BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!.SetValue(arguments[1], value);
        }

        /// <summary>What a look at the registrations fails with: MongoDB's store wraps the cause, the SQL stores pass it on.</summary>
        private static Exception LookThatFailed(Provider provider, Exception cause)
            => provider == Provider.MongoDb ? new RecoveryStateUnconfirmedException("corr", cause) : cause;

        private static Task<IAsyncResponseWaiter<OperationResult>> StartRecoverableAsync(Harness harness)
            => ((IRecoverableAsyncResponseSubscriber)harness.Channel).CreateRecoverableResponseWaiter<OperationResult>("corr", Call(nameof(IRecoveredFlow.ResumeAsync)));

        private static ReflectionCallDto Call(string method)
            => new() { ServiceInterfaceFullName = typeof(IRecoveredFlow).FullName!, MethodName = method, Params = [] };

        /// <summary>Every flow that waits for the database tries again after a few seconds, and hundreds of them may wait.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql, "subscriber", true)]
        [InlineData(Provider.SqlServer, "registration", true)]
        [InlineData(Provider.PostgreSql, "subscriber", false)]
        public async Task WaitsThatCannotBegin_AreReportedOnceAMinute_WhileTheDatabaseIsAway(Provider provider, string failing, bool isAway)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            BeginsToWaitUnless(fixture, failing, static () => true, isAway);

            for (var i = 0; i < 5; i++)
                Assert.NotNull(await Record.ExceptionAsync(() => StartRecoverableAsync(harness).WaitAsync(HangGuard)));

            Assert.Equal(isAway ? 1 : 5, harness.Logger.Levels.Count(static line => line.Level == LogLevel.Error && IsTheLine(line.Message)));
            Assert.Equal(5, harness.Logger.Messages.Count(IsTheLine));

            static bool IsTheLine(string message) => message.StartsWith("Failed to create ", StringComparison.Ordinal);
        }

        // ---------------------------------------------------------------- a job that answers every exception

        /// <summary>
        /// The job has caught what its own SetResponse threw, for nobody could tell who waits, and hands it to SetException.
        /// By then the database can tell, and the process of the wait is gone. The job has not failed all the same.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AResponseThatCouldNotBeDelivered_IsNotPublishedAsAFailure(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var recovered = new RecoveredFlow(harness);
            var registration = Registration();
            registration.FailureCallback = Call(nameof(IRecoveredFlow.FailAsync));
            Registered(harness, registration);
            var undelivered = new RecoveryStateUnconfirmedException("corr", new TimeoutException("the database takes no writes"));

            var thrown = await Record.ExceptionAsync(() => ((IAsyncResponsePublisher)harness.Channel).SetException(undelivered, "corr").WaitAsync(HangGuard));

            Assert.Equal(0, recovered.Failed);
            Assert.Same(undelivered, thrown);
        }

        private static RecoveryState Registration() => new()
        {
            CorrelationId = "corr",
            RegistrationId = Guid.NewGuid(),
            RegisteredAtUtc = DateTime.UtcNow,
            PayloadTypeFullName = typeof(OperationResult).FullName,
            ResumeCallback = Call(nameof(IRecoveredFlow.ResumeAsync))
        };

        private static void Registered(Harness harness, RecoveryState registration)
            => harness.RecoveryState
                .Setup(states => states.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync([registration]);

        /// <summary>The recovery registrations as the database keeps them; the first deletes may fail.</summary>
        private sealed class Registrations
        {
            private readonly ConcurrentDictionary<Guid, RecoveryState> _states = new();
            private int _deletes;

            public Registrations(Harness harness)
            {
                harness.RecoveryState
                    .Setup(states => states.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
                    .Returns((string _, RecoveryState state, TimeSpan _, CancellationToken _) =>
                    {
                        if (RefusesSaves)
                            return Task.FromException(Failure);
                        _states[state.RegistrationId] = state;
                        return Task.CompletedTask;
                    });
                harness.RecoveryState
                    .Setup(states => states.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                    .ReturnsAsync(() => [.. _states.Values]);
                harness.RecoveryState
                    .Setup(states => states.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
                    .Returns((string _, Guid id, CancellationToken _) => Interlocked.Increment(ref _deletes) <= FailingDeletes
                        ? Task.FromException<bool>(Failure)
                        : Task.FromResult(_states.TryRemove(id, out _)));
            }

            public int FailingDeletes { get; set; }

            public bool RefusesSaves { get; set; }

            public Exception Failure { get; init; } = new TimeoutException("the database is away");

            public int Count => _states.Count;

            public int Deletes => Volatile.Read(ref _deletes);
        }

        /// <summary>The message table as the database keeps it, with the claims on it. The claims of an id may fail.</summary>
        private sealed class ResponseTable
        {
            private readonly ConcurrentDictionary<Guid, ScriptedRelationalStore.Row> _rows = new();
            private readonly ConcurrentQueue<string> _taken = new();
            private int _created;
            private int _failed;

            public ResponseTable(ScriptedRelationalStore store)
            {
                store.Stored = row => _rows[row.Id] = row;
                store.Load = request => Rows(
                    row => row.CorrelationId == request.CorrelationId && row.CreatedAtUtc >= request.Since && !(row.CreatedAtUtc <= request.AfterCreatedAtUtc),
                    request.Limit,
                    headers: true);
                store.LoadById = (_, ids) => Rows(row => ids.Contains(row.Id), ids.Count, headers: false);
                store.IsAcknowledged = id => Task.FromResult<bool?>(_rows.TryGetValue(id, out var row) && row.AckedAtUtc is not null);
                store.ClaimForDelivery = id =>
                {
                    var row = _rows[id];
                    if (row.CorrelationId == FailingId && FailingClaims > 0 && Interlocked.Increment(ref _failed) is var failed && failed <= FailingClaims)
                        throw new ScriptedRelationalStore.Fault(transient: true, "terminating connection due to administrator command");
                    if (row.AckedAtUtc is null)
                    {
                        _rows[id] = row with { AckedAtUtc = ScriptedRelationalStore.Now(), AckedSeq = 9 };
                        _taken.Enqueue(row.EnvelopeJson!.Split("\"Message\":\"")[1].Split('"')[0]);
                    }

                    return Task.FromResult(true);
                };
            }

            /// <summary>How many claims fail before one gets through.</summary>
            public int FailingClaims { get; set; }

            public string FailingId { get; init; } = "corr";

            public int FailedClaims => Volatile.Read(ref _failed);

            /// <summary>The messages in the order in which they were claimed for delivery.</summary>
            public IReadOnlyList<string> Taken => [.. _taken];

            /// <summary>The wait that a row is for.</summary>
            public string WaitOf(Guid id) => _rows[id].CorrelationId;

            /// <summary>The publisher has claimed the response for recovery: no waiter is given it any more.</summary>
            public Task<bool> ClaimForRecovery(Guid id) => Task.FromResult(_rows.TryRemove(id, out _));

            /// <summary>Stores responses as a publisher in another process does: nobody here is told.</summary>
            public void Add(params (OperationStatus Status, string Message)[] responses) => Add("corr", responses);

            public void Add(string correlationId, params (OperationStatus Status, string Message)[] responses)
            {
                var at = ScriptedRelationalStore.Now();
                foreach (var (status, message) in responses)
                {
                    var row = new ScriptedRelationalStore.Row(Guid.NewGuid(), correlationId, Envelope(status, message), at.AddMicroseconds(++_created));
                    _rows[row.Id] = row;
                }
            }

            private Task<IReadOnlyList<ScriptedRelationalStore.Row>> Rows(Func<ScriptedRelationalStore.Row, bool> asked, int limit, bool headers)
                => Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>(
                    [.. _rows.Values.Where(asked).OrderBy(row => row.CreatedAtUtc).Take(limit).Select(row => headers && row.AckedAtUtc is not null ? row with { EnvelopeJson = null } : row)]);

            private static string Envelope(OperationStatus status, string message)
                => $$$"""{"SchemaVersion":1,"Success":true,"Payload":{"Status":{{{(int)status}}},"Message":"{{{message}}}"},"ExceptionMessage":null,"ExceptionStackTrace":null}""";
        }

        /// <summary>A live waiter whose <c>Until</c> predicate keeps what it is given, and ends the wait with the first response that is no progress.</summary>
        private sealed class CollectingWaiter : IAsyncDisposable
        {
            private readonly ConcurrentQueue<string> _seen = new();
            private IAsyncResponseWaiter<OperationResult> _waiter = null!;

            public IReadOnlyList<string> Seen => [.. _seen];

            public Task<OperationResult> Response => _waiter.ResponseTask;

            public static async Task<CollectingWaiter> StartAsync(Harness harness, string correlationId = "corr")
            {
                var started = new CollectingWaiter();
                started._waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>(correlationId, started.TakeAsync);
                return started;
            }

            private ValueTask<bool> TakeAsync(OperationResult response)
            {
                _seen.Enqueue(response.Message ?? "");
                return new ValueTask<bool>(response.Status != OperationStatus.Running);
            }

            public ValueTask DisposeAsync() => _waiter.DisposeAsync();
        }

        /// <summary>The flow behind the recovery callbacks.</summary>
        public interface IRecoveredFlow
        {
            Task ResumeAsync();

            Task FailAsync();
        }

        /// <summary>Counts the recovery callbacks that the harness's channel runs.</summary>
        private sealed class RecoveredFlow : IRecoveredFlow, IAsyncDisposable
        {
            private readonly ServiceProvider _services;
            private int _resumed;
            private int _failed;

            public RecoveredFlow(Harness harness)
            {
                _services = new ServiceCollection().AddSingleton<IRecoveredFlow>(this).BuildServiceProvider();
                harness.SetChannelField(
                    "_lostSubscriberDispatcher",
                    new LostSubscriberCallbackDispatcher(
                        _services.GetRequiredService<IServiceScopeFactory>(), new AsyncResponseContextPropagation([]), NullLogger.Instance));
            }

            public int Resumed => Volatile.Read(ref _resumed);

            public int Failed => Volatile.Read(ref _failed);

            /// <summary>What the flow does next.</summary>
            public Func<Task> Begins { get; init; } = static () => Task.CompletedTask;

            public Task ResumeAsync()
            {
                Interlocked.Increment(ref _resumed);
                return Begins();
            }

            public Task FailAsync()
            {
                Interlocked.Increment(ref _failed);
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => _services.DisposeAsync();
        }
    }
}
