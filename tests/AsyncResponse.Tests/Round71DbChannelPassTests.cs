using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

public sealed partial class DbChannelSharedCoverageTests
{
    /// <summary>
    /// The second part: responses that a pass has left behind or whose envelope comes late, and what nobody waits for. In
    /// most of these the test makes the passes itself, so that each step comes when it is to come.
    /// </summary>
    public sealed partial class Round71DbChannelEngineTests
    {
        // ---------------------------------------------------------------- envelopes that come late

        /// <summary>
        /// "part 1" stands in line when a sweep over many waits asks for the envelope of "done", and for none of "part 1". That
        /// takes longer than the loop waits, and meanwhile the claim of "part 1" fails. The pass that takes the late page needs
        /// "part 1" again, and does not go on to "done" without it.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ALatePage_IsMadeWhole_BeforeItsRowsAreHandedOut(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = ManyWaits(fixture, 30);
            var table = new ResponseTable(fixture.Store!);
            var (claim, claimsFail, claims, claimsEnd) = (fixture.Store!.ClaimForDelivery, true, NewSignal(), NewSignal());
            fixture.Store.ClaimForDelivery = async id =>
            {
                if (!Volatile.Read(ref claimsFail))
                    return await claim(id);

                // Also the second attempt, which goes out on another connection when the first gets no answer.
                claims.TrySetResult();
                await claimsEnd.Task;
                throw new ScriptedRelationalStore.Fault(transient: true, "terminating connection due to administrator command");
            };
            table.Add("corr-7", (OperationStatus.Running, "part 1"));
            await SweepAsync(harness);
            await claims.Task.WaitAsync(HangGuard);

            ReadsHaveHalfOf(harness, TimeSpan.FromSeconds(5));
            await Task.Delay(5); // So that the two are not read together because their times are so close.
            table.Add("corr-7", (OperationStatus.Completed, "done"));
            var envelopes = HoldTheEnvelopes(fixture);
            await Assert.ThrowsAnyAsync<Exception>(() => SweepAsync(harness).WaitAsync(HangGuard));
            claimsEnd.SetResult();
            await harness.Logger.WaitForAsync("response dispatch failed for correlationId corr-7");
            Volatile.Write(ref claimsFail, false);
            envelopes.SetResult();
            await UntilAsync(() => IsTheLatePageThere(harness, "corr-7"));

            await PassesUntilAsync(harness, "corr-7", () => SweepAsync(harness), () => table.Taken.Count == 2);

            Assert.Equal(["part 1", "done"], table.Taken);
        }

        /// <summary>
        /// The pages of the query for many waits are smaller than the ones that are configured here. One whose envelopes took
        /// longer than the loop waits is used all the same, and not read once more.
        /// </summary>
        [Fact]
        public async Task ALatePageOfTheCommonQuery_IsUsed_WhereLargerPagesAreConfigured()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, pendingMessageBatchSize: 200);
            var harness = fixture.Harness;
            _ = ManyWaits(fixture, 30);
            var table = new ResponseTable(fixture.Store!);
            var (load, readAgain) = (fixture.Store!.Load!, 0);
            await SweepAsync(harness);
            ReadsHaveHalfOf(harness, TimeSpan.FromSeconds(5));
            table.Add("corr-7", (OperationStatus.Completed, "done"));
            var envelopes = HoldTheEnvelopes(fixture);
            await Assert.ThrowsAnyAsync<Exception>(() => SweepAsync(harness).WaitAsync(HangGuard));
            envelopes.SetResult();
            await UntilAsync(() => IsTheLatePageThere(harness, "corr-7"));
            fixture.Store.LoadTogether = requests => Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>[]>([.. requests.Select(_ => Array.Empty<ScriptedRelationalStore.Row>())]);
            fixture.Store.Load = async request =>
            {
                var rows = await load(request);
                Interlocked.Add(ref readAgain, rows.Count);
                return rows;
            };

            await SweepAsync(harness);
            await DrainAsync(harness, "corr-7");

            Assert.Equal(["done"], table.Taken);
            Assert.Equal(0, readAgain);
        }

        // ---------------------------------------------------------------- rows that a pass has left behind

        /// <summary>
        /// A pass has stopped before the end of a wait's backlog: after so many pages, after so much time, or because a
        /// read failed. The last response is published in the waiter's own process, which hands it out by itself. It stays
        /// behind the ones that the pass has left in the table.
        /// </summary>
        [Theory]
        [InlineData("many pages", 17)]
        [InlineData("slow pages", 6)]
        [InlineData("a read that fails", 4)]
        public async Task AResponsePublishedInTheWaitersOwnProcess_DoesNotOvertakeThoseThatAPassHasLeft(string stopsAfter, int responses)
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, pendingMessageBatchSize: 1);
            var harness = fixture.Harness;
            var table = new ResponseTable(fixture.Store!);
            harness.AddSubscription("corr", GoesOn(harness, ScriptedRelationalStore.Now(), []));
            await PassOverAsync(harness, "corr");
            ReadsHaveHalfOf(harness, TimeSpan.FromSeconds(5));
            table.Add([.. Enumerable.Range(1, responses).Select(i => (OperationStatus.Running, $"{i}"))]);
            var (load, pages) = (fixture.Store!.Load!, 0);
            fixture.Store.Load = async request =>
            {
                Interlocked.Increment(ref pages);
                if (stopsAfter == "slow pages")
                    await Task.Delay(TimeSpan.FromSeconds(0.7)); // The loop reads for 2.5 seconds at a time for one wait.
                if (stopsAfter == "a read that fails" && pages == 3)
                    throw new ScriptedRelationalStore.Fault(transient: true, "canceling statement due to statement timeout");
                return await load(request);
            };
            _ = await Record.ExceptionAsync(() => PassOverAsync(harness, "corr"));
            await DrainAsync(harness, "corr");
            Assert.InRange(table.Taken.Count, 1, responses - 1);

            fixture.Store.Load = load;
            var last = await PublishedInItsOwnProcessAsync(fixture, "corr");
            await PassesUntilAsync(harness, "corr", () => PassOverAsync(harness, "corr"), () => last.IsCompleted);

            await last;
            Assert.Equal([.. Enumerable.Range(1, responses).Select(i => $"{i}"), "done"], table.Taken);
        }

        /// <summary>
        /// A sweep over many waits has found a response, and its envelope is still on its way when the next one is published in
        /// the waiter's own process.
        /// </summary>
        [Fact]
        public async Task AResponsePublishedInTheWaitersOwnProcess_DoesNotOvertakeOneWhoseEnvelopeIsOnItsWay()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            _ = ManyWaits(fixture, 30);
            var table = new ResponseTable(fixture.Store!);
            await SweepAsync(harness);
            ReadsHaveHalfOf(harness, TimeSpan.FromSeconds(5));
            table.Add("corr-7", (OperationStatus.Running, "part 1"));
            var envelopes = HoldTheEnvelopes(fixture);
            await Assert.ThrowsAnyAsync<Exception>(() => SweepAsync(harness).WaitAsync(HangGuard));

            var last = await PublishedInItsOwnProcessAsync(fixture, "corr-7");
            envelopes.SetResult();
            await PassesUntilAsync(harness, "corr-7", () => SweepAsync(harness), () => last.IsCompleted);

            await last;
            Assert.Equal(["part 1", "done"], table.Taken);
        }

        /// <summary>
        /// A sweep has found responses for twelve of many waits, and fetches the envelopes of eight at a time. The next response of
        /// a wait that has not had its turn yet is published in the waiter's own process, and stays behind the one found.
        /// </summary>
        [Fact]
        public async Task AResponsePublishedInTheWaitersOwnProcess_DoesNotOvertakeOneThatASweepHasFound()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            _ = ManyWaits(fixture, 30);
            var table = new ResponseTable(fixture.Store!);
            string[] waits = [.. Enumerable.Range(0, 12).Select(i => $"corr-{i}")];
            foreach (var wait in waits)
                table.Add(wait, (OperationStatus.Running, $"part 1 of {wait}"));
            var (read, asked, goesOn) = (fixture.Store!.LoadById!, new ConcurrentQueue<string>(), NewSignal());
            fixture.Store.LoadById = async (correlationId, ids) =>
            {
                asked.Enqueue(table.WaitOf(ids[0]));
                await goesOn.Task;
                return await read(correlationId, ids);
            };
            var sweep = SweepAsync(harness);
            await UntilAsync(() => asked.Count >= 8);

            var behind = waits.First(wait => !asked.Contains(wait));
            var last = await PublishedInItsOwnProcessAsync(fixture, behind);
            goesOn.SetResult();
            await sweep.WaitAsync(HangGuard);
            await PassesUntilAsync(harness, behind, () => SweepAsync(harness), () => last.IsCompleted);

            await last;
            Assert.Equal([$"part 1 of {behind}", "done"], table.Taken.Where(message => message == "done" || message == $"part 1 of {behind}"));
        }

        /// <summary>
        /// Two waits of one process have the same id, and the second began while responses stood in line for the first: they
        /// stand in line once more, for both. The claim of "part 2" fails for the first wait, and the pass that reads it again
        /// comes before the line has reached the second "part 1". The second wait gets that one first all the same.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ASecondWait_GetsTheResponsesInTheirOrder_WhenAClaimFailsForTheFirst(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new ResponseTable(fixture.Store!);
            var (claim, claims) = (fixture.Store!.ClaimForDelivery, 0);
            fixture.Store.ClaimForDelivery = id => Interlocked.Increment(ref claims) == 2
                ? throw new ScriptedRelationalStore.Fault(transient: true, "terminating connection due to administrator command")
                : claim(id);
            var passed = 0;
            harness.Logger.OnMessage = message =>
            {
                // On the executor's own thread, in the moment the failure is reported.
                if (message.Contains("response dispatch failed for correlationId corr", StringComparison.Ordinal) && Interlocked.Exchange(ref passed, 1) == 0)
                    PassOverAsync(harness, "corr").GetAwaiter().GetResult();
            };
            var startedAt = ScriptedRelationalStore.Now();
            harness.AddSubscription("corr", GoesOn(harness, startedAt, []));
            var line = await OccupyExecutorAsync(harness, "corr");
            table.Add((OperationStatus.Running, "part 1"));
            await Task.Delay(5); // A pass that goes back for "part 2" begins a millisecond before it.
            table.Add((OperationStatus.Running, "part 2"));
            await PassOverAsync(harness, "corr");
            var second = new ConcurrentQueue<string>();
            harness.AddSubscription("corr", GoesOn(harness, startedAt, second));
            await PassOverAsync(harness, "corr");

            line.TrySetResult();
            await UntilAsync(() => Volatile.Read(ref passed) == 1);
            await UntilAsync(async () =>
            {
                await DrainAsync(harness, "corr");
                if (second.Count < 2)
                    await PassOverAsync(harness, "corr");
                return second.Count >= 2;
            });

            Assert.Equal(["part 1", "part 2"], second);
        }

        // ---------------------------------------------------------------- how long the publisher of a row left behind waits

        /// <summary>
        /// The last response of a wait is published in the waiter's own process, and stays behind a backlog in the table. To read
        /// that takes nine seconds, longer than a publisher waits for a confirmation. The waiter is alive all the while, so the
        /// recovery callback does not get its response.
        /// </summary>
        [Fact]
        public async Task AResponseBehindABacklog_IsLeftToTheWaiterOfThisProcess()
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, pendingMessageBatchSize: 1, timeProvider: clock);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            var table = await WaitWithABacklogAsync(fixture);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            Assert.Equal(9, await SecondsUntilItEndsAsync(clock, publish, atMost: 9));
            await PassesUntilAsync(harness, "corr", () => PassOverAsync(harness, "corr"), () => table.Taken.Count == 4);
            await publish.WaitAsync(HangGuard);

            Assert.Equal(["1", "2", "3", "done"], table.Taken);
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>
        /// The backlog does not get any shorter. The publisher waits for three times as long as usual, and then the callback gets
        /// the response. When the wait ends, it waits for no longer than usual from then on.
        /// </summary>
        [Theory]
        [InlineData(null, 15)]
        [InlineData(3, 8)]
        public async Task AResponseBehindABacklogThatStays_GoesToTheCallbackInTheEnd(int? theWaitEndsAfter, int seconds)
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, pendingMessageBatchSize: 1, timeProvider: clock);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            await WaitWithABacklogAsync(fixture);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            var passed = 0;
            if (theWaitEndsAfter is { } after)
            {
                passed = await SecondsUntilItEndsAsync(clock, publish, after);
                await UntilAsync(() => clock.NextTimerDueAt is not null);
                harness.Subscriptions.Remove("corr");
            }

            passed += await SecondsUntilItEndsAsync(clock, publish, atMost: 20);
            await publish;

            Assert.Equal(seconds, passed);
            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// The host stops while the response still stands behind the backlog, and its waiter goes with the host. The response goes
        /// back to the transport, for the callback on another host.
        /// </summary>
        [Fact]
        public async Task AResponseBehindABacklog_GoesBackToTheTransport_WhenTheHostStops()
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, pendingMessageBatchSize: 1, timeProvider: clock);
            var harness = fixture.Harness;
            using var stopping = new CancellationTokenSource();
            harness.SetChannelField("_hostStopping", stopping.Token);
            await using var flow = new RecoveredFlow(harness);
            var table = await WaitWithABacklogAsync(fixture);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            Assert.Equal(7, await SecondsUntilItEndsAsync(clock, publish, atMost: 7));
            await stopping.CancelAsync();
            _ = await SecondsUntilItEndsAsync(clock, publish, atMost: 2);

            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish.WaitAsync(HangGuard));
            Assert.Equal(0, flow.Resumed);
            Assert.Equal(["1"], table.Taken);
        }

        // ---------------------------------------------------------------- what nobody waits for

        /// <summary>
        /// A recovery callback publishes to the id that it was called for, and then waits for that id itself. Nobody waited
        /// for what it has published, so that is dropped, as on every channel. Kept, it would answer the callback's own wait.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)] // The row of the waiter that is gone has not expired yet: the response is stored for that one first.
        public async Task WhatACallbackPublishesToItsOwnId_DoesNotAnswerItsNextWait(bool theGoneWaiterStillCounts)
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(100), pollInterval: TimeSpan.FromMilliseconds(10));
            var table = new ResponseTable(fixture.Store!);
            fixture.Store!.ClaimForRecovery = table.ClaimForRecovery;
            fixture.Store.Count = _ => Task.FromResult(theGoneWaiterStillCounts ? 1L : 0L);
            IAsyncResponseWaiter<OperationResult>? next = null;
            await using var flow = new RecoveredFlow(harness)
            {
                Begins = async () =>
                {
                    await PublishAsync(harness, OperationStatus.Completed, "notice");
                    next = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");
                }
            };
            Registered(harness, Registration());

            await PublishAsync(harness, OperationStatus.Completed, "answer").WaitAsync(HangGuard);
            Assert.Equal(1, flow.Resumed);
            table.Add((OperationStatus.Completed, "second answer"));
            harness.Invoke("SignalDispatcher", "corr");

            Assert.Equal("second answer", (await next!.ResponseTask.WaitAsync(HangGuard)).Message);
            await next.DisposeAsync();
        }

        /// <summary>
        /// The application keeps its recovery registrations in a store of its own, which answers all the while the database is
        /// away. That says nothing about the rows of the waiters, so the first count that the database answers again proves
        /// nothing yet. The channel's own registrations are in the same database, and their answer is the database's.
        /// </summary>
        [Theory]
        [InlineData("a look", false)]
        [InlineData("a look", true)]
        [InlineData("a delete", false)]
        [InlineData("a delete", true)]
        public async Task AnAnswerAboutTheRegistrations_EndsAnOutageOnlyWhereTheDatabaseGivesIt(string call, bool inTheDatabase)
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration());
            var store = Watched(harness);
            var isAway = true;
            fixture.Store!.Count = _ => isAway ? throw new ScriptedRelationalStore.Fault(transient: true, "the database is away") : Task.FromResult(0L);
            for (var second = 0; second < 2; second++)
            {
                await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard));
                store.Passes(1);
            }

            store.Passes(10);
            if (inTheDatabase)
                harness.SetChannelField("_recoveryStateStore", new PostgreSqlRecoveryStateStore(harness.PostgreSqlStore, NullLogger<PostgreSqlRecoveryStateStore>.Instance));
            if (call == "a look")
                await LookUpRegistrationsAsync(harness);
            else
                await harness.InvokeAsync("DeleteOwedAsync", new[] { new OwedDelete("corr", Guid.NewGuid(), 0, TimeSpan.FromDays(7)) }, CancellationToken.None);
            harness.SetChannelField("_recoveryStateStore", harness.RecoveryState.Object);
            store.Passes(28);
            isAway = false;

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            if (!inTheDatabase)
            {
                await HeldAsync(store, publish);
                Assert.Equal(0, flow.Resumed);
                store.Passes(20);
            }

            await publish.WaitAsync(HangGuard);
            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// After an outage nobody can tell yet whether anybody waits for a response. It gives its place in the subscriber to the
        /// next one meanwhile, and has one again before the recovery callback runs. That can take long, so it looks once more
        /// then: a waiter that is back by that time gets the response.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AResponseInDoubt_GivesItsPlaceToTheNextOne_AndLooksOnceMoreWhenItHasOneAgain(bool theWaiterIsBackByThen)
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration());
            var counted = 0L;
            fixture.Store!.Count = _ => Task.FromResult(Volatile.Read(ref counted));
            fixture.Store.IsAcknowledged = _ => Task.FromResult<bool?>(true);
            var store = Watched(harness);
            store.IsAwayFor(40);
            store.Answers(write: true);
            var places = new DeliverySlots(places: 1, waitingLimit: 16);
            DeliverySlot? slot = null;
            Task? doubtful = null;

            // Completes when the next one may be taken.
            await places.RunAsync(() => doubtful = HandleAsync(), "corr").WaitAsync(HangGuard);
            Assert.Equal(1, places.Waiting);

            // That one is still at work when the doubt is over.
            var work = NewSignal();
            var next = places.RunAsync(
                async () =>
                {
                    await DeliverySlot.TakeTurnAsync();
                    await work.Task;
                },
                "another id");
            for (var second = 0; second < 20; second++)
            {
                await HeldAsync(store, doubtful!);
                store.Passes(1);
            }

            await UntilAsync(() => slot!.State is DeliverySlotState.Returning);
            Assert.Equal(0, flow.Resumed);
            Volatile.Write(ref counted, theWaiterIsBackByThen ? 1 : 0);
            work.SetResult();
            await next.WaitAsync(HangGuard);
            await doubtful!.WaitAsync(HangGuard);

            Assert.Equal(theWaiterIsBackByThen ? 0 : 1, flow.Resumed);
            Assert.Equal(theWaiterIsBackByThen ? 1 : 0, fixture.Store.StoredEnvelopes.Count);
            Assert.Equal(0, places.Waiting);

            async Task HandleAsync()
            {
                await DeliverySlot.TakeTurnAsync();
                slot = DeliverySlot.Current;
                await PublishAsync(harness, OperationStatus.Completed, "done");
            }
        }

        // ---------------------------------------------------------------- helpers

        /// <summary>
        /// A wait with a recovery callback, and three responses of another process. A pass has handed out the first one and left
        /// the others in the table, because its next read failed. From here on a publisher waits five seconds for a confirmation.
        /// </summary>
        private static async Task<ResponseTable> WaitWithABacklogAsync(GapFixture fixture)
        {
            var harness = fixture.Harness;
            Registered(harness, Registration());
            var table = new ResponseTable(fixture.Store!);
            fixture.Store!.ClaimForRecovery = table.ClaimForRecovery;
            harness.AddSubscription("corr", GoesOn(harness, ScriptedRelationalStore.Now(), []));
            table.Add((OperationStatus.Running, "1"), (OperationStatus.Running, "2"), (OperationStatus.Running, "3"));
            var (load, pages) = (fixture.Store.Load!, 0);
            fixture.Store.Load = request => Interlocked.Increment(ref pages) == 2
                ? throw new ScriptedRelationalStore.Fault(transient: true, "canceling statement due to statement timeout")
                : load(request);
            _ = await Record.ExceptionAsync(() => PassOverAsync(harness, "corr"));
            await DrainAsync(harness, "corr");
            Assert.Equal(["1"], table.Taken);
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromSeconds(1));
            return table;
        }

        /// <summary>
        /// Lets the seconds pass one by one, each once the publish waits for it, until the publish has ended or
        /// <paramref name="atMost"/> have passed. Returns how many it were.
        /// </summary>
        private static async Task<int> SecondsUntilItEndsAsync(VirtualTimeProvider clock, Task publish, int atMost)
        {
            for (var seconds = 0; seconds < atMost; seconds++)
            {
                await UntilAsync(() => publish.IsCompleted || clock.NextTimerDueAt is not null);
                if (publish.IsCompleted)
                    return seconds;
                clock.Advance(TimeSpan.FromSeconds(1));
            }

            return atMost;
        }

        /// <summary>A wait that keeps what it is given and goes on for good.</summary>
        private static object GoesOn(Harness harness, DateTimeOffset startedAt, ConcurrentQueue<string> given)
            => harness.Subscription("corr", startedAt, until: response =>
            {
                given.Enqueue(response.Message ?? "");
                return new ValueTask<bool>(false);
            }).Instance;

        /// <summary>
        /// The channel's loop waits for a page for half of <paramref name="confirmationTimeout"/>. To be called once a pass has
        /// been made, which takes longer on a busy machine: as the harness sets it up, the channel waits for 30 seconds.
        /// </summary>
        private static void ReadsHaveHalfOf(Harness harness, TimeSpan confirmationTimeout)
            => harness.ConfigureDeliveryConfirmation(confirmationTimeout, pollInterval: TimeSpan.FromMilliseconds(20));

        /// <summary>
        /// Makes passes for the wait until <paramref name="isDone"/>. The next one follows a pass that has failed, for want of time
        /// on a busy machine, say, as in the channel's own loop.
        /// </summary>
        private static Task PassesUntilAsync(Harness harness, string correlationId, Func<Task> pass, Func<bool> isDone)
            => UntilAsync(async () =>
            {
                _ = await Record.ExceptionAsync(pass);
                await DrainAsync(harness, correlationId);
                return isDone();
            });

        /// <summary>"done", published in the waiter's own process: stored, and past the attempt to hand it out at once.</summary>
        private static async Task<Task> PublishedInItsOwnProcessAsync(GapFixture fixture, string correlationId)
        {
            fixture.Harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            var polls = fixture.Store!.Ran("is-acknowledged");
            var publish = PublishAsync(fixture.Harness, OperationStatus.Completed, "done", correlationId);
            await UntilAsync(() => publish.IsCompleted || fixture.Store.Ran("is-acknowledged") >= polls + 2);
            await DrainAsync(fixture.Harness, correlationId);
            return publish;
        }

        /// <summary>
        /// The next read of envelopes gets no answer until the signal that this returns is set. Every other one is answered as
        /// ever. The rows come without them by the query for a single wait as well: on a machine that stands still, the one for
        /// many waits may run out of time.
        /// </summary>
        private static TaskCompletionSource HoldTheEnvelopes(GapFixture fixture)
        {
            var load = fixture.Store!.Load!;
            fixture.Store.Load = async request => [.. (await load(request)).Select(row => row with { EnvelopeJson = null })];
            var (read, held, goesOn) = (fixture.Store.LoadById!, 0, NewSignal());
            fixture.Store.LoadById = async (correlationId, ids) =>
            {
                if (Interlocked.Exchange(ref held, 1) == 0)
                    await goesOn.Task;
                return await read(correlationId, ids);
            };
            return goesOn;
        }

        /// <summary>Whether the page that a pass has stopped waiting for has arrived.</summary>
        private static bool IsTheLatePageThere(Harness harness, string correlationId)
            => ScanField(harness, correlationId, "LateRead") is { } late && (bool)late.GetType().GetProperty("IsOver")!.GetValue(late)!;

        private static object? ScanField(Harness harness, string correlationId, string field)
        {
            var table = harness.ChannelField("_dispatchScans")!;
            var arguments = new object?[] { harness.Subscriptions[correlationId]!, null };
            Assert.True((bool)table.GetType().GetMethod("TryGetValue")!.Invoke(table, arguments)!, $"No dispatch scan for {correlationId} yet.");
            return arguments[1]!.GetType().GetField(field, BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!.GetValue(arguments[1]);
        }

        /// <summary>One look at the registrations, as a publish makes it.</summary>
        private static Task LookUpRegistrationsAsync(Harness harness)
            => (Task)harness.Channel.GetType().BaseType!
                .GetNestedType("RegistrationLookup", BindingFlags.NonPublic)!
                .GetMethod("MakeAsync", BindingFlags.Static | BindingFlags.Public)!
                .Invoke(null, [harness.Channel, "corr", CancellationToken.None])!;

        /// <summary>Tries until it has happened, for as long as <see cref="HangGuard"/>.</summary>
        private static async Task UntilAsync(Func<Task<bool>> happens)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while (!await happens())
            {
                Assert.False(guard.IsCancellationRequested, "The state that the test waits for was never reached.");
                await Task.Delay(10);
            }
        }
    }
}
