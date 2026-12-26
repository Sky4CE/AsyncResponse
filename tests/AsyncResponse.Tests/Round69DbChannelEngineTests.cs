using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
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
    /// Round 69, the engine the PostgreSQL, SQL Server and MongoDB channels share: when a publisher may
    /// take a response away from a waiter, what a subscriber count of zero proves after an outage, store
    /// calls that are slow, hang or lose their reply, and what one waiter or one failing call costs the
    /// others. Nested only to reach the shared harness.
    /// </summary>
    public sealed class Round69DbChannelEngineTests
    {
        private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        // ---------------------------------------------------------------- a waiter that is only busy

        /// <summary>
        /// A wait without a recovery callback works on a progress message for longer than the
        /// confirmation timeout when its final answer is published. Before: the publisher claimed the
        /// answer for a recovery that did not exist and dropped it, and the waiter ran into its timeout.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, false)]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.PostgreSql, true)]
        public async Task ABusyWaitWithoutCallbacks_StillGetsTheAnswerBehindIt(Provider provider, bool failed)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new MessageTable(fixture);
            Registered(harness, PlainRegistration());

            Assert.Equal(1, await AnswersThatReachABusyWaitAsync(harness, failed));

            Assert.Equal(0, table.RecoveryClaims);
            Assert.Contains(harness.Logger.Messages, message => message.Contains("stays stored for its waiter", StringComparison.Ordinal));
        }

        /// <summary>
        /// The same waiter with a recovery callback: the publisher still takes the answer over at the
        /// deadline, and the claim keeps callback and waiter apart.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ABusyWaitWithACallback_IsStillTakenOverByIt_AndGetsTheAnswerOnlyOnce(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new MessageTable(fixture);
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());

            Assert.Equal(0, await AnswersThatReachABusyWaitAsync(harness, failed: false));

            Assert.Equal(1, recoveries.Resumed);
            Assert.Equal(1, table.RecoveryClaims);
        }

        /// <summary>
        /// Nobody can tell whether a callback exists. The publisher claims the response first, as it does
        /// for a wait with one, so that the delivery the transport makes next cannot store it twice.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AnUnconfirmedResponseWhoseRegistrationsCannotBeRead_IsClaimedBeforeThePublishFails(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(100), pollInterval: TimeSpan.FromMilliseconds(20));
            var table = new MessageTable(fixture);
            SubscribersCounted(fixture, () => 1L); // A waiter in another process.
            harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new TimeoutException("the store is away"));

            await Assert.ThrowsAsync<TimeoutException>(
                () => ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard));

            Assert.Equal(1, table.RecoveryClaims);
        }

        /// <summary>
        /// The same with a store that fails the first look at the registrations and answers the next one:
        /// a waiter without a callback, busy, and about to take the answer. A failure worth retrying is
        /// retried, so the answer is left where it is. Any other leaves open whether there is a callback;
        /// the answer is claimed, which keeps the next delivery from storing it a second time, and given back
        /// once the registrations say that nothing else can take it. Before: the claimed answer was dropped,
        /// and its publisher was told that it had been delivered.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, false, true)]
        [InlineData(Provider.SqlServer, true, true)]
        [InlineData(Provider.MongoDb, false, false)]
        [InlineData(Provider.PostgreSql, true, false)]
        [InlineData(Provider.SqlServer, false, false)]
        public async Task OneFailedLookAtTheRegistrations_DoesNotCostABusyWaitItsAnswer(Provider provider, bool failed, bool worthRetrying)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new MessageTable(fixture);
            var looks = 0;
            var registration = PlainRegistration(); // from before the answer, however long it takes until somebody looks
            RegistrationsLookedUp(harness, () => Interlocked.Increment(ref looks) > 1 ? [registration]
                : throw (Exception)(worthRetrying
                    ? new TimeoutException("the connection broke")
                    : new RecoveryStateUnconfirmedException("corr", new InvalidOperationException("no majority acknowledged the read"))));

            Assert.Equal(1, await AnswersThatReachABusyWaitAsync(harness, failed));

            Assert.Equal(worthRetrying ? 0 : 1, table.RecoveryClaims);
        }

        /// <summary>
        /// Two waits share an id, and the one with the callback ends between the publisher's look at the
        /// registrations and its claim. Nobody is left to call back, so the other one gets the answer.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AClaimMadeForACallbackThatIsGone_GivesTheAnswerBackToTheWaitThatIsLeft(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = new MessageTable(fixture);
            await using var recoveries = Recoveries.For(harness);
            var looks = 0;
            var (left, withCallback) = (PlainRegistration(), RegistrationWithCallback());
            RegistrationsLookedUp(harness, () => Interlocked.Increment(ref looks) > 1 ? [left] : [left, withCallback]);

            Assert.Equal(1, await AnswersThatReachABusyWaitAsync(harness, failed: false));

            Assert.Equal(0, recoveries.Resumed);
        }

        // ---------------------------------------------------------------- a count of zero after an outage

        /// <summary>
        /// No subscriber row is left, but the wait is registered: it may be alive in another process that
        /// has not renewed its row yet. Nothing can recover the response of a wait without callbacks, so it
        /// is stored for that waiter, and its publisher does not wait. Before: dropped, and acknowledged.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, false)]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.SqlServer, true)]
        public async Task AResponseForAWaitWithoutCallbacks_IsStored_WhenNoSubscriberRowIsLeft(Provider provider, bool failed)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromHours(1), pollInterval: TimeSpan.FromMinutes(1));
            var table = new MessageTable(fixture);
            Registered(harness, PlainRegistration());
            var publisher = (IAsyncResponsePublisher)harness.Channel;

            await (failed
                ? publisher.SetException(new InvalidOperationException("the job failed"), "corr")
                : publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "done" }, "corr")).WaitAsync(HangGuard);

            Assert.Contains(failed ? "the job failed" : "done", Assert.Single(table.Envelopes), StringComparison.Ordinal);
            Assert.Equal(0, table.RecoveryClaims);
        }

        /// <summary>
        /// The waiter lives in another process, and its row lapsed during the outage. The publisher's
        /// connection is back before the waiter's heartbeat. Its recovery callback does not run while its caller is
        /// still waiting: the delivery that finds no row counts again until the row is back.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task RightAfterAnOutage_ALiveWaitersCallbackIsNotRun_AndTheResponseReachesIt(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            var table = new MessageTable(fixture) { ClaimedByAWaiterAtOnce = true };
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var counts = 0;
            SubscribersCounted(fixture, () => Interlocked.Increment(ref counts) switch
            {
                1 => null, // Still away.
                2 or 3 => 0L, // Back, and the row has lapsed: the count, and the next one a second later.
                _ => 1L // The waiter's heartbeat has renewed it.
            });

            await DeliverThroughIngressAsync(harness);

            Assert.Equal(0, recoveries.Resumed);
            Assert.Contains("\"Success\":true", Assert.Single(table.Envelopes), StringComparison.Ordinal);
        }

        /// <summary>
        /// The waiter is really gone. The publish waits until a live one would have renewed its row, and then
        /// runs the callback.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, false)]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.PostgreSql, true)]
        public async Task AWaiterThatIsGone_IsRecovered_OnceALiveOneWouldHaveRenewedItsRow(Provider provider, bool failed)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new MessageTable(fixture);
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            store.IsAwayFor(35);
            store.Answers(write: true);
            Task PublishAsync() => (failed
                ? ((IAsyncResponsePublisher)harness.Channel).SetException(new InvalidOperationException("the job failed"), "corr")
                : ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr")).WaitAsync(HangGuard);

            var publish = PublishAsync();
            await HeldAsync(store, publish);
            store.Passes(19);
            await HeldAsync(store, publish);
            Assert.Equal(0, recoveries.Resumed + recoveries.Failed);

            store.Passes(1);
            await publish;

            Assert.Equal(1, failed ? recoveries.Failed : recoveries.Resumed);
            Assert.Empty(table.Envelopes);
        }

        /// <summary>
        /// A process that only publishes makes no store call while no response arrives, except for its recovery
        /// health check, which counts live waiters too. What that saw of the outage counts as well.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AnOutageOnlyTheHealthCheckSaw_IsKnownToThePublisher(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = new MessageTable(fixture);
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            long? counted = null;
            SubscribersCounted(fixture, () => counted);
            for (var i = 0; i < 4; i++)
            {
                store.Passes(10);
                Assert.Equal(-1, await ((IActiveSubscriberProbe)harness.Channel).CountActiveSubscribersAsync("another"));
            }

            counted = 0;
            await AssertHeldAsync(harness, store);

            Assert.Equal(0, recoveries.Resumed);
        }

        /// <summary>
        /// A process without waiters of its own delivers a response as the database goes away, and then its
        /// transport, on the same database, has nothing to deliver until it is back. The first count after
        /// that is no older than the store's return, whatever the time since the last failure.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ThePublisherSawOnlyTheStartOfTheOutage_TheCallbackStillWaits(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = new MessageTable(fixture);
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            long? counted = null;
            SubscribersCounted(fixture, () => counted);
            Task PublishAsync() => ((IAsyncResponsePublisher)harness.Channel)
                .SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);
            for (var i = 0; i < 3; i++)
            {
                Assert.IsNotType<RecoveryStateUnconfirmedException>(await Record.ExceptionAsync(PublishAsync)); // The driver's own failure.
                store.Passes(1);
            }

            store.Passes(42);
            counted = 0;
            var publish = PublishAsync();
            await HeldAsync(store, publish);
            Assert.Equal(0, recoveries.Resumed);

            store.Passes(20);
            await publish;
            Assert.Equal(1, recoveries.Resumed);
        }

        // ---------------------------------------------------------------- what a wake listener says about the store

        /// <summary>
        /// LISTEN behind a transaction-mode pooler: the server takes LISTEN and NOTIFY, no notification ever
        /// comes back, and the listener starts over for ever. Every other call works, so nothing was away, and
        /// a response nobody waits for goes to its callback at once.
        /// </summary>
        [Fact]
        public async Task PostgreSql_AListenThatNeverWorks_IsNoOutage()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            _ = new MessageTable(fixture);
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            ((PostgreSqlChannelSql)harness.ChannelField("_store")!).ListenProbeTimeout = TimeSpan.FromMilliseconds(50);
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);

            harness.Invoke("EnsureListenerStarted");
            for (var cycle = 1; cycle <= 3; cycle++)
            {
                await harness.Logger.WaitForAsync("PostgreSQL LISTEN loop failed", occurrences: cycle);
                await UntilAsync(() => !store.IsAsked); // The question to the store that the failure has set off.
                store.Passes(10); // About what a cycle takes on the real clock.
            }

            await ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);

            Assert.Equal(1, recoveries.Resumed);
        }

        /// <summary>
        /// A process that has not published for an hour, whose wake listener was well all the time. A restart of
        /// two seconds is then no outage: the listener knows that the store answered until just before it.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        public async Task AShortRestart_IsNoOutage_InAProcessThatOnlyListened(Provider provider)
        {
            await using var listener = new ListeningStore(provider);
            var harness = listener.Harness;
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);

            harness.Invoke("EnsureListenerStarted");
            await listener.AnswersAsync();
            store.Passes(3600);
            await listener.AnswersAsync();
            listener.Away = true;
            for (var failure = 1; failure <= 3; failure++)
            {
                await harness.Logger.WaitForAsync(listener.FailureLogged, occurrences: failure);
                store.Passes(1);
            }

            listener.Away = false;
            await listener.AnswersAsync();
            await ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);

            Assert.Equal(1, recoveries.Resumed);
        }

        /// <summary>
        /// The same server, and a listener that is answered all the time: with every response of every host, on
        /// a busy channel. Whether the store takes calls again is asked now and then, not at each answer: every
        /// question is one more attempt to connect to a server that has no connection to spare.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        public async Task AListenerThatIsAnsweredOften_DoesNotAskTheStoreEachTime(Provider provider)
        {
            await using var listener = new ListeningStore(provider);
            var harness = listener.Harness;
            harness.Invoke("EnsureListenerStarted");
            await listener.AnswersAsync();
            listener.TakesNoOtherCalls = true;
            await Assert.ThrowsAnyAsync<Exception>(() => ((IAsyncResponsePublisher)harness.Channel)
                .SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard)); // An ordinary call has failed.

            var asked = -listener.OtherCalls;
            var startedAt = Stopwatch.GetTimestamp();
            await listener.AnswersAsync(100);
            asked += listener.OtherCalls;
            var seconds = Stopwatch.GetElapsedTime(startedAt).TotalSeconds;

            Assert.True(asked <= 2 + seconds, $"Asked {asked} times in {seconds:F1} s."); // However long the hundred answers take here.
        }

        /// <summary>
        /// The listener's connection goes on working while the store takes no other one: it is out of
        /// connections, say. Nobody can renew a row then, so what the listener hears does not count.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        public async Task AListenerThatStillWorks_DoesNotHideThatEveryOtherCallFails(Provider provider)
        {
            await using var listener = new ListeningStore(provider);
            var harness = listener.Harness;
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            harness.Invoke("EnsureListenerStarted");
            await listener.AnswersAsync();
            Task PublishAsync() => ((IAsyncResponsePublisher)harness.Channel)
                .SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);

            listener.TakesNoOtherCalls = true;
            for (var i = 0; i < 6; i++)
            {
                Assert.IsNotType<RecoveryStateUnconfirmedException>(await Record.ExceptionAsync(PublishAsync)); // The driver's own failure.
                store.Passes(5);
                await listener.AnswersAsync();
            }

            listener.TakesNoOtherCalls = false;
            await AssertHeldAsync(harness, store);

            Assert.Equal(0, recoveries.Resumed);
        }

        /// <summary>
        /// The disk is full, or the database has been made read-only: it answers every count and takes no write.
        /// This process has no waiters. While the row of the one that waits, in another process, is valid, the
        /// response cannot be stored; then the row lapses, because it cannot be renewed either, and nobody
        /// seems to wait. The waiter is alive, so its callback must not run, however long this lasts. Before:
        /// it ran 20 seconds after the last insert that failed.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task WhileTheStoreTakesNoWrites_ALapsedRowProvesNothing(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new MessageTable(fixture) { TakesNoWrites = true };
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            var counted = 1L;
            SubscribersCounted(fixture, () => counted);
            Task PublishAsync() => ((IAsyncResponsePublisher)harness.Channel)
                .SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);

            for (var seconds = 0; seconds < 120; seconds += 5) // The transport delivers the response every five.
            {
                counted = seconds < 30 ? 1 : 0;
                Assert.NotNull(await Record.ExceptionAsync(PublishAsync));
                Assert.Equal(0, recoveries.Resumed);
                store.Passes(5);
            }

            // It takes writes again. The waiter's next heartbeat may still be on its way.
            table.TakesNoWrites = false;
            var publish = PublishAsync();
            await HeldAsync(store, publish);
            Assert.Equal(0, recoveries.Resumed);

            var heartbeats = table.Heartbeats;
            store.Passes(20);
            await publish;
            Assert.Equal(1, recoveries.Resumed); // Nobody has renewed the row, so this waiter is gone.
            Assert.Equal(heartbeats, table.Heartbeats); // Nothing has failed since, so nothing had to be tried.
        }

        /// <summary>
        /// The same database, and a process that has had nothing to store since it stopped taking writes: the
        /// row of the first wait it gets a response for has lapsed already. Nothing tells it that anything is
        /// wrong, so that callback runs. Then the registration cannot be removed, and from there on it knows.
        /// Before: the callback of every such wait ran.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ARegistrationThatCannotBeRemoved_ShowsThatTheStoreTakesNoWrites(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = new MessageTable(fixture) { TakesNoWrites = true };
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            harness.RecoveryState
                .Setup(registrations => registrations.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new TimeoutException("the disk is full"));
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            SubscribersCounted(fixture, () => 0L);
            Task PublishAsync(string correlationId) => ((IAsyncResponsePublisher)harness.Channel)
                .SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId).WaitAsync(HangGuard);

            await PublishAsync("the first one");
            Assert.Equal(1, recoveries.Resumed);

            for (var i = 0; i < 10; i++)
            {
                store.Passes(5);
                await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync("another one"));
            }

            Assert.Equal(1, recoveries.Resumed);
        }

        /// <summary>
        /// The login may store responses, and may not write to the table of the waiters. It cannot find out
        /// whether they can, so the time decides, as after any other outage: the callback runs late, not never.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ALoginThatMayNotWriteThere_StillRunsTheCallbackInTheEnd(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var table = new MessageTable(fixture) { TakesNoWrites = true };
            await using var recoveries = Recoveries.For(harness);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            var counted = 1L;
            SubscribersCounted(fixture, () => counted);
            Task PublishAsync() => ((IAsyncResponsePublisher)harness.Channel)
                .SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);
            for (var i = 0; i < 6; i++)
            {
                Assert.NotNull(await Record.ExceptionAsync(PublishAsync));
                store.Passes(5);
            }

            table.TakesNoWrites = false;
            fixture.Store!.SubscriberWrite = _ => throw new ScriptedRelationalStore.Fault(transient: false, "permission denied for table asyncresponse_channel_subscribers");
            counted = 0;
            var publish = PublishAsync();
            await HeldAsync(store, publish);
            Assert.Equal(0, recoveries.Resumed);
            store.Passes(20);
            await publish;

            Assert.Equal(1, recoveries.Resumed);
        }

        /// <summary>A live waiter in the publisher's own process needs no row to be known.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task RightAfterAnOutage_AWaiterOfTheSameProcess_StillGetsItsResponse(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(50));
            _ = new MessageTable(fixture);
            Registered(harness, RegistrationWithCallback());
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            store.IsAwayFor(35);
            await using var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");

            await ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "done" }, "corr").WaitAsync(HangGuard);

            Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
        }

        // ---------------------------------------------------------------- a stored response that is gone

        /// <summary>
        /// The stored response is gone when its publisher comes to take it back: a failover to a replica
        /// that never had it. Before: a claim that matched no row counted as "a waiter took it".
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb, false)]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.PostgreSql, true)]
        public async Task AStoredResponseThatIsGone_IsHandedBackToItsPublisher(Provider provider, bool withCallback)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(100), pollInterval: TimeSpan.FromMilliseconds(20));
            _ = new MessageTable(fixture) { LosesEveryRow = true };
            SubscribersCounted(fixture, () => 1L);
            Registered(harness, withCallback ? RegistrationWithCallback() : PlainRegistration());

            var failure = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(
                () => ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard));

            Assert.Equal("corr", failure.CorrelationId);
        }

        /// <summary>The claim comes too late because a waiter took the response just before it: delivered, as ever.</summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AResponseAWaiterTookJustBeforeTheDeadline_CountsAsDelivered(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(100), pollInterval: TimeSpan.FromMilliseconds(20));
            await using var recoveries = Recoveries.For(harness);
            var table = new MessageTable(fixture) { ClaimedByAWaiterAtOnce = true, HidesAcknowledgements = true };
            SubscribersCounted(fixture, () => 1L);
            Registered(harness, RegistrationWithCallback());

            await ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr").WaitAsync(HangGuard);

            Assert.Equal(0, recoveries.Resumed);
            Assert.Equal(1, table.RecoveryClaims);
        }

        // ---------------------------------------------------------------- delivery claims

        /// <summary>
        /// The first delivery claim went out on a dead pooled connection. Before: the response's executor
        /// waited for it as long as the driver did, 30 s on PostgreSQL and SQL Server and for good on
        /// MongoDB, and the publisher gave the waiter up meanwhile.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ADeliveryClaimThatNeverAnswers_IsMadeAgain(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, TimeSpan.FromMilliseconds(100));
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var claims = 0;
            var never = NewSignal();
            ServeOneResponse(fixture, startedAt, async () =>
            {
                if (Interlocked.Increment(ref claims) == 1)
                    await never.Task;
                return true;
            });

            try
            {
                harness.Invoke("EnsureListenerStarted");
                harness.Invoke("SignalDispatcher", "corr");
                // Well before the 30 s after which PostgreSQL's and SQL Server's drivers give up themselves.
                Assert.Same(completion.Task, await Task.WhenAny(completion.Task, Task.Delay(TimeSpan.FromSeconds(20))));
                Assert.Equal("live", (await completion.Task).Message);
            }
            finally
            {
                never.TrySetResult();
            }
        }

        /// <summary>
        /// The first claim is only slow, as on a replica set that waits for its majority, and the second one is
        /// slower still. Cancelling the first would start it over every time.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ADeliveryClaimThatIsOnlySlow_StillDelivers(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, TimeSpan.FromMilliseconds(100));
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var claims = 0;
            var slow = NewSignal();
            var never = NewSignal();
            ServeOneResponse(fixture, startedAt, async () =>
            {
                switch (Interlocked.Increment(ref claims))
                {
                    case 1:
                        await slow.Task;
                        return true;
                    case 2:
                        throw new IOException("this connection broke"); // Says nothing about the first claim.
                    default:
                        await never.Task;
                        return true;
                }
            });

            try
            {
                harness.Invoke("EnsureListenerStarted");
                harness.Invoke("SignalDispatcher", "corr");
                await UntilAsync(() => Volatile.Read(ref claims) >= 3);
                slow.TrySetResult();

                Assert.Equal("live", (await completion.Task.WaitAsync(HangGuard)).Message);
            }
            finally
            {
                slow.TrySetResult();
                never.TrySetResult();
            }
        }

        /// <summary>
        /// The channel stops while a claim is under way that never answers. No other claim is sent any more,
        /// and once the drain's time is up the waiter ends as indeterminate.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AStopWhileAClaimHangs_SendsNoOther_AndEndsIndeterminate(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            // A claim waits two seconds for its answer, and the drain is longer: a channel that still sent
            // others while it stops would send one within it.
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(4), pollInterval: TimeSpan.FromMilliseconds(50));
            harness.SetOption("DisposalDrainTimeout", TimeSpan.FromSeconds(4));
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var claims = 0;
            var claiming = NewSignal();
            var never = NewSignal();
            ServeOneResponse(fixture, startedAt, async () =>
            {
                Interlocked.Increment(ref claims);
                claiming.TrySetResult();
                await never.Task;
                return true;
            });

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "corr");
            await claiming.Task.WaitAsync(HangGuard);
            var disposal = harness.Channel.DisposeAsync().AsTask(); // The stop has begun when this returns.
            await Task.Delay(500); // A claim that was on its way then has arrived.
            var claimsBeforeTheStop = Volatile.Read(ref claims); // One, unless this machine took seconds to get here.
            try
            {
                await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => completion.Task.WaitAsync(HangGuard));
                Assert.Equal(claimsBeforeTheStop, Volatile.Read(ref claims));
            }
            finally
            {
                never.TrySetResult();
            }

            await disposal.WaitAsync(HangGuard);
        }

        /// <summary>
        /// The first claim still waits for its connection (on MongoDB: for the sequence number it needs) and a
        /// second one has been sent when the channel stops. The stop ends the first; the second may finish, and
        /// the waiter gets its response.
        /// </summary>
        [Fact]
        public async Task AStopWhileOneClaimWaitsAndAnotherWasSent_LetsTheSentOneFinish()
        {
            await using var fixture = GapFixture.Create(Provider.MongoDb, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            harness.SetOption("DisposalDrainTimeout", HangGuard);
            var draws = 0;
            var firstEnded = NewSignal();
            var counters = new Mock<IMongoCollection<BsonDocument>>();
            counters
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns<FilterDefinition<BsonDocument>, UpdateDefinition<BsonDocument>, FindOneAndUpdateOptions<BsonDocument, BsonDocument>, CancellationToken>(async (_, _, _, token) =>
                {
                    if (Interlocked.Increment(ref draws) == 1)
                    {
                        using var ended = token.Register(() => firstEnded.TrySetResult());
                        await Task.Delay(Timeout.InfiniteTimeSpan, token);
                    }

                    return new BsonDocument { ["_id"] = "ack_seq", ["seq"] = 7L };
                });
            SetField(harness.ChannelField("_store")!, "_counters", counters.Object);
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var sent = NewSignal();
            var answer = NewSignal();
            ServeOneResponse(fixture, startedAt, async () =>
            {
                sent.TrySetResult();
                await answer.Task;
                return true;
            });

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "corr");
            await sent.Task.WaitAsync(HangGuard);
            Assert.False(firstEnded.Task.IsCompleted, "The first claim was expected to be waiting still.");
            var disposal = harness.Channel.DisposeAsync().AsTask();
            await firstEnded.Task.WaitAsync(HangGuard);
            answer.TrySetResult();

            Assert.Equal("live", (await completion.Task.WaitAsync(HangGuard)).Message);
            await disposal.WaitAsync(HangGuard);
        }

        /// <summary>
        /// The claim that is made again after a lost reply settles what became of the first one, so a later
        /// stop finds nothing open: a waiter that still waits for its answer ends cancelled, like any other.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AClaimWhoseReplyWasLost_AndThatIsMadeAgain_LeavesNothingOpen(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, TimeSpan.FromMilliseconds(100));
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            var processed = NewSignal();
            harness.SetProcessHook(waiter, () => { processed.TrySetResult(); return Task.CompletedTask; }); // A progress message: it ends nothing.
            harness.AddSubscription("corr", waiter);
            var claims = 0;
            ServeOneResponse(fixture, startedAt, () => Interlocked.Increment(ref claims) == 1
                ? throw new IOException("applied, but the connection broke before the reply")
                : Task.FromResult(true));

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "corr");
            await processed.Task.WaitAsync(HangGuard);
            await harness.Channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.Task.WaitAsync(HangGuard));
            Assert.Equal(2, claims);
        }

        /// <summary>
        /// The server applied the claim, but its reply was lost, a moment before the stop. The response is
        /// acknowledged, so its publisher was told "delivered". Before: the waiter ended cancelled, which
        /// reads as "nothing was delivered", and a flow went back to waiting for a consumed answer.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AClaimWhoseReplyWasLost_ThenAStop_EndsIndeterminate(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            ServeAClaimWhoseReplyIsLost(fixture, startedAt);

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "corr");
            await UntilAsync(() => harness.BackpressureRescans.Count > 0); // The failed delivery asked for its rescan.
            await harness.Channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

            await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => completion.Task.WaitAsync(HangGuard));
        }

        /// <summary>The same when the wait's own timeout ends it before the database is back.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AClaimWhoseReplyWasLost_ThenTheWaitsTimeout_EndsIndeterminate(Provider provider)
        {
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var fixture = GapFixture.Create(provider, LongPoll, timeProvider: clock);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            fixture.Store!.SubscriptionStart = () => Task.FromResult((startedAt, 1L));
            ServeAClaimWhoseReplyIsLost(fixture, startedAt);

            await using var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr", timeout: TimeSpan.FromMinutes(1));
            await UntilAsync(() => harness.BackpressureRescans.Count > 0);
            clock.Advance(TimeSpan.FromMinutes(1));

            await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        }

        // ---------------------------------------------------------------- page reads

        /// <summary>
        /// A page read takes longer than the dispatch loop waits for it, and then answers. Before: the loop
        /// had thrown it away, and the read that replaced it took just as long.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ASlowPageRead_IsUsedWhenItAnswers_AfterTheLoopHasMovedOn_AndThenTheRowsStoredSince(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var delivered = 0;
            var waiter = harness.Subscription("corr", startedAt).Instance;
            harness.SetProcessHook(waiter, () => { Interlocked.Increment(ref delivered); return Task.CompletedTask; });
            harness.AddSubscription("corr", waiter);
            var reads = 0;
            var answer = NewSignal();
            OnPageRead(fixture, async () =>
            {
                switch (Interlocked.Increment(ref reads))
                {
                    case 2: // The only read that brings the first response.
                        await answer.Task;
                        return [new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt)];
                    case 3: // The next one brings what was stored while that read was under way.
                        return [new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt.AddMilliseconds(5))];
                    default:
                        return [];
                }
            });
            await PassOverAsync(harness, "corr");

            try
            {
                await PassThatLeavesItsReadBehindAsync(harness);
                // Nothing to do for the id while the read is under way.
                await PassOverAsync(harness, "corr").WaitAsync(HangGuard);
                Assert.Equal(2, Volatile.Read(ref reads));
                answer.TrySetResult();
                using var guard = new CancellationTokenSource(HangGuard);
                while (Volatile.Read(ref delivered) == 0)
                {
                    await Task.Delay(5, guard.Token);
                    await PassOverAsync(harness, "corr").WaitAsync(HangGuard);
                    await DrainAsync(harness, "corr");
                }
            }
            finally
            {
                answer.TrySetResult();
            }

            Assert.Equal(2, delivered); // In the one pass that took the late page.
        }

        /// <summary>
        /// The page read went out on a dead connection. It is read once more beside it, on another one, and
        /// the response arrives without the first read ever answering.
        /// </summary>
        [Theory]
        [InlineData(Provider.MongoDb)]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task APageReadThatNeverAnswers_IsReadAgainBesideIt(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, TimeSpan.FromMilliseconds(100), fullSweepInterval: TimeSpan.FromHours(1));
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            harness.MarkWakeListenerEstablished(); // Only a signal brings the loop back to the id.
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            var reads = 0;
            var never = NewSignal();
            OnPageRead(fixture, async () =>
            {
                if (Interlocked.Increment(ref reads) == 1)
                    await never.Task;
                return [new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt)];
            });

            try
            {
                harness.Invoke("EnsureListenerStarted");
                harness.Invoke("SignalDispatcher", "corr");

                Assert.Equal("live", (await completion.Task.WaitAsync(HangGuard)).Message);
            }
            finally
            {
                never.TrySetResult();
            }
        }

        /// <summary>
        /// A read that goes on without the loop answers with rows as they were before a new waiter registered.
        /// One of them has been taken by the earlier waiter since, and that is history for the new one.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ALatePage_IsNotUsedForAWaiterThatRegisteredMeanwhile(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var toTheFirst = 0;
            var toTheJoiner = 0;
            var first = harness.Subscription("corr", startedAt).Instance;
            harness.SetProcessHook(first, () => { Interlocked.Increment(ref toTheFirst); return Task.CompletedTask; });
            harness.AddSubscription("corr", first);
            var open = new ScriptedRelationalStore.Row(Guid.NewGuid(), "corr", LiveEnvelope, startedAt);
            fixture.Store!.Rows.Add(open with { AckedAtUtc = startedAt.AddMilliseconds(300), AckedSeq = 1 });
            var reads = 0;
            var answer = NewSignal();
            fixture.Store.Load = async _ =>
            {
                switch (Interlocked.Increment(ref reads))
                {
                    case 1:
                        return [];
                    case 2:
                        await answer.Task;
                        return [open];
                    default:
                        return [fixture.Store.Rows[0] with { EnvelopeJson = null }];
                }
            };
            await PassOverAsync(harness, "corr");
            await PassThatLeavesItsReadBehindAsync(harness);

            var joiner = harness.Subscription("corr", startedAt.AddMilliseconds(500), startedSeq: 2).Instance;
            harness.SetProcessHook(joiner, () => { Interlocked.Increment(ref toTheJoiner); return Task.CompletedTask; });
            harness.AddSubscription("corr", joiner);
            answer.TrySetResult();
            await PassOverAsync(harness, "corr").WaitAsync(HangGuard);
            await DrainAsync(harness, "corr");

            Assert.Equal(1, toTheFirst);
            Assert.Equal(0, toTheJoiner);
        }

        /// <summary>
        /// The oldest of an id's waiters leaves while a page is being read. What is read begins earlier than the
        /// others need, and holds everything they do.
        /// </summary>
        [Fact]
        public async Task ALatePage_IsStillUsed_WhenTheOldestWaiterHasLeftMeanwhile()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            var oldest = harness.Subscription("corr", startedAt.AddSeconds(-10)).Instance;
            harness.AddSubscription("corr", oldest);
            var waiter = harness.Subscription("corr", startedAt).Instance;
            var delivered = 0;
            harness.SetProcessHook(waiter, () => { Interlocked.Increment(ref delivered); return Task.CompletedTask; });
            harness.AddSubscription("corr", waiter);
            var reads = 0;
            var answer = NewSignal();
            OnPageRead(fixture, async () =>
            {
                if (Interlocked.Increment(ref reads) != 2)
                    return [];
                await answer.Task;
                return [new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt)];
            });
            await PassOverAsync(harness, "corr");
            await PassThatLeavesItsReadBehindAsync(harness);

            harness.Invoke("RemoveSubscription", "corr", (Guid)oldest.GetType().GetProperty("Id")!.GetValue(oldest)!);
            answer.TrySetResult();
            using var guard = new CancellationTokenSource(HangGuard);
            while (Volatile.Read(ref delivered) == 0 && Volatile.Read(ref reads) < 4)
            {
                await Task.Delay(5, guard.Token);
                await PassOverAsync(harness, "corr").WaitAsync(HangGuard);
                await DrainAsync(harness, "corr");
            }

            Assert.Equal(1, delivered); // Only that read brings the response.
        }

        /// <summary>Every read that goes on without the loop holds a connection, so there is an end to them.</summary>
        [Fact]
        public async Task PageReadsThatGoOnWithoutTheLoop_AreLimited()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            harness.AddWaiters("corr");
            var never = NewSignal();
            OnPageRead(fixture, async () =>
            {
                await never.Task;
                return [];
            });
            harness.SetChannelField("_lateReads", 8);

            try
            {
                await Assert.ThrowsAsync<TimeoutException>(() => PassOverAsync(harness, "corr").EndsAsync());

                Assert.Null(ScanOf(harness, "corr").GetType().GetField("LateRead")!.GetValue(ScanOf(harness, "corr")));
                Assert.Equal(8, harness.ChannelField("_lateReads"));
            }
            finally
            {
                never.TrySetResult();
            }
        }

        /// <summary>The whole confirmation timeout, less what the loop waited; doubled after each read that ran out of time.</summary>
        [Theory]
        [InlineData(5d, 0, 2.5d)]
        [InlineData(5d, 1, 7.5d)]
        [InlineData(5d, 4, 77.5d)]
        [InlineData(5d, 100, 77.5d)]
        [InlineData(10d, 0, 7.5d)] // The loop waits for 2.5 seconds at most.
        [InlineData(40d, 0, 37.5d)]
        [InlineData(1d, 0, 0d)] // The loop itself waits as long as the drivers do.
        public void LateReadLimit_GivesAPageTheWholeConfirmationTimeout(double confirmationSeconds, int lapsedReads, double expectedSeconds)
            => Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), LateReadLimit(TimeSpan.FromSeconds(confirmationSeconds), lapsedReads));

        /// <summary>The confirmation timeout is bounded only as a stored lifetime, far past what a timer accepts.</summary>
        [Fact]
        public void LateReadLimit_StaysWithinWhatATimerAccepts()
            => Assert.Equal(AsyncResponseChannelOptions.MaxTimerBackedTimeout, LateReadLimit(TimeSpan.FromDays(3650), 4));

        private static TimeSpan LateReadLimit(TimeSpan confirmationTimeout, int lapsedReads)
            => (TimeSpan)typeof(MongoDbAsyncResponseChannel).BaseType!
                .GetMethod("LateReadLimit", BindingFlags.Static | BindingFlags.NonPublic)!
                .Invoke(null, [confirmationTimeout, lapsedReads])!;

        // ---------------------------------------------------------------- a waiter that joins

        /// <summary>
        /// A second waiter joins an id with a long history. It can only be given rows created from one
        /// second before its own start on. Before: the whole retained history was read again for it, ahead
        /// of every new row of the id.
        /// </summary>
        [Fact]
        public async Task AJoiningWaiter_DoesNotMakeTheWholeHistoryBeReadAgain()
        {
            const int history = 1000;
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var harness = Harness.Create(Provider.MongoDb, false, LongPoll, timeProvider: clock);
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromHours(1));
            var started = clock.GetUtcNow();
            var rows = Enumerable.Range(0, history).Select(i =>
            {
                var row = HistoryRow(started, 0);
                row.CreatedAtUtc = started.AddSeconds(i).UtcDateTime;
                row.AckedAtUtc = started.AddSeconds(i).AddMilliseconds(5).UtcDateTime;
                return row;
            }).ToList();
            var first = harness.Subscription("corr", started).Instance;
            harness.SetProcessHook(first, () => Task.CompletedTask);
            harness.AddSubscription("corr", first);
            var reads = new List<int>();
            ServeHistory(harness, rows, reads);
            do
            {
                await SweepAndDrainAsync(harness);
            }
            while (!harness.ForwardCursor("corr").CaughtUp);
            reads.Clear();

            var joiner = harness.Subscription("corr", started.AddSeconds(history)).Instance;
            harness.SetProcessHook(joiner, () => Task.CompletedTask);
            harness.AddSubscription("corr", joiner);
            await SweepAndDrainAsync(harness);

            Assert.True(reads.Sum() <= 5, $"{reads.Sum()} rows were read again for a waiter that can be given one of them.");
        }

        /// <summary>
        /// What the joiner is entitled to still reaches it: a response stored moments before it joined,
        /// also one that is waiting in the executor for the waiter that was there first.
        /// </summary>
        [Fact]
        public async Task AJoiningWaiter_GetsTheResponsesOfTheLastSecond_AlsoOnesAlreadyQueued()
        {
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var harness = Harness.Create(Provider.MongoDb, false, LongPoll, timeProvider: clock);
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromHours(1));
            var started = clock.GetUtcNow();
            var joinedAt = started.AddSeconds(100);
            MongoChannelMessageDocument OpenRow(DateTimeOffset createdAt)
            {
                var row = HistoryRow(createdAt, 0);
                row.AckedAtUtc = null;
                return row;
            }

            var rows = Enumerable.Range(0, 50).Select(i => HistoryRow(started, i)).ToList();
            var toTheFirst = 0;
            var toTheJoiner = 0;
            var first = harness.Subscription("corr", started).Instance;
            harness.SetProcessHook(first, () => { Interlocked.Increment(ref toTheFirst); return Task.CompletedTask; });
            harness.AddSubscription("corr", first);
            ServeHistory(harness, rows, []);
            await SweepAndDrainAsync(harness);
            Assert.Equal(50, toTheFirst);

            rows.Add(OpenRow(joinedAt.AddMilliseconds(-900)));
            rows.Add(OpenRow(joinedAt.AddMilliseconds(-10)));
            var release = await OccupyExecutorAsync(harness, "corr");
            try
            {
                await PassOverAsync(harness, "corr"); // Both are queued for the first waiter alone.
                var joiner = harness.Subscription("corr", joinedAt).Instance;
                harness.SetProcessHook(joiner, () => { Interlocked.Increment(ref toTheJoiner); return Task.CompletedTask; });
                harness.AddSubscription("corr", joiner);
                await PassOverAsync(harness, "corr");
            }
            finally
            {
                release.TrySetResult();
            }

            await DrainAsync(harness, "corr");
            Assert.Equal(52, toTheFirst);
            Assert.Equal(2, toTheJoiner);
        }

        // ---------------------------------------------------------------- the heartbeat

        /// <summary>
        /// More waiters than one heartbeat call renews, and calls that fail although the rows are written.
        /// Before: the first failing call ended the round, every round began with the same thousand rows,
        /// and the other waiters counted as dead 30 s later.
        /// </summary>
        [Fact]
        public async Task AHeartbeatCallThatFails_DoesNotKeepTheOtherRowsFromBeingRenewed()
        {
            const int waiters = 2500;
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.AddWaiters(Enumerable.Range(0, waiters).Select(i => $"corr-{i}").ToArray());
            var renewed = new ConcurrentDictionary<string, byte>();
            var calls = 0;
            var enough = NewSignal();
            var arguments = new RenderArgs<MongoChannelSubscriberDocument>(
                BsonSerializer.LookupSerializer<MongoChannelSubscriberDocument>(), BsonSerializer.SerializerRegistry);
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((IEnumerable<WriteModel<MongoChannelSubscriberDocument>> writes, BulkWriteOptions _, CancellationToken _) =>
                {
                    foreach (var write in writes.Cast<UpdateOneModel<MongoChannelSubscriberDocument>>())
                        renewed.TryAdd(write.Filter.Render(arguments)["_id"].AsString, 0);
                    if (Interlocked.Increment(ref calls) >= 9)
                        enough.TrySetResult();
                    return Task.FromException<BulkWriteResult<MongoChannelSubscriberDocument>>(new MongoException("waiting for replication timed out"));
                });

            harness.Invoke("EnsureListenerStarted");
            await enough.Task.WaitAsync(HangGuard);

            Assert.Equal(waiters, renewed.Count);
        }

        /// <summary>
        /// A subscriber row lives for seconds and is written again before that, so its renewal does not wait
        /// for the replica set's majority. Before: it did, and on a set with a secondary down every call
        /// ended in an error after ten seconds although the primary had renewed the rows.
        /// </summary>
        [Fact]
        public async Task MongoDb_TheHeartbeatAsksForThePrimaryAlone()
        {
            var majority = new Mock<IMongoCollection<MongoChannelSubscriberDocument>>(MockBehavior.Loose);
            var primary = new Mock<IMongoCollection<MongoChannelSubscriberDocument>>(MockBehavior.Loose);
            majority.Setup(collection => collection.WithReadPreference(It.IsAny<ReadPreference>())).Returns(majority.Object);
            majority
                .Setup(collection => collection.WithWriteConcern(It.IsAny<WriteConcern>()))
                .Returns((WriteConcern concern) => concern.W == WriteConcern.W1.W ? primary.Object : majority.Object);
            var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithCounters();
            database.WithLooseCollection<MongoRecoveryStateDocument>();
            database.WithLooseCollection<MongoChannelMessageDocument>();
            database
                .Setup(db => db.GetCollection<MongoChannelSubscriberDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
                .Returns(majority.Object);
            var store = new MongoDbChannelStore(
                database.Object,
                Options.Create(new MongoDbAsyncResponseChannelOptions { AutoCreateIndexes = false, UseOwnershipLedger = false }));

            await store.HeartbeatSubscribersAsync("instance", [("corr", Guid.NewGuid())], TimeSpan.FromSeconds(30), CancellationToken.None);

            primary.Verify(collection => collection.BulkWriteAsync(
                It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                It.IsAny<BulkWriteOptions>(),
                It.IsAny<CancellationToken>()), Times.Once);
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

        /// <summary>Waits until the publish waits for the time after an outage to pass, and fails when it has ended instead.</summary>
        private static async Task HeldAsync(Round69DbChannelOutageTests.WatchedStore store, Task publish)
        {
            await UntilAsync(() => publish.IsCompleted || store.IsWaitedOn);
            Assert.False(publish.IsCompleted, $"The publish has ended: {publish.Exception?.InnerException?.Message ?? "it was accepted"}");
        }

        /// <summary>A publish for "corr" waits for that time to pass. It is cancelled again.</summary>
        private static async Task AssertHeldAsync(Harness harness, Round69DbChannelOutageTests.WatchedStore store)
        {
            using var caller = new CancellationTokenSource();
            var publish = ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr", caller.Token);
            await HeldAsync(store, publish);
            await caller.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish.WaitAsync(HangGuard));
        }

        /// <summary>One targeted pass, as a wake for the id starts it.</summary>
        private static Task PassOverAsync(Harness harness, string correlationId)
            => harness.InvokeAsync("DispatchPendingMessagesAsync", new HashSet<string>(StringComparer.Ordinal) { correlationId }, CancellationToken.None);

        /// <summary>What <c>CreateResponseWaiter</c> stores for a wait without recovery callbacks.</summary>
        private static RecoveryState PlainRegistration() => new()
        {
            CorrelationId = "corr",
            RegistrationId = Guid.NewGuid(),
            RegisteredAtUtc = DateTime.UtcNow,
            PayloadTypeFullName = typeof(OperationResult).FullName
        };

        private static RecoveryState RegistrationWithCallback()
        {
            static ReflectionCallDto Call(string method) => new()
            {
                ServiceInterfaceFullName = typeof(IRecoveredFlow).FullName!,
                MethodName = method,
                Params = []
            };
            var registration = PlainRegistration();
            registration.ResumeCallback = Call(nameof(IRecoveredFlow.ResumeAsync));
            registration.FailureCallback = Call(nameof(IRecoveredFlow.FailAsync));
            return registration;
        }

        private static void Registered(Harness harness, params RecoveryState[] registrations)
            => harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(registrations);

        /// <summary>What every look at the registrations finds; it may throw.</summary>
        private static void RegistrationsLookedUp(Harness harness, Func<RecoveryState[]> look)
            => harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await Task.Yield();
                    return look();
                });

        /// <summary>
        /// Publishes a progress message that keeps the waiter busy for longer than the confirmation timeout, and
        /// behind it the final answer. Returns how often the waiter was given that once it was free again.
        /// </summary>
        private static async Task<int> AnswersThatReachABusyWaitAsync(Harness harness, bool failed)
        {
            var busy = NewSignal();
            var finish = NewSignal();
            var answers = 0;
            await using var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>(
                "corr",
                async response =>
                {
                    if (response.Status == OperationStatus.Completed)
                    {
                        Interlocked.Increment(ref answers);
                        return true;
                    }

                    busy.TrySetResult();
                    await finish.Task;
                    return false;
                });
            var publisher = (IAsyncResponsePublisher)harness.Channel;
            Task behindTheAnswer;
            try
            {
                harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20)); // Taken in time on any machine.
                await publisher.SetResponse(new OperationResult { Status = OperationStatus.Running }, "corr").WaitAsync(HangGuard);
                await busy.Task.WaitAsync(HangGuard);
                harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(300), pollInterval: TimeSpan.FromMilliseconds(20)); // Never taken in time.
                await (failed
                    ? publisher.SetException(new InvalidOperationException("the job failed"), "corr")
                    : publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "done" }, "corr")).WaitAsync(HangGuard);
                behindTheAnswer = await QueueMarkerAsync(harness);
            }
            finally
            {
                finish.TrySetResult();
            }

            await behindTheAnswer.WaitAsync(HangGuard);
            if (!waiter.ResponseTask.IsCompleted)
                return 0;
            if (!failed)
            {
                Assert.Equal("done", (await waiter.ResponseTask).Message);
                return Volatile.Read(ref answers);
            }

            Assert.Equal("the job failed", (await Assert.ThrowsAsync<Exception>(() => waiter.ResponseTask)).Message);
            return 1; // A failure ends the wait without asking the predicate.
        }

        /// <summary>Queues an item behind everything the id's executor holds; the task returned ends when it runs.</summary>
        private static async Task<Task> QueueMarkerAsync(Harness harness)
        {
            var ran = NewSignal();
            Assert.True(await harness.Executors.EnqueueAsync(harness.ChannelName("corr"), () => { ran.TrySetResult(); return Task.CompletedTask; }));
            return ran.Task;
        }

        /// <summary>What every subscriber count answers; <c>null</c> is a store that is away.</summary>
        private static void SubscribersCounted(GapFixture fixture, Func<long?> count)
        {
            if (fixture.Store is { } store)
            {
                store.Count = _ => count() is { } counted ? Task.FromResult(counted) : throw new ScriptedRelationalStore.Fault(transient: true, "the database is away");
                return;
            }

            fixture.Harness.MongoSubscribers!
                .Setup(collection => collection.CountDocumentsAsync(
                    It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(),
                    It.IsAny<CountOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => count() is { } counted ? Task.FromResult(counted) : Task.FromException<long>(new TimeoutException("server selection timed out")));
        }

        /// <summary>Every page read is answered by <paramref name="read"/>.</summary>
        private static void OnPageRead(GapFixture fixture, Func<Task<IReadOnlyList<ScriptedRelationalStore.Row>>> read)
        {
            if (fixture.Store is { } store)
            {
                store.Load = _ => read();
                return;
            }

            fixture.Harness.MongoMessages!
                .Setup(collection => collection.FindAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async () => Cursor<MongoChannelMessageDocument>([.. (await read()).Select(ToDocument)]));
            fixture.Harness.MongoMessages
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(new MongoChannelMessageDocument());
        }

        private static MongoChannelMessageDocument ToDocument(ScriptedRelationalStore.Row row)
        {
            var document = Stored(row.Id, row.CorrelationId, row.CreatedAtUtc);
            document.EnvelopeJson = row.EnvelopeJson;
            document.AckedAtUtc = row.AckedAtUtc?.UtcDateTime;
            document.AckedSeq = row.AckedSeq;
            return document;
        }

        /// <summary>
        /// The store holds one response for "corr", and each delivery claim runs <paramref name="claim"/>.
        /// While <paramref name="away"/> says so, every page read fails.
        /// </summary>
        private static void ServeOneResponse(GapFixture fixture, DateTimeOffset createdAt, Func<Task<bool>> claim, Func<bool>? away = null)
        {
            var row = new ScriptedRelationalStore.Row(Guid.NewGuid(), "corr", LiveEnvelope, createdAt);
            OnPageRead(fixture, () => away?.Invoke() == true
                ? throw (Exception)(fixture.Store is null ? new MongoException("the database is away") : new ScriptedRelationalStore.Fault(transient: true))
                : Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>([row]));
            if (fixture.Store is { } store)
            {
                store.ClaimForDelivery = _ => claim();
                return;
            }

            fixture.Harness.MongoMessages!
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async () => await claim() ? ToDocument(row) : null!);
        }

        /// <summary>
        /// One response, whose delivery claim breaks the connection before its reply. The database then
        /// stays away: were the row read again, a second claim would settle what became of the first.
        /// </summary>
        private static void ServeAClaimWhoseReplyIsLost(GapFixture fixture, DateTimeOffset createdAt)
        {
            var away = 0;
            ServeOneResponse(
                fixture,
                createdAt,
                claim: () =>
                {
                    Volatile.Write(ref away, 1);
                    throw new IOException("applied, but the connection broke before the reply");
                },
                away: () => Volatile.Read(ref away) == 1);
        }

        /// <summary>
        /// A pass whose page read does not answer. The loop gives up waiting for it after a second, half of the
        /// confirmation timeout the pass begins with, and the read goes on. When a second one is due, and when
        /// the first is cut off, counts from then and from the timeout that is set by then: an hour, so that
        /// nothing the test does next depends on the speed of the machine.
        /// </summary>
        private static async Task PassThatLeavesItsReadBehindAsync(Harness harness)
        {
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            var pass = PassOverAsync(harness, "corr");
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromHours(1), pollInterval: TimeSpan.FromMilliseconds(50));
            await Assert.ThrowsAsync<TimeoutException>(() => pass.EndsAsync());
        }

        /// <summary>The correlation id's dispatch scan (its cursor state), which exists once a pass has visited it.</summary>
        private static object ScanOf(Harness harness, string correlationId)
        {
            var table = harness.ChannelField("_dispatchScans")!;
            var arguments = new object?[] { harness.Subscriptions[correlationId]!, null };
            Assert.True((bool)table.GetType().GetMethod("TryGetValue")!.Invoke(table, arguments)!, $"No dispatch scan for {correlationId} yet.");
            return arguments[1]!;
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

        /// <summary>The flow behind a recovery callback.</summary>
        public interface IRecoveredFlow
        {
            Task ResumeAsync();

            Task FailAsync();
        }

        /// <summary>Counts the recovery callbacks the harness's channel runs.</summary>
        private sealed class Recoveries : IRecoveredFlow, IAsyncDisposable
        {
            private int _resumed;
            private int _failed;
            private ServiceProvider _services = null!;

            public int Resumed => Volatile.Read(ref _resumed);

            public int Failed => Volatile.Read(ref _failed);

            public static Recoveries For(Harness harness)
            {
                var recoveries = new Recoveries();
                recoveries._services = new ServiceCollection().AddSingleton<IRecoveredFlow>(recoveries).BuildServiceProvider();
                harness.SetChannelField(
                    "_lostSubscriberDispatcher",
                    new LostSubscriberCallbackDispatcher(
                        recoveries._services.GetRequiredService<IServiceScopeFactory>(), new AsyncResponseContextPropagation([]), NullLogger.Instance));
                return recoveries;
            }

            public Task ResumeAsync()
            {
                Interlocked.Increment(ref _resumed);
                return Task.CompletedTask;
            }

            public Task FailAsync()
            {
                Interlocked.Increment(ref _failed);
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => _services.DisposeAsync();
        }

        /// <summary>
        /// The message table (collection) as the database keeps it: what was stored, and that of a row's two
        /// claims the first one wins.
        /// </summary>
        private sealed class MessageTable
        {
            private readonly GapFixture _fixture;
            private readonly ConcurrentDictionary<Guid, string> _owners = new();
            private readonly ConcurrentDictionary<Guid, MongoChannelMessageDocument> _documents = new();
            private readonly ConcurrentQueue<string> _envelopes = new();
            private int _recoveryClaims;
            private int _heartbeats;

            public MessageTable(GapFixture fixture)
            {
                _fixture = fixture;
                if (fixture.Store is { } store)
                {
                    store.ClaimForDelivery = id => Task.FromResult(Take(id, "waiter"));
                    store.ClaimForRecovery = id => Task.FromResult(TakeForRecovery(id));
                    store.IsAcknowledged = id => Task.FromResult<bool?>(LosesEveryRow ? null : IsAcknowledged(id));
                    store.Exists = _ => Task.FromResult(!LosesEveryRow);
                    store.Insert = (_, _) => TakesNoWrites ? throw DiskIsFull() : Task.FromResult<DateTimeOffset?>(ScriptedRelationalStore.Now());
                    store.SubscriberWrite = _ => TakesNoWrites ? throw DiskIsFull() : Task.CompletedTask;
                    return;
                }

                ServeMongo(fixture.Harness.MongoMessages!);
                fixture.Harness.MongoSubscribers!
                    .Setup(collection => collection.BulkWriteAsync(
                        It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                        It.IsAny<BulkWriteOptions>(),
                        It.IsAny<CancellationToken>()))
                    .Returns(() =>
                    {
                        Interlocked.Increment(ref _heartbeats);
                        return TakesNoWrites
                            ? Task.FromException<BulkWriteResult<MongoChannelSubscriberDocument>>(DiskIsFull())
                            : Task.FromResult<BulkWriteResult<MongoChannelSubscriberDocument>>(null!);
                    });
            }

            /// <summary>What a database that takes no writes answers one with.</summary>
            private Exception DiskIsFull() => _fixture.Store is null
                ? new TimeoutException("no writable server")
                : new ScriptedRelationalStore.Fault(transient: true, "the disk is full");

            /// <summary>A waiter in another process claims every response as soon as it is stored.</summary>
            public bool ClaimedByAWaiterAtOnce { get; init; }

            /// <summary>The acknowledgement poll does not see that claim yet.</summary>
            public bool HidesAcknowledgements { get; init; }

            /// <summary>What was stored is not there any more.</summary>
            public bool LosesEveryRow { get; init; }

            /// <summary>Nothing can be stored, and no waiter can renew its row. Counts are answered.</summary>
            public bool TakesNoWrites { get; set; }

            /// <summary>How often a waiter's row was to be renewed.</summary>
            public int Heartbeats => _fixture.Store?.Ran("heartbeat") ?? Volatile.Read(ref _heartbeats);

            public int RecoveryClaims => Volatile.Read(ref _recoveryClaims);

            public IReadOnlyList<string> Envelopes => _fixture.Store?.StoredEnvelopes ?? [.. _envelopes];

            private bool IsAcknowledged(Guid id)
                => !HidesAcknowledgements && (ClaimedByAWaiterAtOnce || (_owners.TryGetValue(id, out var owner) && owner == "waiter"));

            private bool Take(Guid id, string claimant) => !LosesEveryRow && _owners.GetOrAdd(id, claimant) == claimant;

            private bool TakeForRecovery(Guid id)
            {
                Interlocked.Increment(ref _recoveryClaims);
                return !ClaimedByAWaiterAtOnce && Take(id, "recovery");
            }

            private void ServeMongo(Mock<IMongoCollection<MongoChannelMessageDocument>> messages)
            {
                var arguments = new RenderArgs<MongoChannelMessageDocument>(
                    BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry);
                static Guid IdOf(BsonDocument filter) => filter["_id"].AsBsonBinaryData.ToGuid(GuidRepresentation.Standard);

                messages
                    .Setup(collection => collection.FindOneAndUpdateAsync(
                        It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                        It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                        It.IsAny<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                        It.IsAny<CancellationToken>()))
                    .Returns((FilterDefinition<MongoChannelMessageDocument> filter, UpdateDefinition<MongoChannelMessageDocument> update, FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> options, CancellationToken _) =>
                    {
                        var rendered = filter.Render(arguments);
                        var id = IdOf(rendered);
                        if (options.IsUpsert)
                        {
                            if (TakesNoWrites)
                                return Task.FromException<MongoChannelMessageDocument>(DiskIsFull());

                            var envelope = update.Render(arguments).AsBsonArray[0]["$set"]["envelope_json"]["$literal"].AsString;
                            _envelopes.Enqueue(envelope);
                            var document = Stored(id, "corr", DateTimeOffset.UtcNow);
                            document.EnvelopeJson = envelope;
                            _documents[id] = document;
                            return Task.FromResult(document);
                        }

                        // Only the delivery claim asks that recovery has not claimed the document.
                        var won = rendered.Contains("recovery_claimed") ? Take(id, "waiter") : TakeForRecovery(id);
                        return Task.FromResult(won ? _documents[id] : null!);
                    });
                messages
                    .Setup(collection => collection.FindAsync(
                        It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                        It.IsAny<FindOptions<MongoChannelMessageDocument, DateTime?>>(),
                        It.IsAny<CancellationToken>()))
                    .Returns((FilterDefinition<MongoChannelMessageDocument> filter, FindOptions<MongoChannelMessageDocument, DateTime?> _, CancellationToken _) =>
                        Task.FromResult(Cursor<DateTime?>(!LosesEveryRow && IsAcknowledged(IdOf(filter.Render(arguments))) ? [DateTime.UtcNow] : [])));
                messages
                    .Setup(collection => collection.FindAsync(
                        It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                        It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                        It.IsAny<CancellationToken>()))
                    .Returns((FilterDefinition<MongoChannelMessageDocument> filter, FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> _, CancellationToken _) =>
                    {
                        // A page read asks for the correlation id; its rows are not needed, because the publisher hands them over itself.
                        var rendered = filter.Render(arguments);
                        return Task.FromResult(Cursor<MongoChannelMessageDocument>(
                            !LosesEveryRow && rendered.Contains("_id") && _documents.TryGetValue(IdOf(rendered), out var document) ? [document] : []));
                    });
            }
        }

        /// <summary>
        /// A database whose wake listener works: PostgreSQL delivers the notifications it is sent, and MongoDB
        /// answers every read of the change stream, with nothing new. Counts find no waiter.
        /// </summary>
        private sealed class ListeningStore : IAsyncDisposable
        {
            private static readonly TimeSpan Rhythm = TimeSpan.FromMilliseconds(20);
            private readonly FakePostgresWireServer? _server;
            private int _answers;
            private int _otherCalls;
            private bool _away;
            private bool _takesNoOtherCalls;

            public ListeningStore(Provider provider)
            {
                if (provider == Provider.PostgreSql)
                {
                    _server = new FakePostgresWireServer { Respond = (_, sql) => Task.FromResult(AnswerTo(sql)) };
                    Harness = Harness.Create(provider, failing: false, LongPoll, postgreSqlConnectionString: _server.ConnectionString());
                    Harness.MarkStoreCreated();
                    ((PostgreSqlChannelSql)Harness.ChannelField("_store")!).ListenLivenessInterval = Rhythm;
                    return;
                }

                Harness = Harness.Create(provider, failing: false, LongPoll, useChangeStreams: true);
                var stream = new Mock<IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>>>();
                stream.Setup(cursor => cursor.Current).Returns([]);
                stream.Setup(cursor => cursor.MoveNextAsync(It.IsAny<CancellationToken>())).Returns(async (CancellationToken token) =>
                {
                    await Task.Delay(Rhythm, token);
                    if (Away)
                        throw new TimeoutException("the server is gone");
                    Interlocked.Increment(ref _answers);
                    return true;
                });
                Harness.MongoMessages!
                    .Setup(collection => collection.WatchAsync(
                        It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>>>(),
                        It.IsAny<ChangeStreamOptions>(),
                        It.IsAny<CancellationToken>()))
                    .Returns(() => Away
                        ? Task.FromException<IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>>>(new TimeoutException("the server is gone"))
                        : Task.FromResult(stream.Object));
                Harness.MongoSubscribers!
                    .Setup(collection => collection.CountDocumentsAsync(
                        It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(),
                        It.IsAny<CountOptions>(),
                        It.IsAny<CancellationToken>()))
                    .Returns(() =>
                    {
                        Interlocked.Increment(ref _otherCalls);
                        return Away || TakesNoOtherCalls ? Task.FromException<long>(new TimeoutException("server selection timed out")) : Task.FromResult(0L);
                    });
            }

            public Harness Harness { get; }

            public string FailureLogged => _server is null ? "MongoDB change-stream loop failed" : "PostgreSQL LISTEN loop failed";

            /// <summary>The database does not answer at all.</summary>
            public bool Away
            {
                get => Volatile.Read(ref _away);
                set => Volatile.Write(ref _away, value);
            }

            /// <summary>It answers the listener alone.</summary>
            public bool TakesNoOtherCalls
            {
                get => Volatile.Read(ref _takesNoOtherCalls);
                set => Volatile.Write(ref _takesNoOtherCalls, value);
            }

            /// <summary>The calls of others that have reached the database, whatever became of them.</summary>
            public int OtherCalls => Volatile.Read(ref _otherCalls);

            /// <summary>Waits until the listener has had <paramref name="count"/> answers that were given from now on, and has dealt with them.</summary>
            public async Task AnswersAsync(int count = 1)
            {
                var enough = Volatile.Read(ref _answers) + 2; // One may be on its way; the last one follows what the one before it led to.
                for (var answer = 0; answer < count; answer++)
                {
                    enough++;
                    await UntilAsync(() => Volatile.Read(ref _answers) >= enough);
                }
            }

            public async ValueTask DisposeAsync()
            {
                await Harness.DisposeAsync();
                if (_server is not null)
                    await _server.DisposeAsync();
            }

            private FakePostgresWireServer.Reply AnswerTo(string sql)
            {
                var listening = sql.StartsWith("NOTIFY", StringComparison.Ordinal) || sql.Contains("LISTEN", StringComparison.Ordinal);
                if (!listening)
                    Interlocked.Increment(ref _otherCalls);
                if (Away || (TakesNoOtherCalls && !listening))
                    return FakePostgresWireServer.Reply.Close();
                if (listening)
                    Interlocked.Increment(ref _answers);
                return FakePostgresWireServer.Reply.CompleteEchoingNotify(sql);
            }
        }
    }
}
