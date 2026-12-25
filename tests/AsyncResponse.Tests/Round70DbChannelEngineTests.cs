using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver;
using Moq;
using Npgsql;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

public sealed partial class DbChannelSharedCoverageTests
{
    /// <summary>
    /// The engine that the PostgreSQL, SQL Server and MongoDB channels share: who gets a response that no recovery
    /// callback takes, how long a publish waits for a waiter after the database was away, and what a silent store
    /// call or a slow clean-up of one waiter costs the others. Nested only to reach the shared harness.
    /// </summary>
    public sealed class Round70DbChannelEngineTests
    {
        private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        // ---------------------------------------------------------------- a response that no callback takes

        /// <summary>
        /// The waiter works on "part 1" for longer than the confirmation timeout when "part 2" is published. Its wait
        /// has recovery callbacks, but none of them takes a progress message, so the waiter still gets it, and once.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ProgressBehindABusyPredicate_ReachesTheLiveWaiter_ThoughItsWaitHasCallbacks(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var claims = new Claims(fixture.Store!);
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            await using var waiter = await BusyWaiter.StartAsync(harness);

            await PublishAsync(harness, OperationStatus.Running, "part 2").WaitAsync(HangGuard);
            await waiter.FreeAsync();
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);
            await waiter.Response.WaitAsync(HangGuard);

            Assert.Equal(["part 1", "part 2", "done"], waiter.Seen);
            Assert.Equal(1, claims.Recovery);
            Assert.Equal(0, flow.Resumed + flow.Failed);
        }

        /// <summary>
        /// Behind the busy predicate comes a failure, or a response that says the job failed, and only a resume
        /// callback is registered. Nothing registered can take either, and the live waiter does.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, true)]
        [InlineData(Provider.PostgreSql, false)]
        public async Task AFailureBehindABusyPredicate_ReachesTheLiveWaiter_WhenOnlyAResumeCallbackIsRegistered(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            _ = new Claims(fixture.Store!);
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: false));
            await using var waiter = await BusyWaiter.StartAsync(harness);

            await PublishFailureAsync(harness, asException).WaitAsync(HangGuard);
            await waiter.FreeAsync();

            Assert.True(waiter.Response.IsCompleted, "The failure never reached the live waiter.");
            Assert.Equal(
                "the job failed",
                asException ? (await Assert.ThrowsAsync<Exception>(() => waiter.Response)).Message : (await waiter.Response).Message);
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>
        /// The same failure when no subscriber row is left. The waiter may only be cut off, and nobody else can take
        /// it, so it is stored, and its publisher does not wait.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, false)]
        public async Task AFailureThatNoCallbackTakes_IsStored_WhenNoSubscriberRowIsLeft(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromHours(1), pollInterval: TimeSpan.FromMinutes(1));
            var claims = new Claims(fixture.Store!);
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: false));

            await PublishFailureAsync(harness, asException).WaitAsync(HangGuard);

            Assert.Contains("the job failed", Assert.Single(fixture.Store!.StoredEnvelopes), StringComparison.Ordinal);
            Assert.Equal(0, claims.Recovery + flow.Resumed);
        }

        /// <summary>
        /// Nobody is counted for a wait without callbacks, so its responses are only stored, one right after the other. The
        /// waiter takes them in the order of the server's times, and that clock stands still for up to 16 ms at a time: two
        /// with the same time would be in no order.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ResponsesThatAreOnlyStored_GetDifferentTimes_FromAClockThatTicks(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            Registered(harness, Registration(resume: false, failure: false));
            var times = new ConcurrentQueue<DateTimeOffset>();
            fixture.Store!.Insert = (_, _) =>
            {
                var now = DateTimeOffset.UtcNow;
                times.Enqueue(now.AddTicks(-(now.Ticks % TimeSpan.FromMilliseconds(16).Ticks)));
                return Task.FromResult<DateTimeOffset?>(times.Last());
            };

            for (var part = 1; part <= 6; part++)
                await PublishAsync(harness, OperationStatus.Running, $"part {part}").WaitAsync(HangGuard);

            Assert.Equal(6, times.Count);
            Assert.Equal(times.Distinct(), times);
        }

        /// <summary>
        /// The wait that a failure was stored for ends without it, and the application tries again under the same id. The
        /// second wait registers while the publisher still waits for the first. No callback takes the failure, and it is
        /// not stored anew: the second wait would be given the error of the first.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, true)]
        [InlineData(Provider.PostgreSql, false)]
        public async Task AFailureOfAnEarlierWait_IsNotStoredForTheNextOneOfItsId(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(300), pollInterval: TimeSpan.FromMilliseconds(20));
            var claims = new Claims(fixture.Store!);
            fixture.Store!.Count = _ => Task.FromResult(1L);
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, RegisteredLater(Registration(resume: true, failure: false)));

            await PublishFailureAsync(harness, asException).WaitAsync(HangGuard);

            Assert.Single(fixture.Store.StoredEnvelopes);
            Assert.Equal(1, claims.Recovery);
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>
        /// The same when the first look at the registrations fails, so that the response is claimed, and the second one
        /// finds a later wait without any callback.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, false)]
        public async Task AResponseOfAnEarlierWait_IsNotStoredForALaterOneWithoutCallbacks(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(300), pollInterval: TimeSpan.FromMilliseconds(20));
            var claims = new Claims(fixture.Store!);
            fixture.Store!.Count = _ => Task.FromResult(1L);
            harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(() => claims.Recovery == 0
                    ? Task.FromException<IReadOnlyList<RecoveryState>>(new TimeoutException("the database is away"))
                    : Task.FromResult<IReadOnlyList<RecoveryState>>([RegisteredLater(Registration(resume: false, failure: false))]));

            await PublishFailureAsync(harness, asException).WaitAsync(HangGuard);

            Assert.Single(fixture.Store.StoredEnvelopes);
            Assert.Equal(1, claims.Recovery);
        }

        /// <summary>Progress that comes while nobody is counted stays out of the table: the wait goes on without it.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ProgressForAWaitWithCallbacks_IsNotStored_WhenNobodyIsCounted(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));

            await PublishAsync(harness, OperationStatus.Running, "part 1").WaitAsync(HangGuard);

            Assert.Empty(fixture.Store!.StoredEnvelopes);
            Assert.Equal(0, flow.Resumed + flow.Failed);
        }

        // ---------------------------------------------------------------- the database stands still while a response waits to be taken

        /// <summary>
        /// The response waits to be taken in another process when the database stands still: its calls fail, or do
        /// not answer. It is back as the confirmation timeout ends, and that process needs a moment to notice. The
        /// publisher leaves it the time that a waiter gets, counted from the return, and claims nothing.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.SqlServer, true)]
        public async Task AStandstillInsideTheConfirmationWait_LeavesTheLiveWaiterTimeToTakeItsResponse(Provider provider, bool hangs)
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(provider, LongPoll, timeProvider: clock);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromSeconds(1));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var claims = new Claims(fixture.Store!);
            var back = NewSignal();
            var asked = NewSignal();
            fixture.Store!.Count = _ => Task.FromResult(1L);
            fixture.Store.IsAcknowledged = async id =>
            {
                asked.TrySetResult();
                if (!back.Task.IsCompleted)
                {
                    if (!hangs)
                        throw new ScriptedRelationalStore.Fault(transient: true, "the database is away");
                    await back.Task;
                }

                return claims.IsTaken(id);
            };

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            for (var second = 1; second <= 4; second++)
            {
                Assert.True(await WaitsOnAsync(clock, publish), "The publish has ended early.");
                clock.Advance(TimeSpan.FromSeconds(1));
                if (hangs)
                {
                    // One call for all the time that is left: more than a second of it on the real clock, which a store call is judged by.
                    await asked.Task.WaitAsync(HangGuard);
                    clock.Advance(TimeSpan.FromSeconds(8));
                    await Task.Delay(TimeSpan.FromSeconds(1.5));
                    break;
                }
            }

            if (!hangs)
                Assert.True(await WaitsOnAsync(clock, publish), "The publish has ended early.");
            back.TrySetResult();
            clock.Advance(TimeSpan.FromSeconds(1)); // The timeout is over.
            Assert.True(await WaitsOnAsync(clock, publish), $"The publisher did not leave the waiter any time. Recovery claims: {claims.Recovery}, callbacks run: {flow.Resumed}.");

            claims.TakeInAnotherProcess();
            while (await WaitsOnAsync(clock, publish))
                clock.Advance(TimeSpan.FromSeconds(1));
            await publish;

            Assert.Equal(0, claims.Recovery);
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>
        /// A database that fails every other call for good, and a waiter that is gone. The confirmation wait is made
        /// longer once, not again and again, so the callback runs in the end.
        /// </summary>
        [Fact]
        public async Task ADatabaseThatKeepsFailing_PutsTheCallbackOffOnlyOnce()
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, timeProvider: clock);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromSeconds(1));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var claims = new Claims(fixture.Store!);
            var polls = 0;
            fixture.Store!.Count = _ => Task.FromResult(1L);
            fixture.Store.IsAcknowledged = _ => Interlocked.Increment(ref polls) % 2 == 1
                ? throw new ScriptedRelationalStore.Fault(transient: true, "the database is away")
                : Task.FromResult<bool?>(false);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            var seconds = 0;
            while (await WaitsOnAsync(clock, publish))
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                Assert.True(++seconds <= 16, "The wait has no end.");
            }

            await publish;
            Assert.True(seconds > 5, $"The publisher gave the waiter up after {seconds} s.");
            Assert.Equal(1, claims.Recovery);
            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// The database does not come back before the longer wait is over either, and then answers the very next call.
        /// Nobody can tell whether a waiter had the time to take the response. It is claimed, so that no waiter gets
        /// it twice, and handed back to its publisher; the callback does not run.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, true)]
        public async Task ADatabaseThatIsBackOnlyAfterTheWait_DoesNotGetTheCallbackRun(Provider provider, bool asException)
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(provider, LongPoll, timeProvider: clock);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromSeconds(1));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var claims = new Claims(fixture.Store!);
            fixture.Store!.Count = _ => Task.FromResult(1L);
            fixture.Store.IsAcknowledged = _ => throw new ScriptedRelationalStore.Fault(transient: true, "the database is away");

            var publish = asException ? PublishFailureAsync(harness, asException: true) : PublishAsync(harness, OperationStatus.Completed, "done");
            while (await WaitsOnAsync(clock, publish))
                clock.Advance(TimeSpan.FromSeconds(1));

            var refused = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);
            Assert.Equal("corr", refused.CorrelationId);
            Assert.Equal(1, claims.Recovery);
            Assert.Equal(0, flow.Resumed + flow.Failed);
        }

        /// <summary>
        /// The host stops while the confirmation wait is longer than usual, and does not wait for the rest of it. The
        /// response is claimed, so that no waiter gets it twice, and goes back to its transport for another host.
        /// </summary>
        [Fact]
        public async Task AHostThatStops_EndsTheLongerConfirmationWait()
        {
            var clock = new VirtualTimeProvider();
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll, timeProvider: clock);
            var harness = fixture.Harness;
            using var stopping = new CancellationTokenSource();
            harness.SetChannelField("_hostStopping", stopping.Token);
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromSeconds(1));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var claims = new Claims(fixture.Store!);
            var away = true;
            fixture.Store!.Count = _ => Task.FromResult(1L);
            fixture.Store.IsAcknowledged = _ => Volatile.Read(ref away)
                ? throw new ScriptedRelationalStore.Fault(transient: true, "the database is away")
                : Task.FromResult<bool?>(false);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            for (var second = 1; second <= 6; second++)
            {
                Assert.True(await WaitsOnAsync(clock, publish), "The publish has ended early.");
                clock.Advance(TimeSpan.FromSeconds(1));
            }

            Assert.True(await WaitsOnAsync(clock, publish), "The publish has ended early.");
            Volatile.Write(ref away, false);
            await stopping.CancelAsync();
            clock.Advance(TimeSpan.FromSeconds(1));

            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish.WaitAsync(HangGuard));
            Assert.Equal(1, claims.Recovery);
            Assert.Equal(0, flow.Resumed);
        }

        // ---------------------------------------------------------------- a count of zero after an outage

        /// <summary>
        /// A job publishes its own response right after an outage, and its waiter is gone. The one publish waits until
        /// a live waiter would have renewed its row and then runs the callback, so the job is not run again.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        [InlineData(Provider.PostgreSql, true)]
        public async Task RightAfterAnOutage_OnePublishWaitsUntilAZeroCounts_AndTheCallbackRunsOnce(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = JustBackAfterAnOutage(harness);

            var publish = asException ? PublishFailureAsync(harness, asException: true) : PublishAsync(harness, OperationStatus.Completed, "done");
            for (var second = 0; second < 20; second++)
            {
                await HeldAsync(store, publish);
                Assert.Equal(0, flow.Resumed + flow.Failed);
                store.Passes(1);
            }

            await publish.WaitAsync(HangGuard);
            Assert.Equal(1, asException ? flow.Failed : flow.Resumed);
            Assert.Equal(1, flow.Resumed + flow.Failed);
            Assert.Empty(fixture.Store!.StoredEnvelopes);
        }

        /// <summary>The waiter is alive, and its next heartbeat brings its row back: the same publish delivers to it.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, false)]
        public async Task RightAfterAnOutage_AWaiterThatRenewsItsRow_GetsTheResponseFromTheSamePublish(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = JustBackAfterAnOutage(harness);
            var counted = 0L;
            fixture.Store!.Count = _ => Task.FromResult(Volatile.Read(ref counted));
            fixture.Store.IsAcknowledged = _ => Task.FromResult<bool?>(true);

            var publish = asException ? PublishFailureAsync(harness, asException: true) : PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            store.Passes(1);
            await HeldAsync(store, publish);
            Volatile.Write(ref counted, 1);
            store.Passes(1);
            await publish.WaitAsync(HangGuard);

            Assert.Contains(asException ? "the job failed" : "done", Assert.Single(fixture.Store.StoredEnvelopes), StringComparison.Ordinal);
            Assert.Equal(0, flow.Resumed + flow.Failed);
        }

        /// <summary>
        /// While the publish waits, another one runs the callback of the same registration, or the wait ends. What
        /// the first look at the registrations found is 20 seconds old by then, so they are looked up again.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ARegistrationThatIsGoneWhenTheWaitIsOver_IsNotCalledBack(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            var registered = new[] { Registration(resume: true, failure: true) };
            harness.RecoveryState
                .Setup(registrations => registrations.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => Volatile.Read(ref registered));
            var store = JustBackAfterAnOutage(harness);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            Volatile.Write(ref registered, []);
            while (!publish.IsCompleted)
            {
                store.Passes(1);
                await UntilAsync(() => publish.IsCompleted || store.IsWaitedOn);
            }

            await publish;
            Assert.Equal(0, flow.Resumed);
            Assert.Empty(fixture.Store!.StoredEnvelopes);
        }

        /// <summary>The caller's token ends that wait at once, and what ends is a cancelled publish, not a failed one.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ACallerThatCancels_EndsTheWaitAfterAnOutage(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = JustBackAfterAnOutage(harness);
            using var caller = new CancellationTokenSource();

            var publish = ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr", caller.Token);
            await HeldAsync(store, publish);
            await caller.CancelAsync();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish.WaitAsync(HangGuard));
            Assert.Equal(0, flow.Resumed);
            Assert.DoesNotContain(harness.Logger.Messages, message => message.Contains("Failed to publish", StringComparison.Ordinal));
        }

        /// <summary>The database goes away again while the publish waits: that ends it with the driver's error, like any other publish.</summary>
        [Fact]
        public async Task ANewFailure_EndsTheWaitAfterAnOutage()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = JustBackAfterAnOutage(harness);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            fixture.Store!.Count = _ => throw new ScriptedRelationalStore.Fault(transient: true, "the database is away again");
            store.Passes(1);

            var failure = await Assert.ThrowsAsync<Npgsql.PostgresException>(() => publish.WaitAsync(HangGuard));
            Assert.True(ChannelOutage.IsMarked(failure));
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>
        /// The host stops while the publish waits. It ends at once and unconfirmed, so that the stop does not wait for
        /// it and the transport hands the response to another host.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AHostThatStops_EndsTheWaitAfterAnOutage(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            using var stopping = new CancellationTokenSource();
            harness.SetChannelField("_hostStopping", stopping.Token);
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = JustBackAfterAnOutage(harness);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            await stopping.CancelAsync();

            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish.WaitAsync(HangGuard));
            Assert.Equal(0, flow.Resumed);
        }

        /// <summary>
        /// This process has lost the right to write subscriber rows, so its heartbeats are refused again and again. The
        /// rows of all live waiters lapse then, and a zero never counts. A publish leaves a live waiter the time it has
        /// after any outage, and then goes back to its caller. The next ones do not wait all that time again.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task WhileItsOwnHeartbeatsAreRefused_APublishDoesNotWaitForEver(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            fixture.Store!.SubscriberWrite = _ => throw new ScriptedRelationalStore.Fault(transient: false, "permission denied for table asyncresponse_channel_subscribers");
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            for (var second = 0; second < 15; second++)
                await ASecondPassesAsync();

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            var waited = 0;
            while (await IsHeldAsync(store, publish))
            {
                Assert.True(waited++ < 60, "The publish waits for ever.");
                await ASecondPassesAsync();
            }

            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);
            Assert.InRange(waited, 20, 30);
            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard));
            Assert.Equal(0, flow.Resumed);

            // The right is back, and with the first heartbeat the time of a live waiter begins.
            fixture.Store.SubscriberWrite = _ => Task.CompletedTask;
            Assert.Null(await HeartbeatAsync(harness));
            publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            store.Passes(20);
            await publish.WaitAsync(HangGuard);
            Assert.Equal(1, flow.Resumed);

            async Task ASecondPassesAsync()
            {
                store.Passes(1);
                Assert.NotNull(await HeartbeatAsync(harness));
                store.Answers(); // Reads are answered all the while.
            }
        }

        /// <summary>That publishes wait is said once, not once for each of the many that may wait after an outage.</summary>
        [Fact]
        public async Task PublishesThatWaitAfterAnOutage_AreReportedOnce()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = JustBackAfterAnOutage(harness);

            var publishes = Enumerable.Range(0, 5).Select(_ => PublishAsync(harness, OperationStatus.Completed, "done")).ToArray();
            foreach (var publish in publishes)
                await HeldAsync(store, publish);
            await UntilAsync(() => fixture.Store!.Ran("count") >= publishes.Length);

            // Each waits by a timer of its own, and on a slow machine the last one starts a moment after its count.
            var all = Task.WhenAll(publishes);
            await UntilAsync(() =>
            {
                if (!store.IsAsked)
                    store.Passes(1);
                return all.IsCompleted;
            });
            await all;

            Assert.Single(harness.Logger.Messages, message => message.Contains("may not have renewed their registrations yet", StringComparison.Ordinal));
        }

        /// <summary>
        /// The count of a publish fails once: on a connection that died in a quiet hour, or on a server that has just
        /// been left. It is made again, also while the publish waits after an outage.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ACountThatFailsOnce_EndsNeitherAPublishNorItsWait(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var fails = 1;
            fixture.Store!.Count = _ => Interlocked.Exchange(ref fails, 0) == 1
                ? throw new ScriptedRelationalStore.Fault(transient: true, "terminating connection due to administrator command")
                : Task.FromResult(0L);
            var store = JustBackAfterAnOutage(harness);

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            Volatile.Write(ref fails, 1);
            store.Passes(1);
            await HeldAsync(store, publish);
            store.Passes(20);
            await publish.WaitAsync(HangGuard);

            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// The waiter is in the publisher's own process, and no count gets through. The publish needs none to know of
        /// it, and goes on to the insert.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, true)]
        public async Task AWaiterOfThePublishersOwnProcess_GetsItsResponse_ThoughNoCountIsAnswered(Provider provider, bool asException)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            var claims = new Claims(fixture.Store!);
            fixture.Store!.Count = _ => throw new ScriptedRelationalStore.Fault(transient: true, "the database takes no writes");
            await using var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");

            await PublishFailureAsync(harness, asException).WaitAsync(HangGuard);

            var ended = await Record.ExceptionAsync(() => waiter.ResponseTask.WaitAsync(HangGuard));
            Assert.Equal("the job failed", asException ? ended?.Message : (await waiter.ResponseTask).Message);
            Assert.Equal(0, claims.Recovery);
        }

        /// <summary>
        /// The last write of the process has failed, so a publish that counts nobody finds out whether writes work
        /// again. That call goes out on one more dead connection, and is made again as well.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task TheQuestionWhetherWritesWorkAgain_IsAskedAgainWhenItFailsOnce(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var asked = 0;
            fixture.Store!.SubscriberWrite = _ => Interlocked.Increment(ref asked) == 1
                ? throw new ScriptedRelationalStore.Fault(transient: true, "terminating connection due to administrator command")
                : Task.CompletedTask;
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            store.Passes(1);
            store.Fails(write: true);

            await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);

            Assert.Equal(1, flow.Resumed);
            Assert.Equal(2, asked);
        }

        /// <summary>
        /// The count of a publish sits out a standstill of the database, and then it fails and is made again, or is
        /// answered after all. The heartbeats of the live waiters have sat it out as well, so that a zero proves nothing
        /// yet. The rows last for two seconds after an interval here, and half of that is long enough to cost one.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.SqlServer, false)]
        public async Task ACountThatSatOutAStandstill_LeavesALiveWaiterItsTime(Provider provider, bool failsInTheEnd)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = new Round69DbChannelOutageTests.WatchedStore(
                harness.Channel.GetType(), heartbeatInterval: TimeSpan.FromSeconds(2), heartbeatTimeout: TimeSpan.FromSeconds(4));
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            var counts = 0;
            fixture.Store!.Count = async _ =>
            {
                if (Interlocked.Increment(ref counts) == 1)
                {
                    store.Passes(1.2);
                    await Task.Delay(TimeSpan.FromSeconds(1.2)); // How long a call takes is judged on the real clock.
                    if (failsInTheEnd)
                        throw new ScriptedRelationalStore.Fault(transient: true, "canceling statement due to statement timeout");
                }

                return 0L;
            };

            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            Assert.Equal(0, flow.Resumed);
            store.Passes(2);
            await publish.WaitAsync(HangGuard);

            Assert.Equal(1, flow.Resumed);
        }

        /// <summary>
        /// Rows that last for five minutes are renewed every ten seconds like any others, so a live waiter needs no more
        /// time than on the default options once the database is back.
        /// </summary>
        [Fact]
        public void ALongHeartbeatTimeout_DoesNotMakeAZeroProveNothingForLonger()
        {
            var store = new Round69DbChannelOutageTests.WatchedStore(typeof(MongoDbAsyncResponseChannel), heartbeatTimeout: TimeSpan.FromMinutes(5));
            store.Answers(write: true);
            store.IsAwayFor(120); // Every row of a live waiter lasts longer.
            store.Answers(write: true);
            Assert.False(store.RowsMayHaveLapsed);

            store.IsAwayFor(360);
            store.Answers(write: true);
            Assert.True(store.RowsMayHaveLapsed);
            store.Passes(19.5);
            Assert.True(store.RowsMayHaveLapsed);
            store.Passes(0.5);
            Assert.False(store.RowsMayHaveLapsed);
        }

        /// <summary>With an interval of a minute the next renewal may take that long, so two of them are waited for.</summary>
        [Fact]
        public void ALongHeartbeatInterval_LeavesALiveWaiterTwoOfThem()
        {
            var store = new Round69DbChannelOutageTests.WatchedStore(
                typeof(MongoDbAsyncResponseChannel), heartbeatInterval: TimeSpan.FromMinutes(1), heartbeatTimeout: TimeSpan.FromMinutes(10));
            store.Answers(write: true);
            store.IsAwayFor(700);
            store.Answers(write: true);

            store.Passes(119);
            Assert.True(store.RowsMayHaveLapsed);
            store.Passes(1);
            Assert.False(store.RowsMayHaveLapsed);
        }

        /// <summary>The container hands every channel the lifetime of its host, whose stop ends that wait.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        [InlineData(Provider.MongoDb)]
        public async Task EveryChannel_LearnsThatItsHostStops(Provider provider)
        {
            using var host = new DurableFlowContextTestSupport.StoppingHost();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<IHostApplicationLifetime>(host);
            var builder = services.AddAsyncResponse();
            switch (provider)
            {
                case Provider.PostgreSql:
                    services.AddSingleton(_ => NpgsqlDataSource.Create("Host=localhost"));
                    builder.WithPostgreSqlChannel();
                    break;
                case Provider.SqlServer:
                    builder.WithSqlServerChannel(options => options.ConnectionString = "Server=localhost;Database=asyncresponse");
                    break;
                default:
                    services.AddSingleton<IMongoClient>(_ => new MongoClient("mongodb://localhost"));
                    builder.WithMongoDbChannel(options => options.DatabaseName = "asyncresponse");
                    break;
            }

            await using var container = services.BuildServiceProvider();
            var channel = container.GetRequiredService<IAsyncResponsePublisher>();
            var stopping = (CancellationToken)channel.GetType().BaseType!.GetField("_hostStopping", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(channel)!;
            Assert.False(stopping.IsCancellationRequested);

            host.StopApplication();

            Assert.True(stopping.IsCancellationRequested);
        }

        /// <summary>
        /// A process without waiters tries to start some while the database is away. Those are the only calls it
        /// makes, and they are enough for it to know of the outage: its first publish afterwards does not run the
        /// callback of a waiter that is alive elsewhere.
        /// </summary>
        [Theory]
        [InlineData(Provider.SqlServer, "subscription-start")]
        [InlineData(Provider.PostgreSql, "subscription-start")]
        [InlineData(Provider.SqlServer, "upsert-subscriber")]
        public async Task ARegistrationThatFailed_TellsTheNextPublishOfTheOutage(Provider provider, string failing)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            await using var flow = new RecoveredFlow(harness);
            Registered(harness, Registration(resume: true, failure: true));
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            var away = true;
            Exception Away() => new ScriptedRelationalStore.Fault(transient: true, "the database is away");
            fixture.Store!.SubscriptionStart = () => away && failing == "subscription-start" ? throw Away() : Task.FromResult((ScriptedRelationalStore.Now(), 1L));
            fixture.Store.SubscriberWrite = _ => away ? throw Away() : Task.CompletedTask;
            for (var attempt = 0; attempt < 4; attempt++)
            {
                store.Passes(10);
                await Assert.ThrowsAnyAsync<Exception>(() => ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("mine"));
            }

            away = false;
            store.Passes(1);
            var counted = 0L;
            fixture.Store.Count = _ => Task.FromResult(Volatile.Read(ref counted));
            fixture.Store.IsAcknowledged = _ => Task.FromResult<bool?>(true);
            var publish = PublishAsync(harness, OperationStatus.Completed, "done");
            await HeldAsync(store, publish);
            Volatile.Write(ref counted, 1);
            store.Passes(1);
            await publish.WaitAsync(HangGuard);

            Assert.Equal(0, flow.Resumed);
            Assert.Single(fixture.Store.StoredEnvelopes);
        }

        /// <summary>
        /// A look at the registrations that a server refuses because it takes no writes proves nothing about them:
        /// the publish fails and the response is delivered again, instead of being dropped for want of a registration.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ALookAtTheRegistrationsThatAReadOnlyServerRefused_FailsThePublish(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.RecoveryState
                .Setup(registrations => registrations.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new ReadOnlyServerException("Whether anybody waits", "test"));

            await Assert.ThrowsAsync<ReadOnlyServerException>(() => PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard));
        }

        // ---------------------------------------------------------------- the liveness probe

        /// <summary>
        /// What the publish path does not take for "nobody waits", the liveness probe does not report as that either:
        /// the watchdog would tell an operator to fail a flow that is alive.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, "right after an outage")]
        [InlineData(Provider.SqlServer, "right after an outage")]
        [InlineData(Provider.PostgreSql, "the store takes no writes")]
        [InlineData(Provider.SqlServer, "the store takes no writes")]
        public async Task TheLivenessProbe_DoesNotSayThatNobodyWaits_WhenAZeroProvesNothing(Provider provider, string situation)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            if (situation == "right after an outage")
            {
                _ = JustBackAfterAnOutage(harness);
            }
            else
            {
                var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
                harness.SetChannelField("_storeOutages", store.Watch);
                store.Answers(write: true);
                store.Passes(1);
                store.Fails(write: true);
                fixture.Store!.SubscriberWrite = _ => throw new ScriptedRelationalStore.Fault(transient: true, "the disk is full");
            }

            Assert.True(await CountActiveAsync(harness) < 0);
        }

        /// <summary>
        /// One write failed long ago, and nothing has been written since. The store takes writes again, so a zero is a
        /// zero: the probe finds that out instead of saying "unknown" for good.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task TheLivenessProbe_CountsAgain_OnceTheStoreTakesWrites(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            store.Passes(1);
            store.Fails(write: true);
            store.Passes(3600);

            Assert.Equal(0, await CountActiveAsync(harness));
        }

        /// <summary>The row of a waiter of this very process has lapsed. It is alive all the same, and the probe knows.</summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task TheLivenessProbe_KnowsTheWaitersOfItsOwnProcess(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            await using var waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");

            Assert.True(await CountActiveAsync(harness) > 0);
        }

        // ---------------------------------------------------------------- reads and heartbeats that do not answer

        /// <summary>
        /// A page of retained history does not answer, or the envelopes of its acknowledged rows do not, and reads of
        /// that id have run out of time before. One loop reads for every waiter of the process, and it goes on: the
        /// response of another waiter arrives while that read is still silent.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ASilentHistoryRead_DoesNotKeepTheOtherWaitersFromTheirResponses(bool envelopesAreSilent)
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, TimeSpan.FromMilliseconds(100), fullSweepInterval: TimeSpan.FromHours(1));
            var harness = fixture.Harness;
            var streaming = await WaiterWithHistoryAsync(fixture);
            var (other, completion) = harness.Subscription("other", streaming.StartedAt, cleanupStarted: false);
            harness.AddSubscription("other", other);
            var silent = NewSignal();
            var never = NewSignal();
            var answer = new ScriptedRelationalStore.Row(Guid.NewGuid(), "other", LiveEnvelope, streaming.StartedAt);
            var answerStored = false;
            fixture.Store!.Load = async request =>
            {
                if (request.CorrelationId == "other")
                    return Volatile.Read(ref answerStored) ? [answer] : [];
                if (request.AfterCreatedAtUtc is not null)
                    return []; // Nothing new.
                if (envelopesAreSilent)
                    return [streaming.Acknowledged with { EnvelopeJson = null }];
                silent.TrySetResult();
                await never.Task;
                return [];
            };
            fixture.Store.LoadById = async (_, _) =>
            {
                silent.TrySetResult();
                await never.Task;
                return [];
            };

            try
            {
                harness.Invoke("EnsureListenerStarted");
                harness.Invoke("SignalDispatcher", "streaming");
                await silent.Task.WaitAsync(HangGuard);
                Volatile.Write(ref answerStored, true);
                harness.Invoke("SignalDispatcher", "other");

                // The loop waits two seconds for a read at most, however many reads of the id have run out of time.
                Assert.Equal("live", (await completion.Task.WaitAsync(TimeSpan.FromSeconds(20))).Message);
            }
            finally
            {
                never.TrySetResult();
            }
        }

        /// <summary>
        /// While a page of history is on its way, the id's new responses arrive as ever. And the page is used when it
        /// comes, however long it took: it holds a response that was committed behind the cursor.
        /// </summary>
        [Fact]
        public async Task ASlowHistoryPage_HoldsUpNothingNew_AndIsUsedWhenItAnswers()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, TimeSpan.FromMilliseconds(100), fullSweepInterval: TimeSpan.FromHours(1));
            var harness = fixture.Harness;
            var streaming = await WaiterWithHistoryAsync(fixture);
            var late = new ScriptedRelationalStore.Row(Guid.NewGuid(), "streaming", LiveEnvelope, streaming.StartedAt);
            var fresh = new ScriptedRelationalStore.Row(Guid.NewGuid(), "streaming", LiveEnvelope, streaming.StartedAt.AddSeconds(5));
            var freshStored = false;
            var reading = NewSignal();
            var answers = NewSignal();
            var never = NewSignal();
            var historyReads = 0;
            fixture.Store!.Load = async request =>
            {
                if (request.AfterCreatedAtUtc is not null)
                    return Volatile.Read(ref freshStored) ? [fresh] : [];
                if (Interlocked.Increment(ref historyReads) > 1)
                    await never.Task; // Only the first one ever answers.
                reading.TrySetResult();
                await answers.Task;
                return [late];
            };

            try
            {
                harness.Invoke("EnsureListenerStarted");
                harness.Invoke("SignalDispatcher", "streaming");
                await reading.Task.WaitAsync(HangGuard);
                Volatile.Write(ref freshStored, true);
                harness.Invoke("SignalDispatcher", "streaming");
                await UntilAsync(() => streaming.Delivered == 2, TimeSpan.FromSeconds(20));

                answers.TrySetResult();
                await UntilAsync(() => streaming.Delivered == 3, TimeSpan.FromSeconds(20));
            }
            finally
            {
                answers.TrySetResult();
                never.TrySetResult();
            }
        }

        /// <summary>
        /// All pooled connections died together without a word, and the reads of one page take one after the other.
        /// There is always a next read beside the first one, whose limit is half a minute here.
        /// </summary>
        [Fact]
        public async Task APageThatIsReadOnOneDeadConnectionAfterTheOther_IsReadAgainAndAgain()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, TimeSpan.FromMilliseconds(100), fullSweepInterval: TimeSpan.FromHours(1));
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(2), pollInterval: TimeSpan.FromMilliseconds(50));
            var startedAt = ScriptedRelationalStore.Now();
            var (waiter, completion) = harness.Subscription("corr", startedAt, cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            fixture.Store!.Load = _ => Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>([]);
            await PassOverAsync(harness, "corr");
            SetLapsedReads(harness, "corr", 4);
            var reads = 0;
            var never = NewSignal();
            fixture.Store.Load = async _ =>
            {
                if (Interlocked.Increment(ref reads) <= 3)
                    await never.Task;
                return [new(Guid.NewGuid(), "corr", LiveEnvelope, startedAt)];
            };

            try
            {
                harness.Invoke("EnsureListenerStarted");
                harness.Invoke("SignalDispatcher", "corr");

                Assert.Equal("live", (await completion.Task.WaitAsync(TimeSpan.FromSeconds(20))).Message);
            }
            finally
            {
                never.TrySetResult();
            }
        }

        /// <summary>
        /// A slow database needs a second for a page, and one id has several. Its pass reads for half of the
        /// confirmation timeout and comes back for the rest, so that an id which is signalled meanwhile has its turn
        /// before the last page has been read.
        /// </summary>
        [Fact]
        public async Task ManySlowPages_LeaveTheOtherIdsTheirTurn()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, TimeSpan.FromMilliseconds(100), fullSweepInterval: TimeSpan.FromHours(1));
            var harness = fixture.Harness;
            var streaming = await WaiterWithHistoryAsync(fixture);
            harness.SetOption("PendingMessageBatchSize", 1);
            harness.AddSubscription("other", harness.Subscription("other", streaming.StartedAt).Instance);
            var backlog = Enumerable.Range(2, 4)
                .Select(second => new ScriptedRelationalStore.Row(Guid.NewGuid(), "streaming", LiveEnvelope, streaming.StartedAt.AddSeconds(second)))
                .ToArray();
            var reading = NewSignal();
            var pages = 0;
            var signalled = false;
            var pagesBeforeTheOther = int.MaxValue;
            fixture.Store!.Load = async request =>
            {
                if (request.CorrelationId == "other")
                {
                    if (Volatile.Read(ref signalled))
                        Interlocked.CompareExchange(ref pagesBeforeTheOther, Volatile.Read(ref pages), int.MaxValue);
                    return [];
                }

                if (request.AfterCreatedAtUtc is not { } after)
                    return []; // The history.
                reading.TrySetResult();
                await Task.Delay(TimeSpan.FromSeconds(1.1));
                Interlocked.Increment(ref pages);
                return [.. backlog.Where(row => row.CreatedAtUtc > after).Take(1)];
            };

            harness.Invoke("EnsureListenerStarted");
            harness.Invoke("SignalDispatcher", "streaming");
            await reading.Task.WaitAsync(HangGuard);
            Volatile.Write(ref signalled, true);
            harness.Invoke("SignalDispatcher", "other");

            // One signal for the whole backlog: the passes ask for each other.
            await UntilAsync(() => streaming.Delivered == 1 + backlog.Length && Volatile.Read(ref pagesBeforeTheOther) != int.MaxValue);
            Assert.True(pagesBeforeTheOther < backlog.Length, $"The other id had its turn after {pagesBeforeTheOther} pages.");
        }

        /// <summary>
        /// A heartbeat call goes out on one dead connection after the other. It is made again beside the silent one,
        /// not after its limit, which is half a minute here: by then the rows of all waiters would have lapsed.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AHeartbeatThatDoesNotAnswer_IsMadeAgainBesideIt(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.SetOption("SubscriberHeartbeatInterval", TimeSpan.FromSeconds(36));
            harness.SetOption("SubscriberHeartbeatTimeout", TimeSpan.FromSeconds(40));
            harness.SetChannelField("_lapsedHeartbeatCalls", 4);
            harness.SetChannelField("_subscriberRowsRenewedAt", Stopwatch.GetTimestamp());
            var calls = 0;
            var never = NewSignal();
            fixture.Store!.SubscriberWrite = operation =>
                operation == "heartbeat" && Interlocked.Increment(ref calls) <= 2 ? never.Task : Task.CompletedTask;

            try
            {
                await harness.InvokeAsync(
                    "RenewSubscriberRowsAsync",
                    new List<(string CorrelationId, Guid RegistrationId)> { ("corr", Guid.NewGuid()) },
                    CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(20));

                Assert.Equal(0, harness.ChannelField("_lapsedHeartbeatCalls"));
            }
            finally
            {
                never.TrySetResult();
            }
        }

        /// <summary>
        /// A primary that is slow and not dead works every copy of the call off, also those that nobody waits for any
        /// more. So the pause between two of them doubles: one, two and four seconds here.
        /// </summary>
        [Fact]
        public async Task ASilentHeartbeat_IsMadeAgainLessAndLessOften()
        {
            var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.SetOption("SubscriberHeartbeatInterval", TimeSpan.FromSeconds(36));
            harness.SetOption("SubscriberHeartbeatTimeout", TimeSpan.FromSeconds(40));
            harness.SetChannelField("_lapsedHeartbeatCalls", 4);
            harness.SetChannelField("_subscriberRowsRenewedAt", Stopwatch.GetTimestamp());
            var calls = 0;
            var began = Stopwatch.GetTimestamp();
            var fourth = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
            var answers = NewSignal();
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    if (Interlocked.Increment(ref calls) == 4)
                        fourth.TrySetResult(Stopwatch.GetElapsedTime(began));
                    await answers.Task;
                    return null!;
                });

            var renewal = harness.InvokeAsync(
                "RenewSubscriberRowsAsync",
                new List<(string CorrelationId, Guid RegistrationId)> { ("corr", Guid.NewGuid()) },
                CancellationToken.None);
            try
            {
                var fourthCallAfter = await fourth.Task.WaitAsync(TimeSpan.FromSeconds(25));
                Assert.True(fourthCallAfter > TimeSpan.FromSeconds(6.5), $"The fourth call came {fourthCallAfter.TotalSeconds:0.0} s after the first.");
            }
            finally
            {
                answers.TrySetResult();
            }

            await renewal.WaitAsync(HangGuard);
            await harness.DisposeAsync();
        }

        /// <summary>
        /// A heartbeat that is only slow is not started over: the one that is made beside it never answers, and the
        /// first one renews the rows.
        /// </summary>
        [Fact]
        public async Task AHeartbeatThatIsOnlySlow_GetsThrough()
        {
            await using var fixture = GapFixture.Create(Provider.PostgreSql, LongPoll);
            var harness = fixture.Harness;
            harness.SetOption("SubscriberHeartbeatInterval", TimeSpan.FromSeconds(36));
            harness.SetOption("SubscriberHeartbeatTimeout", TimeSpan.FromSeconds(40));
            harness.SetChannelField("_lapsedHeartbeatCalls", 4);
            harness.SetChannelField("_subscriberRowsRenewedAt", Stopwatch.GetTimestamp());
            var calls = 0;
            var slow = NewSignal();
            var never = NewSignal();
            var repeated = NewSignal();
            fixture.Store!.SubscriberWrite = operation =>
            {
                if (operation != "heartbeat")
                    return Task.CompletedTask;
                if (Interlocked.Increment(ref calls) == 1)
                    return slow.Task;
                repeated.TrySetResult();
                return never.Task;
            };

            try
            {
                var renewal = harness.InvokeAsync(
                    "RenewSubscriberRowsAsync",
                    new List<(string CorrelationId, Guid RegistrationId)> { ("corr", Guid.NewGuid()) },
                    CancellationToken.None);
                await repeated.Task.WaitAsync(TimeSpan.FromSeconds(20));
                slow.TrySetResult();

                await renewal.WaitAsync(TimeSpan.FromSeconds(20));
            }
            finally
            {
                slow.TrySetResult();
                never.TrySetResult();
            }
        }

        // ---------------------------------------------------------------- a response and the next waiter of its id

        /// <summary>
        /// One process publishes and waits. The response is stored and wakes the first waiter, which takes it and
        /// ends. A second one registers for the same id, for its next question, before the insert's reply reaches the
        /// publisher. It is not given the answer to the first question, and gets its own.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AConsumedResponse_IsNotGivenToTheNextWaiter_WhenTheInsertsReplyIsLate(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            var table = new MessageRows(fixture.Store!);
            var subscriber = (IAsyncResponseSubscriber)harness.Channel;
            var first = await subscriber.CreateResponseWaiter<OperationResult>("corr");
            IAsyncResponseWaiter<OperationResult>? second = null;
            table.BeforeTheReply = async () =>
            {
                table.BeforeTheReply = null;
                harness.Invoke("SignalDispatcher", "corr"); // Its NOTIFY, or the next poll.
                Assert.Equal("live", (await first.ResponseTask.WaitAsync(HangGuard)).Message);
                await first.DisposeAsync();
                second = await subscriber.CreateResponseWaiter<OperationResult>("corr");
            };

            await PublishAsync(harness, OperationStatus.Completed, "the answer to the first question").WaitAsync(HangGuard);
            await DrainAsync(harness, "corr");
            Assert.False(second!.ResponseTask.IsCompleted, "The second waiter was given a response that the first one has consumed.");

            await PublishAsync(harness, OperationStatus.Completed, "the answer to the second question").WaitAsync(HangGuard);
            await second.ResponseTask.WaitAsync(HangGuard);
            await second.DisposeAsync();
        }

        /// <summary>
        /// The waiter registers while the insert is on its way, and nobody has taken the response. It is entitled to
        /// it, and gets it from the table.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AWaiterThatRegistersDuringTheInsert_StillGetsAResponseNobodyHasTaken(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            fixture.Store!.Count = _ => Task.FromResult(1L);
            var table = new MessageRows(fixture.Store);
            IAsyncResponseWaiter<OperationResult>? waiter = null;
            table.BeforeTheReply = async () =>
            {
                table.BeforeTheReply = null;
                waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr");
            };

            await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);

            await waiter!.ResponseTask.WaitAsync(HangGuard);
            await waiter.DisposeAsync();
        }

        // ---------------------------------------------------------------- waiters that share an id

        /// <summary>
        /// Two waits of one process share an id, and the clean-up of the one that is served first hangs. The other one
        /// gets the same response at once, and may end without waiting for that clean-up either.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task AWaiterOnASharedId_DoesNotWaitForItsSiblingsCleanUp(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            _ = new Claims(fixture.Store!);
            var deletes = 0;
            var hung = NewSignal();
            OnRegistrationDelete(harness, () => Interlocked.Increment(ref deletes) == 1 ? hung.Task : Task.CompletedTask);
            var subscriber = (IAsyncResponseSubscriber)harness.Channel;
            var one = await subscriber.CreateResponseWaiter<OperationResult>("corr");
            var two = await subscriber.CreateResponseWaiter<OperationResult>("corr");

            try
            {
                await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);
                await Task.WhenAll(one.ResponseTask, two.ResponseTask).WaitAsync(TimeSpan.FromSeconds(10));

                await Task.WhenAny(one.DisposeAsync().AsTask(), two.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                hung.TrySetResult();
            }

            await one.DisposeAsync();
            await two.DisposeAsync();
        }

        /// <summary>
        /// The next message of the id waits until the registration of a wait that has ended is gone. Otherwise it could
        /// find that registration, and its callback would be run for a wait that has its answer.
        /// </summary>
        [Fact]
        public async Task TheNextMessage_WaitsForTheCleanUpOfTheWaitsThatHaveEnded()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            _ = new Claims(fixture.Store!);
            var hung = NewSignal();
            var deleting = NewSignal();
            OnRegistrationDelete(harness, () =>
            {
                deleting.TrySetResult();
                return hung.Task;
            });
            var subscriber = (IAsyncResponseSubscriber)harness.Channel;
            var seen = new ConcurrentQueue<string>();
            Task next;
            await using var ending = await subscriber.CreateResponseWaiter<OperationResult>("corr");
            await using var staying = await subscriber.CreateResponseWaiter<OperationResult>("corr", response =>
            {
                seen.Enqueue(response.Message ?? "");
                return new ValueTask<bool>(response.Status == OperationStatus.Completed);
            });

            try
            {
                await PublishAsync(harness, OperationStatus.Running, "part 1").WaitAsync(HangGuard);
                await deleting.Task.WaitAsync(HangGuard);
                await UntilAsync(() => seen.Count == 1);
                next = PublishAsync(harness, OperationStatus.Completed, "done");
                await UntilAsync(() => harness.PendingDispatches("corr") == 1);
                Assert.Equal(["part 1"], seen);
            }
            finally
            {
                hung.TrySetResult();
            }

            await next.WaitAsync(HangGuard);
            Assert.Equal("done", (await staying.ResponseTask.WaitAsync(HangGuard)).Message);
        }

        /// <summary>
        /// Many waits share an id. All of them get the response before the first clean-up is done, and no more than
        /// eight clean-ups run at once: each takes a pooled connection.
        /// </summary>
        [Fact]
        public async Task TheCleanUpsOfManyWaitersOnOneId_RunEightAtATime()
        {
            const int waiters = 20;
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
            _ = new Claims(fixture.Store!);
            var running = 0;
            var most = 0;
            var hung = NewSignal();
            OnRegistrationDelete(harness, async () =>
            {
                InterlockedMax(ref most, Interlocked.Increment(ref running));
                await hung.Task;
                Interlocked.Decrement(ref running);
            });
            var waits = new List<IAsyncResponseWaiter<OperationResult>>();
            for (var i = 0; i < waiters; i++)
                waits.Add(await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr"));

            try
            {
                await PublishAsync(harness, OperationStatus.Completed, "done").WaitAsync(HangGuard);
                await Task.WhenAll(waits.Select(wait => wait.ResponseTask)).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(8, Volatile.Read(ref running));
            }
            finally
            {
                hung.TrySetResult();
            }

            foreach (var wait in waits)
                await wait.DisposeAsync().AsTask().WaitAsync(HangGuard);
            Assert.Equal(8, most);
            Assert.Empty(harness.Subscriptions);
        }

        // ---------------------------------------------------------------- the stop

        /// <summary>
        /// A driver's reaction to being cancelled blocks: Npgsql opens another connection for the cancel request, and
        /// waits for a host that does not answer. The waits of the process are ended without waiting for that.
        /// </summary>
        [Fact]
        public async Task ADriverThatBlocksWhenItIsCancelled_DoesNotHoldTheDisposal()
        {
            var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.SetOption("DisposalDrainTimeout", TimeSpan.FromSeconds(1));
            var (waiter, completion) = harness.Subscription("corr", cleanupStarted: false);
            harness.AddSubscription("corr", waiter);
            using var hostAnswers = new ManualResetEventSlim();
            var beating = NewSignal();
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (IEnumerable<WriteModel<MongoChannelSubscriberDocument>> _, BulkWriteOptions _, CancellationToken token) =>
                {
                    var cancelled = NewSignal();
                    await using var registration = token.Register(() =>
                    {
                        hostAnswers.Wait(TimeSpan.FromMinutes(1));
                        cancelled.TrySetResult();
                    });
                    beating.TrySetResult();
                    await cancelled.Task;
                    throw new OperationCanceledException(token);
                });

            harness.Invoke("EnsureListenerStarted");
            await beating.Task.WaitAsync(HangGuard);
            var disposal = harness.Channel.DisposeAsync().AsTask();
            try
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.Task.WaitAsync(TimeSpan.FromSeconds(20)));
                await disposal.WaitAsync(TimeSpan.FromSeconds(20));
            }
            finally
            {
                hostAnswers.Set();
                await disposal.WaitAsync(HangGuard);
            }
        }

        /// <summary>
        /// The stop meets a heartbeat that is on its way, and waits for its end before it deletes the rows of the
        /// waits. Applied after that, the heartbeat would write them again, and publishers would count waiters that
        /// are gone.
        /// </summary>
        [Fact]
        public async Task TheStop_DeletesTheRowsAfterTheHeartbeatThatIsOnItsWay()
        {
            var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.AddSubscription("corr", harness.Subscription("corr", cleanupStarted: false).Instance);
            var beating = NewSignal();
            var cancelled = NewSignal();
            var ended = NewSignal();
            var deleted = NewSignal();
            var deletedTooEarly = false;
            harness.MongoSubscribers!
                .Setup(collection => collection.BulkWriteAsync(
                    It.IsAny<IEnumerable<WriteModel<MongoChannelSubscriberDocument>>>(),
                    It.IsAny<BulkWriteOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (IEnumerable<WriteModel<MongoChannelSubscriberDocument>> _, BulkWriteOptions _, CancellationToken token) =>
                {
                    await using var registration = token.Register(() => cancelled.TrySetResult());
                    beating.TrySetResult();
                    await ended.Task;
                    return null!;
                });
            harness.MongoSubscribers
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    deletedTooEarly |= !ended.Task.IsCompleted;
                    deleted.TrySetResult();
                    return Task.FromResult<DeleteResult>(null!);
                });

            harness.Invoke("EnsureListenerStarted");
            await beating.Task.WaitAsync(HangGuard);
            var disposal = harness.Channel.DisposeAsync().AsTask();
            await cancelled.Task.WaitAsync(HangGuard);
            await Task.WhenAny(deleted.Task, Task.Delay(TimeSpan.FromMilliseconds(300)));
            ended.TrySetResult();
            await disposal.WaitAsync(HangGuard);

            Assert.True(deleted.Task.IsCompleted, "The row was not deleted.");
            Assert.False(deletedTooEarly, "The row was deleted while the heartbeat was still on its way.");
        }

        // ---------------------------------------------------------------- what is logged

        /// <summary>
        /// Another writer's correlation id, which the database takes for the one that was asked for, is quoted without
        /// its line breaks: a row must not be able to forge a log line.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql)]
        [InlineData(Provider.SqlServer)]
        public async Task ARowOfAnotherId_IsQuotedOnOneLine(Provider provider)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var startedAt = ScriptedRelationalStore.Now();
            harness.AddSubscription("corr", harness.Subscription("corr", startedAt).Instance);
            fixture.Store!.Load = _ => Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>(
                [new(Guid.NewGuid(), "CORR\r\n2026-12-24 [Critical] a forged line" + new string('x', 3_000), LiveEnvelope, startedAt)]);

            await PassOverAsync(harness, "corr");

            var line = Assert.Single(harness.Logger.Messages, message => message.Contains("returned a message for correlationId", StringComparison.Ordinal));
            Assert.DoesNotContain('\n', line);
            Assert.Contains("CORR\\u000d\\u000a", line, StringComparison.Ordinal);
            Assert.True(line.Length < 2_000, $"The line has {line.Length} characters.");
        }

        // ---------------------------------------------------------------- helpers

        /// <summary>The same registration, a minute from now: a wait that begins after the response has been stored.</summary>
        private static RecoveryState RegisteredLater(RecoveryState registration)
        {
            registration.RegisteredAtUtc = DateTime.UtcNow.AddMinutes(1);
            return registration;
        }

        /// <summary>One heartbeat round of this process, and what it ends with.</summary>
        private static async Task<Exception?> HeartbeatAsync(Harness harness)
            => await Record.ExceptionAsync(() => harness.InvokeAsync(
                "RenewSubscriberRowsAsync",
                new List<(string CorrelationId, Guid RegistrationId)> { ("another", Guid.NewGuid()) },
                CancellationToken.None));

        /// <summary>Lets the publish get to where it waits for time to pass; <c>false</c> once it has ended.</summary>
        private static async Task<bool> IsHeldAsync(Round69DbChannelOutageTests.WatchedStore store, Task publish)
        {
            await UntilAsync(() => publish.IsCompleted || store.IsWaitedOn);
            return !publish.IsCompleted;
        }

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Waits for a state that nothing signals; one that never comes fails the test.</summary>
        private static async Task UntilAsync(Func<bool> reached, TimeSpan? limit = null)
        {
            using var guard = new CancellationTokenSource(limit ?? HangGuard);
            while (!reached())
                await Task.Delay(5, guard.Token);
        }

        private static void InterlockedMax(ref int most, int value)
        {
            for (var seen = Volatile.Read(ref most); value > seen; seen = Volatile.Read(ref most))
            {
                if (Interlocked.CompareExchange(ref most, value, seen) == seen)
                    return;
            }
        }

        /// <summary>One targeted pass, as a wake for the id starts it.</summary>
        private static Task PassOverAsync(Harness harness, string correlationId)
            => harness.InvokeAsync("DispatchPendingMessagesAsync", new HashSet<string>(StringComparer.Ordinal) { correlationId }, CancellationToken.None);

        private static ValueTask<long> CountActiveAsync(Harness harness)
            => ((IActiveSubscriberProbe)harness.Channel).CountActiveSubscribersAsync("corr");

        private static Task PublishAsync(Harness harness, OperationStatus status, string message)
            => ((IAsyncResponsePublisher)harness.Channel).SetResponse(new OperationResult { Status = status, Message = message }, "corr");

        /// <summary>The job's failure: an exception, or a response that says so.</summary>
        private static Task PublishFailureAsync(Harness harness, bool asException)
            => asException
                ? ((IAsyncResponsePublisher)harness.Channel).SetException(new InvalidOperationException("the job failed"), "corr")
                : PublishAsync(harness, OperationStatus.Failed, "the job failed");

        /// <summary>Lets the publish get to its next wait on <paramref name="clock"/>; <c>false</c> once it has ended.</summary>
        private static async Task<bool> WaitsOnAsync(VirtualTimeProvider clock, Task publish)
        {
            await UntilAsync(() => publish.IsCompleted || clock.NextTimerDueAt is not null);
            return !publish.IsCompleted;
        }

        /// <summary>The store was away for 35 s, longer than a row lasts, and has just answered again; this process has seen all of it.</summary>
        private static Round69DbChannelOutageTests.WatchedStore JustBackAfterAnOutage(Harness harness)
        {
            var store = new Round69DbChannelOutageTests.WatchedStore(harness.Channel.GetType());
            harness.SetChannelField("_storeOutages", store.Watch);
            store.Answers(write: true);
            store.IsAwayFor(35);
            store.Answers(write: true);
            return store;
        }

        /// <summary>Waits until the publish waits for the time after an outage to pass, and fails when it has ended instead.</summary>
        private static async Task HeldAsync(Round69DbChannelOutageTests.WatchedStore store, Task publish)
        {
            await UntilAsync(() => publish.IsCompleted || store.IsWaitedOn);
            Assert.False(publish.IsCompleted, $"The publish has ended: {publish.Exception?.InnerException?.Message ?? "it was accepted"}");
        }

        private static RecoveryState Registration(bool resume, bool failure)
        {
            static ReflectionCallDto Call(string method) => new()
            {
                ServiceInterfaceFullName = typeof(IRecoveredFlow).FullName!,
                MethodName = method,
                Params = []
            };
            return new RecoveryState
            {
                CorrelationId = "corr",
                RegistrationId = Guid.NewGuid(),
                RegisteredAtUtc = DateTime.UtcNow,
                PayloadTypeFullName = typeof(OperationResult).FullName,
                ResumeCallback = resume ? Call(nameof(IRecoveredFlow.ResumeAsync)) : null,
                FailureCallback = failure ? Call(nameof(IRecoveredFlow.FailAsync)) : null
            };
        }

        private static void Registered(Harness harness, params RecoveryState[] registrations)
            => harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(registrations);

        /// <summary>The first store call of every waiter's clean-up.</summary>
        private static void OnRegistrationDelete(Harness harness, Func<Task> deletes)
            => harness.RecoveryState
                .Setup(store => store.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await deletes();
                    return true;
                });

        /// <summary>The correlation id's dispatch scan, which exists once a pass has visited it.</summary>
        private static void SetLapsedReads(Harness harness, string correlationId, int lapsedReads)
        {
            var table = harness.ChannelField("_dispatchScans")!;
            var arguments = new object?[] { harness.Subscriptions[correlationId]!, null };
            Assert.True((bool)table.GetType().GetMethod("TryGetValue")!.Invoke(table, arguments)!, $"No dispatch scan for {correlationId} yet.");
            arguments[1]!.GetType().GetField("LapsedReads")!.SetValue(arguments[1], lapsedReads);
        }

        /// <summary>
        /// A waiter for "streaming" that has had one progress message, on a channel whose next pass reads the id's
        /// history again. Four reads of the id have run out of time, so the longest limit applies to the next one.
        /// </summary>
        private static async Task<HistoryWaiter> WaiterWithHistoryAsync(GapFixture fixture)
        {
            var harness = fixture.Harness;
            harness.SetOption("HistoryReconciliationInterval", TimeSpan.FromMilliseconds(1));
            var waiter = new HistoryWaiter(ScriptedRelationalStore.Now());
            var subscription = harness.Subscription("streaming", waiter.StartedAt).Instance;
            harness.SetProcessHook(subscription, waiter.TakeAsync);
            harness.AddSubscription("streaming", subscription);
            var progress = new ScriptedRelationalStore.Row(Guid.NewGuid(), "streaming", LiveEnvelope, waiter.StartedAt.AddSeconds(1));
            fixture.Store!.Load = _ => Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>([progress]);
            await PassOverAsync(harness, "streaming");
            await DrainAsync(harness, "streaming");
            Assert.Equal(1, waiter.Delivered);

            // From here on a read has two seconds. The first one takes longer on a busy machine.
            harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromSeconds(4), pollInterval: TimeSpan.FromMilliseconds(50));
            SetLapsedReads(harness, "streaming", 4);
            return waiter;
        }

        private sealed class HistoryWaiter(DateTimeOffset startedAt)
        {
            private int _delivered;

            public DateTimeOffset StartedAt => startedAt;

            public int Delivered => Volatile.Read(ref _delivered);

            /// <summary>A row that another process has acknowledged since, and that this waiter has not seen.</summary>
            public ScriptedRelationalStore.Row Acknowledged { get; } =
                new(Guid.NewGuid(), "streaming", LiveEnvelope, startedAt, startedAt.AddSeconds(1), 7);

            public Task TakeAsync()
            {
                Interlocked.Increment(ref _delivered);
                return Task.CompletedTask;
            }
        }

        /// <summary>A live waiter whose <c>Until</c> predicate holds the first message until the test lets it go.</summary>
        private sealed class BusyWaiter : IAsyncDisposable
        {
            private readonly Harness _harness;
            private readonly TaskCompletionSource _busy = NewSignal();
            private readonly TaskCompletionSource _free = NewSignal();
            private readonly ConcurrentQueue<string> _seen = new();
            private IAsyncResponseWaiter<OperationResult> _waiter = null!;

            private BusyWaiter(Harness harness) => _harness = harness;

            public IReadOnlyList<string> Seen => [.. _seen];

            public Task<OperationResult> Response => _waiter.ResponseTask;

            /// <summary>Returns once the predicate holds "part 1". Whatever is published from then on is not taken in time.</summary>
            public static async Task<BusyWaiter> StartAsync(Harness harness)
            {
                var started = new BusyWaiter(harness);
                started._waiter = await ((IAsyncResponseSubscriber)harness.Channel).CreateResponseWaiter<OperationResult>("corr", started.TakeAsync);
                harness.ConfigureDeliveryConfirmation(timeout: HangGuard, pollInterval: TimeSpan.FromMilliseconds(20));
                await PublishAsync(harness, OperationStatus.Running, "part 1").WaitAsync(HangGuard);
                await started._busy.Task.WaitAsync(HangGuard);
                harness.ConfigureDeliveryConfirmation(timeout: TimeSpan.FromMilliseconds(300), pollInterval: TimeSpan.FromMilliseconds(20));
                return started;
            }

            /// <summary>Lets the predicate end, and returns once everything queued behind it has been handled.</summary>
            public async Task FreeAsync()
            {
                var handled = NewSignal();
                Assert.True(await _harness.Executors.EnqueueAsync(_harness.ChannelName("corr"), () => { handled.TrySetResult(); return Task.CompletedTask; }));
                _free.TrySetResult();
                await handled.Task.WaitAsync(HangGuard);
            }

            private async ValueTask<bool> TakeAsync(OperationResult response)
            {
                _seen.Enqueue(response.Message ?? "");
                if (_busy.TrySetResult())
                    await _free.Task;
                return response.Status != OperationStatus.Running;
            }

            public async ValueTask DisposeAsync()
            {
                _free.TrySetResult();
                await _waiter.DisposeAsync();
            }
        }

        /// <summary>The two claims on a stored response as the database arbitrates them: the first one gets the row.</summary>
        private sealed class Claims
        {
            private readonly ConcurrentDictionary<Guid, string> _owners = new();
            private readonly ConcurrentQueue<Guid> _stored = new();
            private int _recovery;

            public Claims(ScriptedRelationalStore store)
            {
                store.Insert = (id, _) =>
                {
                    _stored.Enqueue(id);
                    return Task.FromResult<DateTimeOffset?>(ScriptedRelationalStore.Now());
                };
                store.ClaimForDelivery = id => Task.FromResult(_owners.GetOrAdd(id, "waiter") == "waiter");
                store.ClaimForRecovery = id =>
                {
                    Interlocked.Increment(ref _recovery);
                    return Task.FromResult(_owners.GetOrAdd(id, "recovery") == "recovery");
                };
                store.IsAcknowledged = id => Task.FromResult<bool?>(IsTaken(id));
            }

            /// <summary>How often a publisher has tried to take a response over.</summary>
            public int Recovery => Volatile.Read(ref _recovery);

            public bool IsTaken(Guid id) => _owners.TryGetValue(id, out var owner) && owner == "waiter";

            /// <summary>The process of the waiter gets to the response.</summary>
            public void TakeInAnotherProcess()
            {
                foreach (var id in _stored)
                    _owners.TryAdd(id, "waiter");
            }
        }

        /// <summary>The message table as the database keeps it, settlement columns included. Every row holds the same envelope.</summary>
        private sealed class MessageRows
        {
            private readonly ConcurrentDictionary<Guid, ScriptedRelationalStore.Row> _rows = new();
            private long _sequence;

            public MessageRows(ScriptedRelationalStore store)
            {
                store.SubscriptionStart = () => Task.FromResult((ScriptedRelationalStore.Now(), Interlocked.Increment(ref _sequence)));
                store.Insert = async (id, correlationId) =>
                {
                    var createdAt = ScriptedRelationalStore.Now();
                    _rows[id] = new ScriptedRelationalStore.Row(id, correlationId, LiveEnvelope, createdAt); // Committed.
                    if (BeforeTheReply is { } happens)
                        await happens();
                    return createdAt;
                };
                store.Load = request => Rows(row => row.CreatedAtUtc >= request.Since && !(row.CreatedAtUtc <= request.AfterCreatedAtUtc), headers: true);
                store.LoadById = (_, ids) => Rows(row => ids.Contains(row.Id), headers: false);
                store.ClaimForDelivery = id =>
                {
                    // The first claim stamps the row, and every later one succeeds as well.
                    if (_rows.TryGetValue(id, out var row) && row.AckedAtUtc is null)
                        _rows[id] = row with { AckedAtUtc = ScriptedRelationalStore.Now(), AckedSeq = Interlocked.Increment(ref _sequence) };
                    return Task.FromResult(true);
                };
                store.IsAcknowledged = id => Task.FromResult<bool?>(_rows.TryGetValue(id, out var row) && row.AckedAtUtc is not null);
            }

            /// <summary>What happens between the commit of an insert and its reply.</summary>
            public Func<Task>? BeforeTheReply { get; set; }

            private Task<IReadOnlyList<ScriptedRelationalStore.Row>> Rows(Func<ScriptedRelationalStore.Row, bool> asked, bool headers)
                => Task.FromResult<IReadOnlyList<ScriptedRelationalStore.Row>>(
                    [.. _rows.Values.Where(asked).OrderBy(row => row.CreatedAtUtc).Select(row => headers && row.AckedAtUtc is not null ? row with { EnvelopeJson = null } : row)]);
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
    }
}
