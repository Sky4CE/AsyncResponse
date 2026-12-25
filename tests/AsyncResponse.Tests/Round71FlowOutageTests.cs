using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using Amazon.DynamoDBv2;
using AsyncResponse.DurableFlows.Cosmos;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.DurableFlows.MySql;
using AsyncResponse.DurableFlows.Oracle;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.Sqlite;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Testing;
using Microsoft.Azure.Cosmos;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using MySqlConnector;
using Npgsql;
using Oracle.ManagedDataAccess.Client;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// A flow store that is away for a while. Nobody else can take a run over meanwhile, so what an execution holds, its
/// delivery and its wait first of all, is given up once the store says so, and not because time passes.
/// </summary>
public sealed class Round71FlowOutageTests
{
    private const string FlowId = "r71-outage";

    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------------------------------------
    // The run waits, and the store goes away.

    /// <summary>
    /// The lease lasts for a minute, and the store is away for longer. The flow needs nothing from it meanwhile, so it waits
    /// on, and its wake-up stays in hand.
    /// </summary>
    [Theory]
    [InlineData("an answer", 120)]
    [InlineData("a timer", 120)]
    [InlineData("an answer", 600)]
    [InlineData("a timer", 600)]
    public async Task AFlowThatOnlyWaits_OutlivesAnOutageOfItsStore(string waitsFor, int outageSeconds)
    {
        await using var world = new World(WaitThenShip(waitsFor, TimeSpan.FromMinutes(15)));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();

        await world.CutOffForAsync(TimeSpan.FromSeconds(outageSeconds));
        if (waitsFor == "an answer")
            await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(20), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
        Assert.Equal(1, (await world.LedgerAsync()).Attempts);
    }

    /// <summary>
    /// The timer is due during the outage, with the lease still in hand or long over. The flow does not go on before the
    /// store has said that the run is still its own, and does not hold up the next job while it waits for that.
    /// </summary>
    [Theory]
    [InlineData(10)]
    [InlineData(90)]
    public async Task ATimerThatIsDueWhileTheStoreIsAway_GoesOnOnceItIsBack(int dueAfterSeconds)
    {
        await using var world = new World(WaitThenShip("a timer", TimeSpan.FromMinutes(5)));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        await world.PassAsync(TimeSpan.FromMinutes(5) - TimeSpan.FromSeconds(dueAfterSeconds + 5));

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromMinutes(3));
        Assert.True(wakeUp.Deliveries == 1, $"the wake-up was given back: {wakeUp}");
        Assert.Equal(0, world.Shipped);
        var other = world.Host.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await other.EndAsync();
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
    }

    /// <summary>
    /// The answer comes during the outage, and the channel forgets it at once. The execution keeps it, stores it when the
    /// store is back, and goes on with it.
    /// </summary>
    [Theory]
    [InlineData(10)]
    [InlineData(90)]
    public async Task AnAnswerThatComesWhileTheStoreIsAway_IsStored_AndTheFlowGoesOnWithIt(int afterSeconds)
    {
        await using var world = new World(WaitThenShip("an answer"));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromSeconds(afterSeconds));
        await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(3));
        Assert.Equal(0, world.Shipped);
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
        Assert.Single(world.Requests);
    }

    /// <summary>
    /// The step's time is up during the outage. That is news for the flow like at any other time, once the run is known to be
    /// its own, and the step is not started again behind its back.
    /// </summary>
    [Fact]
    public async Task ATimeoutDuringTheOutage_ReachesTheFlow_OnceTheStoreIsBack()
    {
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: TimeSpan.FromMinutes(5));
            }
            catch (TimeoutException)
            {
                await world.ShipAsync(flow);
            }
        });
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        await world.PassAsync(TimeSpan.FromMinutes(3));

        await world.CutOffForAsync(TimeSpan.FromMinutes(4));
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
        Assert.Single(world.Requests);
    }

    /// <summary>
    /// One worker alone is cut off from the store. Another one takes the run over, and both wait for the same thing. When the
    /// first one is back, during the wait or after its end, it finds that out and writes nothing.
    /// </summary>
    [Theory]
    [InlineData("an answer", false)]
    [InlineData("a timer", false)]
    [InlineData("a timer", true)]
    public async Task AWorkerThatWasCutOffAlone_LeavesTheRunToTheOneThatHasTakenItOver(string waitsFor, bool isBackAfterTheEnd)
    {
        await using var world = new World(WaitThenShip(waitsFor, TimeSpan.FromMinutes(6)), hosts: 2);
        var (alone, other) = (world.Hosts[0], world.Hosts[1]);
        var first = await world.StartAsync();
        await world.WaitsAsync();

        alone.Store.IsAway = true;
        world.Receiver = other;
        await world.PassAsync(TimeSpan.FromSeconds(90));
        var second = await other.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => world.Waits >= 2);
        if (isBackAfterTheEnd)
            await world.PassAsync(TimeSpan.FromMinutes(10), until: () => second.IsSettled);
        var written = alone.Store.Writes;
        alone.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(1));

        Assert.IsType<DurableFlowLeaseLostException>(first.Failures.First());
        Assert.Equal(written, alone.Store.Writes);
        if (waitsFor == "an answer")
            await other.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(20), until: () => first.IsSettled && second.IsSettled);
        Assert.True((await world.LedgerAsync()).Status is FlowRunStatus.Succeeded, $"its wake-ups: {first}; {second}");
        Assert.Equal((1, false, false), (world.Shipped, first.IsDead, second.IsDead));
    }

    /// <summary>
    /// One worker alone cannot get to the store: its network, its connection pool, a password that it does not have yet. The
    /// wake-up in its hands is all that would continue the run elsewhere. So it lets go of the run, after as long as a wake-up
    /// waits for a lease at most, or as soon as its lease is over where the store says that waiting does not help. Whoever gets
    /// the wake-up next takes the wait up.
    /// </summary>
    [Theory]
    [InlineData("an answer", "failures")]
    [InlineData("a timer", "failures")]
    [InlineData("an answer", "silence")]
    [InlineData("an answer", "a refusal")]
    [InlineData("a timer", "a refusal")]
    [InlineData("an answer", "a ledger it cannot read")]
    public async Task AWorkerThatAloneCannotGetToTheStore_LetsGoOfTheRun(string waitsFor, string gets)
    {
        await using var world = new World(
            WaitThenShip(waitsFor, TimeSpan.FromMinutes(20)), hosts: 2, configure: static options => options.MaxLeaseContentionWait = TimeSpan.FromMinutes(10));
        var (alone, other) = (world.Hosts[0], world.Hosts[1]);
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        world.Receiver = other;

        alone.Store.FailsWith = gets == "a refusal" ? static () => new InvalidOperationException("The login has been refused.") : null;
        alone.Store.IsSilent = gets == "silence";
        alone.Store.IsAway = true;
        if (gets == "a ledger it cannot read")
        {
            // The store is back, and a newer build has written the ledger meanwhile.
            await world.PassAsync(TimeSpan.FromSeconds(90));
            alone.Store.FailsToRead = static () => new FlowStateUnreadableException(FlowId, "its schema version is newer than this build");
            alone.Store.IsAway = false;
        }
        else if (gets != "a refusal")
        {
            // The lease lasts for a minute, and the patience for another ten.
            await world.PassAsync(TimeSpan.FromMinutes(10));
            Assert.True(wakeUp.Failures.IsEmpty, $"the run was given up too early: {wakeUp}");
        }

        await world.PassAsync(TimeSpan.FromMinutes(3), until: () => world.Waits >= 2);
        Assert.True(world.Waits >= 2, $"nobody else has got the run; its wake-up: {wakeUp}");
        Assert.IsType<DurableFlowLeaseLostException>(Assert.Single(wakeUp.Failures));
        if (waitsFor == "an answer")
        {
            // What comes for the one that has let go is recovered.
            Assert.Single(await alone.Services.GetRequiredService<IRecoveryStateStore>().GetAllAsync(world.Requests.Single()));
            await other.AnswerAsync(world.Requests.Single());
        }

        // A wake-up that was delivered before is replaced by a fresh one, which the run waits under.
        await world.PassAsync(TimeSpan.FromMinutes(30), until: () => world.Broker.Messages.All(static message => message.IsSettled));
        await world.AssertShippedOnceAsync(wakeUp, deliveries: 2);
        Assert.DoesNotContain(world.Broker.Messages, static message => message.IsDead);
        Assert.Equal(waitsFor == "an answer" ? 1 : 0, world.Requests.Count);
    }

    /// <summary>
    /// The answer is here when the worker lets go of the run, and nowhere else. It is offered to the store until that takes it, and
    /// the next delivery goes on with it. (Pins what is kept of the wait; passes before too.)
    /// </summary>
    [Fact]
    public async Task AnAnswerInHand_IsStored_AlsoWhenTheRunHasBeenLetGo()
    {
        await using var world = new World(WaitThenShip("an answer"), configure: static options => options.MaxLeaseContentionWait = TimeSpan.FromMinutes(4));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromSeconds(90));
        await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(6));
        Assert.Equal(0, world.Shipped);
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 2);
        Assert.Single(world.Requests);
    }

    /// <summary>
    /// An operator changes the run while the store is away for this worker only. Nothing of the flow happens after that here.
    /// </summary>
    [Theory]
    [InlineData("an answer", FlowRunStatus.Suspended)]
    [InlineData("a timer", FlowRunStatus.Suspended)]
    [InlineData("a timer", FlowRunStatus.Failed)]
    public async Task ARunThatWasChangedDuringTheOutage_DoesNotGoOnHere(string waitsFor, FlowRunStatus status)
    {
        await using var world = new World(WaitThenShip(waitsFor, TimeSpan.FromMinutes(3)));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromSeconds(90));
        await world.ChangeAsync(state => state.Status = status);
        await world.PassAsync(TimeSpan.FromMinutes(2));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        Assert.False(wakeUp.IsDead, $"{wakeUp}");
        Assert.IsType<DurableFlowLeaseLostException>(Assert.Single(wakeUp.Failures));
        Assert.Equal(0, world.Shipped);
        Assert.Equal(status, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// A store that never comes back does not hold a due timer's delivery for ever: after the time that a wake-up waits for a
    /// lease at most, counted from the end of its own, the transport gets it back, and with it its limit on deliveries.
    /// </summary>
    [Fact]
    public async Task AStoreThatStaysAway_CostsTheFirstDelivery_AfterTheTimeAWakeUpWaitsAtMost()
    {
        await using var world = new World(
            WaitThenShip("a timer", TimeSpan.FromMinutes(5)),
            configure: static options => options.MaxLeaseContentionWait = TimeSpan.FromMinutes(10));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        await world.PassAsync(TimeSpan.FromMinutes(3));

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromMinutes(10));
        Assert.True(wakeUp.Failures.IsEmpty, $"the delivery was given up too early: {wakeUp}");
        await world.PassAsync(TimeSpan.FromMinutes(2), until: () => !wakeUp.Failures.IsEmpty);

        Assert.IsType<DurableFlowLeaseLostException>(Assert.Single(wakeUp.Failures));
        Assert.Equal(0, world.Shipped);
    }

    /// <summary>
    /// A broker may keep a message for so long and no longer, in whosever hands it is. Here it is over before the store is back, so
    /// nothing comes of giving it back: not for the answer that the worker has held for the store, nor for a timer. The run
    /// gets a fresh message instead.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task ARunWhoseMessageEndsInHand_GetsAFreshOne(string waitsFor)
    {
        await using var world = new World(
            WaitThenShip(waitsFor, TimeSpan.FromMinutes(40)), configure: static options => options.MaxLeaseContentionWait = TimeSpan.FromMinutes(10));
        world.Broker.KeepsAMessageFor = TimeSpan.FromMinutes(20);
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromMinutes(2));
        if (waitsFor == "an answer")
            await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(25));
        Assert.Equal(0, world.Shipped);
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(20), until: () => world.Broker.Messages.All(static message => message.IsSettled));

        var fresh = world.Broker.Messages.Last();
        Assert.True(fresh != wakeUp, $"nothing will ever wake the run up: {wakeUp}");
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync()).Status, world.Shipped));
        Assert.InRange(world.Broker.Messages.Count, 2, 4);
        Assert.True(world.Requests.Count <= 1, "the request was sent again");
    }

    /// <summary>
    /// The same for a run whose last executions have all led nowhere. A fresh message begins with a delivery count of one, and
    /// such a run is to come to the limit. Without a message it does not, so somebody has to hear of it. But one whose
    /// answer has been stored in the end has got further, and goes on.
    /// </summary>
    [Theory]
    [InlineData("a timer")]
    [InlineData("an answer")]
    public async Task ARunThatHasLedNowhere_GetsAFreshMessage_OnlyWithItsAnswerStored(string waitsFor)
    {
        await using var world = new World(
            WaitThenShip(waitsFor, TimeSpan.FromMinutes(40)), configure: static options => options.MaxLeaseContentionWait = TimeSpan.FromMinutes(10));
        await world.CreateAsync();
        await world.ChangeAsync(static state => state.AttemptsWithoutProgress = DurableFlowExecutor.MaxAttemptsWithoutProgress);
        world.Broker.KeepsAMessageFor = TimeSpan.FromMinutes(4);
        var wakeUp = await world.Host.WakeUpAsync();
        await world.WaitsAsync();

        // The wait would have been handed over to a fresh message in time, but that takes the store.
        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromMinutes(1));
        if (waitsFor == "an answer")
            await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(12));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => world.Broker.Messages.All(static message => message.IsSettled));

        var warnings = world.Host.Log.Of(LogLevel.Warning).Where(static line => line.Contains("came to its end in the broker", StringComparison.Ordinal)).ToArray();
        Assert.True(warnings.Length == 1, $"{warnings.Length} warnings; its wake-up: {wakeUp}");
        Assert.Contains(FlowId, warnings[0], StringComparison.Ordinal);
        if (waitsFor == "an answer")
        {
            Assert.Equal((FlowRunStatus.Succeeded, 1, 1), ((await world.LedgerAsync()).Status, world.Shipped, world.Requests.Count));
            return;
        }

        Assert.Contains("ResumeAsync", warnings[0], StringComparison.Ordinal);
        Assert.Equal((1, true, FlowRunStatus.Running), (world.Broker.Messages.Count, wakeUp.IsDropped, (await world.LedgerAsync()).Status));
    }

    /// <summary>
    /// The host stops during the outage. Nothing has failed, so the delivery goes back as it does from any wait on a stopping
    /// host, and at once: the store cannot be asked for a hand-over. Flow code cannot make a failure of it.
    /// </summary>
    [Theory]
    [InlineData("an answer", 10)]
    [InlineData("an answer", 90)]
    [InlineData("a timer", 10)]
    [InlineData("a timer", 90)]
    [InlineData("a timer that is due", 90)]
    [InlineData("an answer", 10, true)]
    [InlineData("an answer", 90, true)]
    [InlineData("a timer", 90, true)]
    [InlineData("a timer that is due", 90, true)]
    public async Task AHostThatStopsDuringTheOutage_HandsTheDeliveryBack(string waitsFor, int afterSeconds, bool flowWrapsFailures = false)
    {
        var isDue = waitsFor == "a timer that is due";
        var waitThenShip = WaitThenShip(isDue ? "a timer" : waitsFor, isDue ? TimeSpan.FromSeconds(45) : TimeSpan.FromHours(1));
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await waitThenShip(flow, world);
            }
            catch (Exception ex) when (flowWrapsFailures)
            {
                throw new InvalidOperationException("the order has failed", ex);
            }
        });
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromSeconds(afterSeconds));
        Assert.True(wakeUp.Failures.IsEmpty, $"the delivery ended before the host stopped: {wakeUp}");

        world.Host.Lifetime.StopApplication();
        await world.PassAsync(TimeSpan.FromSeconds(10), until: () => !wakeUp.Failures.IsEmpty);

        Assert.IsType<DurableFlowInterruptedException>(Assert.Single(wakeUp.Failures));
        Assert.Equal(0, world.Shipped);
    }

    /// <summary>
    /// The answer is stored, and the run waits for its turn behind another job when the store goes away. Its turn comes
    /// during the outage, with the lease still in hand or long over, or after it. Flow code goes on once both are there: the
    /// turn, and the store's word. Until then the place is for others.
    /// </summary>
    [Theory]
    [InlineData(true, 10)]
    [InlineData(true, 90)]
    [InlineData(false, 90)]
    public async Task ARunThatWaitsForItsTurn_OutlivesAnOutageOfItsStore(bool turnComesDuringTheOutage, int afterSeconds)
    {
        await using var world = new World(WaitThenShip("an answer"));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        var other = world.Host.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.Host.AnswerAsync(world.Requests.Single());
        await world.UntilAsync(async () => (await world.LedgerAsync()).Steps!["wait"].Completed);

        world.Host.Store.IsAway = true;
        await world.PassAsync(TimeSpan.FromSeconds(afterSeconds));
        if (turnComesDuringTheOutage)
        {
            await other.EndAsync();
            await world.PassAsync(TimeSpan.FromSeconds(5));
            var third = world.Host.StartAnotherJob();
            await third.Runs.WaitAsync(Guard);
            await third.EndAsync();
        }

        await world.PassAsync(TimeSpan.FromSeconds(120 - afterSeconds));
        Assert.Equal(0, world.Shipped);
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromSeconds(30));
        await other.EndAsync();
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
    }

    /// <summary>
    /// Its turn does not come, so the run is to go on under a fresh message. That is stored first, and the store is away at that
    /// moment. The run waits for it, as it has waited for its turn.
    /// </summary>
    [Fact]
    public async Task ARunWhoseTurnDoesNotCome_IsHandedOver_OnceTheStoreIsBack()
    {
        await using var world = new World(WaitThenShip("an answer"));
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        var other = world.Host.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.Host.AnswerAsync(world.Requests.Single());
        await world.UntilAsync(async () => (await world.LedgerAsync()).Steps!["wait"].Completed);
        await world.PassAsync(DurableFlowContext.TurnLimit - TimeSpan.FromSeconds(20));

        await world.CutOffForAsync(TimeSpan.FromMinutes(3));
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => wakeUp.IsSettled);
        Assert.True(wakeUp is { IsSettled: true, Failures.IsEmpty: true }, $"the run was not handed over: {wakeUp}");

        var fresh = world.Broker.Messages.Last();
        await other.EndAsync();
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => fresh.IsSettled);
        await world.AssertShippedOnceAsync(fresh, deliveries: 1);
        Assert.Single(world.Requests);
    }

    // ---------------------------------------------------------------------------------------------
    // A delivery comes while the store is away.

    /// <summary>
    /// A wake-up, or the start of a run, waits for the store in hand, as it waits for a lease that somebody else holds, and
    /// lets other jobs run meanwhile. Failed at once instead, it would be with the dead letters within half a minute.
    /// </summary>
    [Theory]
    [InlineData(false, 120)]
    [InlineData(true, 120)]
    [InlineData(false, 600)]
    [InlineData(true, 600)]
    public async Task ADeliveryThatComesWhileTheStoreIsAway_WaitsForIt(bool isStart, int outageSeconds)
    {
        await using var world = new World(static (flow, world) => world.ShipAsync(flow));
        if (!isStart)
            await world.CreateAsync();
        world.Host.Store.IsAway = true;

        var delivery = isStart ? await world.StartAsync() : await world.Host.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromSeconds(outageSeconds));
        Assert.True(delivery.Failures.IsEmpty, $"the delivery did not wait: {delivery}");
        var other = world.Host.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await other.EndAsync();
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => delivery.IsSettled);

        await world.AssertShippedOnceAsync(delivery, deliveries: 1);
        // One line when it begins, then one a minute at most, and one when it is over.
        static bool SaysThatItWaits(string line) => line.Contains(FlowId, StringComparison.Ordinal) && line.Contains("The flow store is away", StringComparison.Ordinal);
        Assert.InRange(world.Host.Log.Of(LogLevel.Warning).Count(SaysThatItWaits), 1, outageSeconds / 60 + 1);
        Assert.Single(world.Host.Log.Of(LogLevel.Information), static line => line.Contains(FlowId, StringComparison.Ordinal) && line.Contains("The flow store is back", StringComparison.Ordinal));
    }

    /// <summary>
    /// All that a worker takes in waits for the store. The operator hears of that once a minute, whatever their number, and
    /// what it is; and once when the store is back.
    /// </summary>
    [Fact]
    public async Task HoweverManyDeliveriesWaitForTheStore_TheyAreOneWarningAMinute()
    {
        const int Count = 20;
        await using var world = new World(static (flow, world) => world.ShipAsync(flow));
        await world.CreateAsync();
        world.Host.Store.IsAway = true;
        for (var i = 0; i < Count; i++)
            await world.Host.WakeUpAsync();

        await world.PassAsync(TimeSpan.FromSeconds(200));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => world.Broker.Messages.All(static message => message.IsSettled));

        await world.AssertShippedOnceAsync(world.Broker.Messages.First(static message => message.Deliveries == 1), deliveries: 1);
        var warnings = world.Host.Log.Of(LogLevel.Warning).Where(static line => line.Contains("The flow store is away", StringComparison.Ordinal)).ToArray();
        Assert.True(warnings.Length is >= 3 and <= 4, $"{warnings.Length} warnings:\n{string.Join('\n', warnings.Take(10))}");
        Assert.All(warnings, static line => Assert.Contains(FlowId, line, StringComparison.Ordinal));
        Assert.All(warnings.Skip(1), static line => Assert.Contains($"in hand: {Count},", line, StringComparison.Ordinal));
        Assert.Single(world.Host.Log.Of(LogLevel.Information), static line => line.Contains("The flow store is back", StringComparison.Ordinal));
    }

    /// <summary>The store goes away just as the delivery has the lease of its run, or has read the ledger.</summary>
    [Theory]
    [InlineData("the lease")]
    [InlineData("the ledger")]
    public async Task AnOutageThatBeginsAsTheRunIsTaken_IsWaitedOutToo(string has)
    {
        await using var world = new World(static (flow, world) => world.ShipAsync(flow));
        await world.CreateAsync();
        world.Host.Store.GoesAwayAfter = has;

        var delivery = await world.Host.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromMinutes(3));
        Assert.True(world.Host.Store.IsAway);
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => delivery.IsSettled);

        await world.AssertShippedOnceAsync(delivery, deliveries: 1);
    }

    /// <summary>Past the time that a wake-up waits for a lease at most, the transport hears what is wrong.</summary>
    [Fact]
    public async Task ADeliveryGivesUpOnAStoreThatStaysAway()
    {
        await using var world = new World(
            static (flow, world) => world.ShipAsync(flow),
            configure: static options => options.MaxLeaseContentionWait = TimeSpan.FromMinutes(10));
        await world.CreateAsync();
        world.Host.Store.IsAway = true;

        var delivery = await world.Host.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromMinutes(9));
        Assert.True(delivery.Failures.IsEmpty, $"the delivery was given up too early: {delivery}");
        await world.PassAsync(TimeSpan.FromMinutes(2), until: () => !delivery.Failures.IsEmpty);

        Assert.Equal("the flow store is away", Assert.IsType<IOException>(Assert.Single(delivery.Failures)).Message);
    }

    /// <summary>The host stops while a delivery waits for the store: it goes back, and has not failed.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AHostThatStops_HandsADeliveryBack_ThatWaitsForTheStore(bool isStart)
    {
        await using var world = new World(static (flow, world) => world.ShipAsync(flow));
        if (!isStart)
            await world.CreateAsync();
        world.Host.Store.IsAway = true;
        var delivery = isStart ? await world.StartAsync() : await world.Host.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromSeconds(30));
        Assert.True(delivery.Failures.IsEmpty, $"the delivery did not wait: {delivery}");

        world.Host.Lifetime.StopApplication();
        await world.UntilAsync(() => Task.FromResult(!delivery.Failures.IsEmpty));

        Assert.IsType<DurableFlowInterruptedException>(Assert.Single(delivery.Failures));
    }

    /// <summary>
    /// A table of the wrong shape, a ledger nobody can read: waiting changes nothing about them, and the attempt fails at
    /// once. (Pins the limit; passes before too.)
    /// </summary>
    [Theory]
    [InlineData("refused")]
    [InlineData("unreadable")]
    [InlineData("disposed")]
    public async Task AFailureThatIsNoOutage_FailsTheDeliveryAtOnce(string kind)
    {
        await using var world = new World(static (flow, world) => world.ShipAsync(flow));
        await world.CreateAsync();
        world.Host.Store.FailsWith = kind switch
        {
            "refused" => static () => new InvalidOperationException("The table has the wrong shape."),
            "disposed" => static () => new ObjectDisposedException("NpgsqlDataSource"),
            _ => static () => new FlowStateUnreadableException(FlowId, "its JSON is cut off")
        };

        var delivery = await world.Host.WakeUpAsync();
        await world.UntilAsync(() => Task.FromResult(!delivery.Failures.IsEmpty));

        Assert.IsType(world.Host.Store.FailsWith().GetType(), delivery.Failures.First());
    }

    // ---------------------------------------------------------------------------------------------
    // The store leads to a former primary.

    /// <summary>
    /// After a failover the pool of the store leads to the former primary, which refuses every write. The store empties the
    /// pool then, every ten seconds at most. So whatever the engine repeats comes again after more than that: sooner, it
    /// would find the same server, and put another connection to it into the pool.
    /// </summary>
    [Theory]
    [InlineData("a checkpoint")]
    [InlineData("a renewal")]
    [InlineData("a lease in doubt")]
    [InlineData("a wake-up")]
    [InlineData("an answer in hand")]
    public async Task AServerThatTakesNoWrites_IsLeftAloneForTenSeconds(string repeated)
    {
        static Exception Refusal() => new ReadOnlyServerException("Whether the run is still this worker's", "PostgreSQL");
        await using var world = new World(async (flow, world) =>
        {
            if (repeated is "a lease in doubt" or "an answer in hand")
                await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: TimeSpan.FromDays(7));
            await flow.StepAsync("charge", async () =>
            {
                if (repeated is not ("a checkpoint" or "a renewal"))
                    return;
                world.Host.Store.FailsWith = Refusal;
                if (repeated == "a renewal")
                    await world.SleepAsync(TimeSpan.FromSeconds(57));
            });
            await world.ShipAsync(flow);
        });
        if (repeated == "a wake-up")
        {
            await world.CreateAsync();
            world.Host.Store.FailsWith = Refusal;
        }

        var wakeUp = repeated == "a wake-up" ? await world.Host.WakeUpAsync() : await world.StartAsync();
        if (repeated is "a lease in doubt" or "an answer in hand")
        {
            await world.WaitsAsync();
            var calls = 0;
            // An answer is held without the lease once that is lost, over a failure that is no outage.
            world.Host.Store.FailsWith = () => repeated == "an answer in hand" && Interlocked.Increment(ref calls) == 1 ? new InvalidOperationException("no such column") : Refusal();
            if (repeated == "an answer in hand")
            {
                await world.Host.AnswerAsync(world.Requests.Single());
                await world.UntilAsync(() => Task.FromResult(!world.Host.Store.Failed.IsEmpty));
            }
        }

        // As long as a checkpoint is repeated under a lease of one minute, and a renewal that begins after twenty seconds of it.
        await world.PassAsync(TimeSpan.FromSeconds(repeated switch { "a checkpoint" => 30, "a renewal" => 50, _ => 120 }));
        world.Host.Store.FailsWith = null;
        if (repeated == "a lease in doubt")
            await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: repeated == "an answer in hand" ? 2 : 1);
        string[] of = repeated switch
        {
            "a checkpoint" => [nameof(IFlowStateStore.TryUpdateAsync), nameof(IFlowStateStore.LoadCurrentAsync)],
            "a wake-up" => [nameof(IFlowStateStore.TryAcquireLeaseAsync)],
            "an answer in hand" => [nameof(IFlowStateStore.LoadAsync)],
            _ => [nameof(IFlowStateStore.TryRenewLeaseAsync)]
        };
        var times = world.Host.Store.Failed.Where(failed => of.Contains(failed.Call)).Select(static failed => failed.At).ToArray();
        Assert.True(times.Length >= 3, $"{repeated} was tried {times.Length} times");
        Assert.All(times.Zip(times.Skip(1)), pair => Assert.True(pair.Second - pair.First >= TimeSpan.FromSeconds(10), $"{repeated} came again after {pair.Second - pair.First}"));
    }

    // ---------------------------------------------------------------------------------------------
    // What counts as an outage.

    /// <summary>
    /// Each store goes by what its own driver reports: a server that is away, has too much to do, or has just handed its role
    /// over takes the call later. What says that the statement, the login or the ledger is wrong comes again however long one
    /// waits.
    /// </summary>
    [Theory]
    [MemberData(nameof(DriverErrors))]
    public void AnOutage_IsToldFromEveryOtherFailure(string error)
    {
        var (store, failure, isOutage) = Errors[error];

        // The members look at nothing but the exception, and a store of a real server cannot be built without one.
        var asked = store is null ? new InMemoryFlowStateStore() : (IFlowStateStore)RuntimeHelpers.GetUninitializedObject(store);

        Assert.Equal(isOutage, FlowStoreOutages.IsOutage(asked, failure()));
        Assert.Equal(error.EndsWith("a former primary", StringComparison.Ordinal), FlowStoreOutages.PauseAfter(asked, failure(), TimeSpan.Zero) >= TimeSpan.FromSeconds(10));
    }

    public static TheoryData<string> DriverErrors() => new(Errors.Keys);

    private static readonly Dictionary<string, (Type? Store, Func<Exception> Error, bool IsOutage)> Errors = new()
    {
        ["PostgreSQL: the server is shutting down"] = (typeof(PostgreSqlFlowStateStore), static () => new PostgresException("", "", "", "57P01"), true),
        ["PostgreSQL: a former primary"] = (typeof(PostgreSqlFlowStateStore), static () => new PostgresException("", "", "", "25006"), true),
        ["PostgreSQL: the connection broke"] = (typeof(PostgreSqlFlowStateStore), static () => new NpgsqlException("", new EndOfStreamException()), true),
        ["PostgreSQL: no such table"] = (typeof(PostgreSqlFlowStateStore), static () => new PostgresException("", "", "", "42P01"), false),
        ["PostgreSQL: wrong password"] = (typeof(PostgreSqlFlowStateStore), static () => new PostgresException("", "", "", "28P01"), false),
        ["SQL Server: the connection broke"] = (typeof(SqlServerFlowStateStore), static () => RelationalSharedHelperTests.SqlExceptionWith(10054, 20), true),
        ["SQL Server: the database cannot be opened"] = (typeof(SqlServerFlowStateStore), static () => RelationalSharedHelperTests.SqlExceptionWith(4060, 11), true),
        ["SQL Server: a former primary"] = (typeof(SqlServerFlowStateStore), static () => RelationalSharedHelperTests.SqlExceptionWith(3906, 16), true),
        ["SQL Server: no such table"] = (typeof(SqlServerFlowStateStore), static () => RelationalSharedHelperTests.SqlExceptionWith(208, 16), false),
        ["MongoDB: the connection broke"] = (typeof(MongoDbFlowStateStore), static () => new MongoConnectionException(MongoReplicationTimeouts.Connection, ""), true),
        ["MongoDB: a login that broke off"] = (typeof(MongoDbFlowStateStore), static () => new MongoAuthenticationException(MongoReplicationTimeouts.Connection, "", new MongoConnectionException(MongoReplicationTimeouts.Connection, "")), true),
        ["MongoDB: wrong password"] = (typeof(MongoDbFlowStateStore), static () => new MongoAuthenticationException(MongoReplicationTimeouts.Connection, "", new MongoCommandException(MongoReplicationTimeouts.Connection, "Authentication failed.", new BsonDocument(), new BsonDocument("code", 18))), false),
        ["MongoDB: no majority took the write in"] = (typeof(MongoDbFlowStateStore), static () => MongoReplicationTimeouts.Write(), true),
        ["MongoDB: any other failure"] = (typeof(MongoDbFlowStateStore), static () => new MongoException(""), false),
        ["MySQL: a former primary"] = (typeof(MySqlFlowStateStore), static () => Of<MySqlException>((MySqlErrorCode)1290), true),
        ["MySQL: the server is shutting down"] = (typeof(MySqlFlowStateStore), static () => Of<MySqlException>((MySqlErrorCode)1053), true),
        ["MySQL: no such table"] = (typeof(MySqlFlowStateStore), static () => Of<MySqlException>((MySqlErrorCode)1146), false),
        ["Oracle: no listener"] = (typeof(OracleFlowStateStore), static () => Of<OracleException>(12541), true),
        ["Oracle: the pool gave no connection in time"] = (typeof(OracleFlowStateStore), static () => Of<OracleException>(50000), true),
        ["Oracle: a former primary"] = (typeof(OracleFlowStateStore), static () => Of<OracleException>(16000), true),
        ["Oracle: no such table"] = (typeof(OracleFlowStateStore), static () => Of<OracleException>(942), false),
        ["SQLite: the file is locked"] = (typeof(SqliteFlowStateStore), static () => new SqliteException("", 5), true),
        ["SQLite: a wrong statement"] = (typeof(SqliteFlowStateStore), static () => new SqliteException("", 1), false),
        ["Cosmos DB: the service is unavailable"] = (typeof(CosmosFlowStateStore), static () => Cosmos(HttpStatusCode.ServiceUnavailable), true),
        ["Cosmos DB: the region lags behind the session"] = (typeof(CosmosFlowStateStore), static () => Cosmos(HttpStatusCode.NotFound, 1002), true),
        ["Cosmos DB: the client gave up"] = (typeof(CosmosFlowStateStore), static () => new OperationCanceledException(), true),
        ["Cosmos DB: no such container"] = (typeof(CosmosFlowStateStore), static () => Cosmos(HttpStatusCode.NotFound), false),
        ["Cosmos DB: wrong key"] = (typeof(CosmosFlowStateStore), static () => Cosmos(HttpStatusCode.Unauthorized), false),
        ["DynamoDB: an error of the service"] = (typeof(DynamoDbFlowStateStore), static () => new AmazonDynamoDBException("") { StatusCode = HttpStatusCode.InternalServerError }, true),
        ["DynamoDB: throttled"] = (typeof(DynamoDbFlowStateStore), static () => new AmazonDynamoDBException("") { StatusCode = HttpStatusCode.BadRequest, ErrorCode = "ThrottlingException" }, true),
        ["DynamoDB: a wrong request"] = (typeof(DynamoDbFlowStateStore), static () => new AmazonDynamoDBException("") { StatusCode = HttpStatusCode.BadRequest, ErrorCode = "ValidationException" }, false),
        ["EF Core: what its provider calls transient"] = (typeof(EFCoreFlowStateStore<DbContext>), static () => new InvalidOperationException("", RelationalSharedHelperTests.SqlExceptionWith(49918, 16)), true),
        ["EF Core: repeated in vain"] = (typeof(EFCoreFlowStateStore<DbContext>), static () => new RetryLimitExceededException("", new InvalidOperationException()), true),
        ["EF Core: the connection broke"] = (typeof(EFCoreFlowStateStore<DbContext>), static () => RelationalSharedHelperTests.SqlExceptionWith(0, 20), true),
        ["EF Core: a former primary"] = (typeof(EFCoreFlowStateStore<DbContext>), static () => new DbUpdateException("", Of<MySqlException>((MySqlErrorCode)1836)), true),
        ["EF Core on SQL Server: a former primary"] = (typeof(EFCoreFlowStateStore<DbContext>), static () => new InvalidOperationException("", RelationalSharedHelperTests.SqlExceptionWith(3906, 16)), true),
        ["EF Core: no such table"] = (typeof(EFCoreFlowStateStore<DbContext>), static () => RelationalSharedHelperTests.SqlExceptionWith(208, 16), false),
        ["any store: a question to a former primary"] = (null, static () => new ReadOnlyServerException("Whether the run exists", "PostgreSQL"), true),
        ["any store: a time-out"] = (null, static () => new InvalidOperationException("", new TimeoutException()), true),
        ["any store: no route to the server"] = (null, static () => new HttpRequestException("", new SocketException()), true),
        ["any store: the connection broke"] = (null, static () => new IOException(), true),
        ["any store: a missing assembly"] = (null, static () => new FileNotFoundException(), false),
        ["any store: a failure without a cause"] = (null, static () => new InvalidOperationException(), false),
        ["any store: a wrong argument"] = (null, static () => new ArgumentException("", new TimeoutException()), false),
        ["any store: it is disposed"] = (null, static () => new ObjectDisposedException("", new TimeoutException()), false),
        ["any store: a ledger that cannot be read"] = (null, static () => new FlowStateUnreadableException(FlowId, "", new IOException()), false)
    };

    private static CosmosException Cosmos(HttpStatusCode status, int subStatus = 0) => new("", status, subStatus, "", 0);

    /// <summary>A driver's exception by its number; MySqlConnector and ODP.NET have no public constructor for one.</summary>
    private static T Of<T>(object number) where T : Exception
    {
        var constructor = typeof(T).GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)
            .Where(candidate => candidate.GetParameters() is [{ } first, ..] parameters && first.ParameterType == number.GetType()
                && parameters.Skip(1).All(static parameter => parameter.ParameterType == typeof(string) || parameter.ParameterType == typeof(int)))
            .OrderBy(static candidate => candidate.GetParameters().Length)
            .First();
        return (T)constructor.Invoke([number, .. constructor.GetParameters().Skip(1).Select(static parameter => parameter.ParameterType == typeof(int) ? 0 : (object)"")]);
    }

    /// <summary>
    /// The testing kit breaks the leases of a process it has "crashed". What still runs of that process must not take the run
    /// back by asking for its lease again, as a wait does whose lease has only run out.
    /// </summary>
    [Fact]
    public async Task ABrokenLease_IsNotTakenAgain()
    {
        await using var world = new World(WaitThenShip("an answer"), hosts: 2);
        var fresh = world.Hosts[1];
        var first = await world.StartAsync();
        await world.WaitsAsync();

        world.Ledgers.ExpireAllLeases();
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => !first.Failures.IsEmpty);
        Assert.IsType<DurableFlowLeaseLostException>(first.Failures.First());

        world.Receiver = fresh;
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => world.Waits >= 2);
        await fresh.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => world.Broker.Messages.All(static message => message.IsSettled));
        await world.AssertShippedOnceAsync(first, deliveries: 2);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    /// <summary>A flow that waits, for its only answer or for a timer, and then ships.</summary>
    private static Func<IDurableFlowContext, World, Task> WaitThenShip(string waitsFor, TimeSpan? timer = null) => async (flow, world) =>
    {
        if (waitsFor == "a timer")
            await flow.DelayAsync("wait", timer ?? throw new ArgumentNullException(nameof(timer)));
        else
            await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: TimeSpan.FromDays(7));
        await world.ShipAsync(flow);
    };

    /// <summary>Hosts that take the jobs of one broker and keep one run in one flow store. The clock is the test's.</summary>
    internal sealed class World : IAsyncDisposable
    {
        private int _shipped;
        private int _waits;
        private long _sleepsUntil;

        public World(Func<IDurableFlowContext, World, Task> flow, int hosts = 1, Action<DurableFlowOptions>? configure = null)
        {
            Ledgers = new InMemoryFlowStateStore(Clock);
            Broker = new Broker(this);
            Hosts = [.. Enumerable.Range(0, hosts).Select(_ => new Host(this, context => flow(context, this), configure))];
            Receiver = Hosts[0];
        }

        public VirtualTimeProvider Clock { get; } = new();

        /// <summary>What is really stored, whoever is cut off from it.</summary>
        public InMemoryFlowStateStore Ledgers { get; }

        public Broker Broker { get; }

        public IReadOnlyList<Host> Hosts { get; }

        public Host Host => Hosts[0];

        /// <summary>The host that gets what the broker delivers next.</summary>
        public Host Receiver { get; set; }

        /// <summary>The correlation ids of the requests that were sent.</summary>
        public ConcurrentQueue<string> Requests { get; } = new();

        /// <summary>How often the step after the wait has run.</summary>
        public int Shipped => Volatile.Read(ref _shipped);

        /// <summary>How many waits have begun.</summary>
        public int Waits => Volatile.Read(ref _waits);

        public void NoteWait() => Interlocked.Increment(ref _waits);

        public Task AskAsync(string correlationId)
        {
            Requests.Enqueue(correlationId);
            return Task.CompletedTask;
        }

        public Task ShipAsync(IDurableFlowContext flow) => flow.StepAsync("ship", () =>
        {
            Interlocked.Increment(ref _shipped);
            return Task.CompletedTask;
        });

        public async Task<Message> StartAsync()
        {
            await Host.Services.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, ParkInput>(new ParkInput(7), FlowId);
            return Broker.Messages.Last();
        }

        /// <summary>A run that has not been executed yet.</summary>
        public async Task CreateAsync()
        {
            var ledger = State(FlowId);
            ledger.FlowTypeName = typeof(ScriptedFlow).FullName;
            Assert.True(await Ledgers.TryCreateAsync(FlowId, ledger, TimeSpan.FromDays(60)));
        }

        public async Task<FlowState> LedgerAsync() => await Ledgers.LoadAsync(FlowId) ?? throw new InvalidOperationException("The ledger is gone.");

        /// <summary>Somebody who is not cut off changes the ledger.</summary>
        public async Task ChangeAsync(Action<FlowState> change)
            => Assert.True(await FlowStateConcurrency.MutateAsync(Ledgers, FlowId, TimeSpan.FromDays(60), Clock, state =>
            {
                change(state);
                return true;
            }));

        /// <summary>The run has come to its wait.</summary>
        public Task WaitsAsync(int waits = 1) => UntilAsync(() => Task.FromResult(Waits >= waits && !Broker.Messages.Any(static message => message.IsAtWork)));

        public async Task CutOffForAsync(TimeSpan outage)
        {
            Host.Store.IsAway = true;
            await PassAsync(outage);
            Host.Store.IsAway = false;
        }

        /// <summary>
        /// Time passes, a few seconds at a time and no faster than the machine keeps up with, and whoever is at work finishes that
        /// before it goes on. A lease loop may still be a step or two behind; no test depends on that.
        /// </summary>
        public async Task PassAsync(TimeSpan time, Func<bool>? until = null)
        {
            var step = TimeSpan.FromSeconds(Math.Clamp(Math.Floor(time.TotalSeconds / 40), 1, 10));
            var end = Clock.GetUtcNow() + time;
            await ComeToRestAsync();
            while (until?.Invoke() != true && end - Clock.GetUtcNow() is var left && left > TimeSpan.Zero)
            {
                Clock.Advance(left < step ? left : step);
                await ComeToRestAsync();
            }
        }

        private async Task ComeToRestAsync()
        {
            await Task.Delay(1); // for whoever was woken just now
            await Task.Run(KeepPaceAsync);

            // A delivery that has waited for the store, or for somebody else's lease, has no place yet when it gets its own. That
            // one is for a minute, a few steps here. (Not for ever: it may have to wait once more.)
            for (var looks = 0; looks < 300 && !SleepsAtWork && Hosts.Any(static host => host.Store.IsRunTaken); looks++)
                await Task.Delay(1);
            await UntilAsync(() => Task.FromResult(!Broker.Messages.Any(static message => message.IsAtWork) || SleepsAtWork));
        }

        /// <summary>
        /// Goes through the thread pool and asks for the time about as often as the engine does when a timer has woken it. What
        /// makes that slow makes this slow as well.
        /// </summary>
        private async Task KeepPaceAsync()
        {
            for (var hops = 0; hops < 20; hops++)
            {
                await Task.Yield();
                _ = Clock.GetUtcNow();
            }
        }

        /// <summary>
        /// Whether the execution at work waits for the clock as well: its step takes time, or a write is repeated. That is a
        /// timer more than the two of its lease. (Not asked with two hosts, whose leases have two each. Nothing is repeated at
        /// work there.)
        /// </summary>
        private bool SleepsAtWork
            => Clock.GetUtcNow().UtcTicks < Volatile.Read(ref _sleepsUntil) || (Hosts.Count == 1 && Clock.CountTimersOf(EngineGuardTimers.Owner) > 2);

        /// <summary>For the body of a step that takes time.</summary>
        public Task SleepAsync(TimeSpan time)
        {
            var timer = Task.Delay(time, Clock);
            Volatile.Write(ref _sleepsUntil, (Clock.GetUtcNow() + time).UtcTicks);
            return timer;
        }

        /// <summary>Waits for something that needs no time to pass.</summary>
        public async Task UntilAsync(Func<Task<bool>> condition)
        {
            using var guard = new CancellationTokenSource(Guard);
            while (!await condition())
                await Task.Delay(1, guard.Token);
        }

        public async Task AssertShippedOnceAsync(Message delivery, int deliveries)
        {
            var status = (await LedgerAsync()).Status;
            Assert.True(status is FlowRunStatus.Succeeded, $"the run is still {status}; its wake-up: {delivery}");
            Assert.True(delivery.Deliveries == deliveries, $"its wake-up: {delivery}");
            Assert.Equal(1, Shipped);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var host in Hosts)
                await host.DisposeAsync();
        }
    }

    /// <summary>
    /// A broker whose messages stay in hand for as long as their handler runs, and that counts every delivery. A failed one
    /// comes again after five seconds; the fifth is the last.
    /// </summary>
    internal sealed class Broker(World world) : IWorkerTransport
    {
        private const int MaxDeliveries = 5;
        private readonly ConcurrentQueue<Message> _messages = new();

        public IReadOnlyCollection<Message> Messages => _messages;

        /// <summary>At what age it drops a message; <c>null</c> for never.</summary>
        public TimeSpan? KeepsAMessageFor { get; set; }

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            var message = new Message(AsyncResponseJson.Serialize(job)) { EndsUtc = world.Clock.GetUtcNow().UtcDateTime + KeepsAMessageFor };
            _messages.Enqueue(message);
            // Nothing of the publisher's own context comes along over a broker.
            using (ExecutionContext.SuppressFlow())
                _ = Task.Run(() => DeliverAsync(message), CancellationToken.None);
            return Task.CompletedTask;
        }

        private async Task DeliverAsync(Message message)
        {
            // Nobody takes jobs on a host that stops.
            while (world.Receiver is { Lifetime.ApplicationStopping.IsCancellationRequested: false } host)
            {
                message.Deliveries++;
                if (await host.HandleAsync(message) is not { } failure)
                {
                    message.IsSettled = true;
                    return;
                }

                message.Failures.Enqueue(failure);
                if (message.Deliveries == MaxDeliveries)
                {
                    message.IsDead = message.IsSettled = true;
                    return;
                }

                await Task.Delay(TimeSpan.FromSeconds(5), world.Clock);
                if (message.EndsUtc <= world.Clock.GetUtcNow().UtcDateTime)
                {
                    message.IsDropped = message.IsSettled = true;
                    return;
                }
            }
        }
    }

    internal sealed class Message(string json)
    {
        private volatile int _deliveries;

        public string Json => json;

        public int Deliveries { get => _deliveries; set => _deliveries = value; }

        /// <summary>What its deliveries have ended with.</summary>
        public ConcurrentQueue<Exception> Failures { get; } = new();

        public volatile bool IsSettled;

        public volatile bool IsDead;

        /// <summary>When the broker drops it.</summary>
        public DateTime? EndsUtc { get; init; }

        public volatile bool IsDropped;

        public volatile DeliverySlot? InHand;

        /// <summary>Whether its handler has a place and has not said that it only waits.</summary>
        public bool IsAtWork => InHand is { State: DeliverySlotState.Running };

        public override string ToString()
            => $"{Deliveries} deliveries{(IsDead ? ", now with the dead letters" : IsDropped ? ", then dropped by the broker" : IsSettled ? ", settled" : "")}; ended with [{string.Join(", ", Failures.Select(static failure => failure.GetType().Name))}]";
    }

    /// <summary>One worker process with one place for jobs.</summary>
    internal sealed class Host : IAsyncDisposable
    {
        private readonly World _world;
        private readonly DeliverySlots _slots = new(places: 1, waitingLimit: 100);
        private readonly List<Job> _jobs = [];

        public Host(World world, Func<IDurableFlowContext, Task> flow, Action<DurableFlowOptions>? configure)
        {
            _world = world;
            Store = new Connection(world.Ledgers, world.Clock);
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(LevelLog.Typed<>)).AddSingleton(Log);
            services.AddSingleton<TimeProvider>(world.Clock);
            services.AddSingleton<IHostApplicationLifetime>(Lifetime);
            services.AddSingleton(new Script(context =>
            {
                Store.NoteThatFlowCodeBegins();
                return flow(context);
            }));
            services.AddSingleton<IDurableFlowExecutionObserver>(new Observer(world));
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows(options => configure?.Invoke(options))
                .WithDurableFlow<ScriptedFlow, ParkInput>();
            services.AddSingleton<IWorkerTransport>(world.Broker);
            services.AddSingleton<IFlowStateStore>(Store);
            Services = services.BuildServiceProvider();
        }

        public ServiceProvider Services { get; }

        public Connection Store { get; }

        public StoppingHost Lifetime { get; } = new();

        public LevelLog Log { get; } = new();

        /// <summary>A worker of this host handles a delivery.</summary>
        /// <returns>What it has failed with.</returns>
        public async Task<Exception?> HandleAsync(Message message)
        {
            var ended = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = _slots.RunAsync(async () =>
            {
                var slot = DeliverySlot.Current!;
                slot.IsRedelivery = message.Deliveries > 1;
                slot.MessageEndsUtc = message.EndsUtc;
                message.InHand = slot;
                await DeliverySlot.TakeTurnAsync();
                Exception? failure = null;
                try
                {
                    await Task.Run(() => Services.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(message.Json));
                }
                catch (Exception ex)
                {
                    failure = ex;
                }

                message.InHand = null;
                ended.SetResult(failure);
            });
            return await ended.Task;
        }

        /// <summary>Somebody wakes the run up once more.</summary>
        public async Task<Message> WakeUpAsync()
        {
            await Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IDurableFlowExecutor>(static executor => executor.ExecuteAsync(FlowId));
            return _world.Broker.Messages.Last();
        }

        public Task AnswerAsync(string correlationId)
            => Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "yes" }, correlationId).WaitAsync(Guard);

        /// <summary>The remote system refuses the request.</summary>
        public Task RefuseAsync(string correlationId)
            => Services.GetRequiredService<IAsyncResponsePublisher>().SetException(new InvalidOperationException("declined"), correlationId).WaitAsync(Guard);

        /// <summary>The subscriber takes a plain job, which runs until the test ends it.</summary>
        public Job StartAnotherJob()
        {
            var job = new Job();
            _jobs.Add(job);
            job.Handled = _slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                await job.RunAsync();
            });
            return job;
        }

        public async ValueTask DisposeAsync()
        {
            Store.IsAway = false;
            foreach (var job in _jobs)
                await job.EndAsync();
            await Services.DisposeAsync().AsTask().WaitAsync(Guard);
            Lifetime.Dispose();
        }
    }

    internal sealed class Job
    {
        private readonly TaskCompletionSource _runs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _ends = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Runs => _runs.Task;

        public Task Handled { get; set; } = Task.CompletedTask;

        public Task RunAsync()
        {
            _runs.TrySetResult();
            return _ends.Task;
        }

        public async Task EndAsync()
        {
            _ends.TrySetResult();
            await Handled.WaitAsync(Guard);
        }
    }

    /// <summary>One host's way to the flow store, which can be cut, lose the reply to a write or refuse one.</summary>
    internal sealed class Connection(InMemoryFlowStateStore ledgers, TimeProvider clock) : DelegatingFlowStateStore(ledgers)
    {
        private int _writes;
        private int _refuseWrites;
        private int _loseReplies;
        private volatile string? _lease;
        private volatile string? _begunWith;

        /// <summary>Whether a delivery has taken the run over this connection, and flow code is about to begin.</summary>
        public bool IsRunTaken => _lease is { } lease && lease != _begunWith && !IsAway && FailsWith is null;

        public void NoteThatFlowCodeBegins() => _begunWith = _lease;

        /// <summary>Whether no call gets through.</summary>
        public volatile bool IsAway;

        /// <summary>Whether a call that does not get through gets no answer at all.</summary>
        public volatile bool IsSilent;

        /// <summary>What every call fails with instead.</summary>
        public Func<Exception>? FailsWith { get; set; }

        /// <summary>What a look at the ledger fails with, while every other call gets through.</summary>
        public Func<Exception>? FailsToRead { get; set; }

        /// <summary>The calls that have failed with that, and when.</summary>
        public ConcurrentQueue<(string Call, DateTimeOffset At)> Failed { get; } = new();

        /// <summary>After what the store goes away: "the lease", once it is granted, or "the ledger", once it is read.</summary>
        public string? GoesAwayAfter { get; set; }

        /// <summary>How many checkpoints have been written over this connection.</summary>
        public int Writes => Volatile.Read(ref _writes);

        /// <summary>So many writes fail before they get anywhere.</summary>
        public int RefuseWrites { set => Volatile.Write(ref _refuseWrites, value); }

        /// <summary>So many writes are carried out, and their answer gets lost.</summary>
        public int LoseReplies { set => Volatile.Write(ref _loseReplies, value); }

        /// <summary>The answer to the write that marks this step as waiting gets lost, and with it, if so wanted, the store.</summary>
        public string? LosesReplyTo { get; set; }

        public bool IsAwayAfterwards { get; set; }

        private Task<T>? Failure<T>([CallerMemberName] string call = "")
        {
            if (FailsWith is not { } failure)
                return !IsAway ? null : IsSilent ? new TaskCompletionSource<T>().Task : Task.FromException<T>(new IOException("the flow store is away"));
            Failed.Enqueue((call, clock.GetUtcNow()));
            return Task.FromException<T>(failure());
        }

        private void Pass(string what)
        {
            if (GoesAwayAfter == what)
            {
                GoesAwayAfter = null;
                IsAway = true;
            }
        }

        private static bool Take(ref int count)
        {
            if (Volatile.Read(ref count) <= 0)
                return false;
            Interlocked.Decrement(ref count);
            return true;
        }

        public override Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => Failure<bool>() ?? base.TryCreateAsync(flowId, state, ttl, cancellationToken);

        public override async Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            var state = await (Failure<FlowState?>() ?? base.LoadAsync(flowId, cancellationToken));
            Pass("the ledger");
            return state;
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
            => Failure<FlowState?>()
                ?? (FailsToRead is { } unreadable ? Task.FromException<FlowState?>(unreadable()) : base.LoadCurrentAsync(flowId, cancellationToken));

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (Failure<bool>() is { } failure)
                return await failure;
            if (Take(ref _refuseWrites))
                throw new IOException("the flow store is away for a moment");
            if (!await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken))
                return false;
            Interlocked.Increment(ref _writes);
            if (LosesReplyTo is { } step && state.Steps?.GetValueOrDefault(step) is { PendingCorrelationId: not null })
            {
                LosesReplyTo = null;
                IsAway = IsAwayAfterwards;
                LoseReplies = 1;
            }

            return Take(ref _loseReplies) ? throw new IOException("the reply got lost") : true;
        }

        public override async Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            var acquired = await (Failure<bool>() ?? base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));
            if (acquired)
                _lease = leaseId;
            Pass("the lease");
            return acquired;
        }

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Failure<bool>() ?? base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        {
            if (_lease == leaseId)
                _lease = null;
            return Failure<bool>() ?? base.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);
        }

        public override Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
            => Failure<FlowLeaseObservation?>() ?? base.ObserveLeaseAsync(flowId, cancellationToken);
    }

    /// <summary>What a host logs, by level.</summary>
    internal sealed class LevelLog
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Line)> _lines = new();

        public IEnumerable<string> Of(LogLevel level) => _lines.Where(line => line.Level == level).Select(static line => line.Line);

        internal sealed class Typed<T>(LevelLog log) : ILogger<T>
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
                => log._lines.Enqueue((logLevel, formatter(state, exception)));
        }
    }

    internal sealed class Script(Func<IDurableFlowContext, Task> flow)
    {
        public Task RunAsync(IDurableFlowContext context) => flow(context);
    }

    internal sealed class ScriptedFlow(Script script) : IDurableFlow<ParkInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, ParkInput input) => script.RunAsync(flow);
    }

    private sealed class Observer(World world) : IDurableFlowExecutionObserver
    {
        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            world.NoteWait();
            return default;
        }
    }
}
