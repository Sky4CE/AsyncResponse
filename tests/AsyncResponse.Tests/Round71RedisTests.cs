using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Net;
using Xunit;
using PublishKind = AsyncResponse.Tests.RedisChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis channel: waits that share a correlation id in one process do not get in each other's way, a registration
/// whose delete failed is deleted later, a publish waits while nobody can tell who is live, and what a lost pub/sub
/// connection leaves in the log.
/// </summary>
public sealed class Round71RedisTests : IAsyncDisposable
{
    private const string CorrelationId = "corr";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly VirtualTimeProvider _clock = new();
    private readonly ChannelLog _logs = new();
    private readonly RecoverySpy _spy = new();
    private readonly Registrations _store = new();
    private readonly Waiters _waiters = new();
    private readonly Redis _redis;
    private readonly ServiceProvider _services;

    public Round71RedisTests()
    {
        _services = new ServiceCollection().AddSingleton<IRecoverySpy>(_spy).BuildServiceProvider();
        _redis = new Redis(_waiters);
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();

    // ---------------------------------------------------------------- waits that share an id

    [Fact]
    public async Task TwentyWaitsOnOneId_EachHaveTheirWholeBuffer()
    {
        // Twenty browsers watch one export. Sixty progress messages wait behind the first one, and then comes the
        // answer: 1,220 messages for this process, 61 for each wait.
        var channel = CreateChannel();
        using var busy = new Gate();
        var waiters = new List<IAsyncResponseWaiter<OperationResult>>();
        for (var i = 0; i < 20; i++)
        {
            waiters.Add(await channel.CreateResponseWaiter<OperationResult>(CorrelationId, async payload =>
            {
                await busy.Opened;
                return payload.Status is OperationStatus.Completed;
            }, TimeSpan.FromMinutes(5)));
        }

        for (var i = 0; i < 60; i++)
            await _waiters.DeliverToAllAsync(OperationStatus.Running);
        await _waiters.DeliverToAllAsync(OperationStatus.Completed);
        busy.Open();

        await EndAsync(Task.WhenAll(waiters.Select(static waiter => waiter.ResponseTask)));
        Assert.All(waiters, static waiter => Assert.True(waiter.ResponseTask.IsCompletedSuccessfully, $"A wait ended as {waiter.ResponseTask.Status}: {waiter.ResponseTask.Exception?.InnerException?.Message}"));
    }

    [Fact]
    public async Task ACleanUpThatRedisDoesNotAnswer_DoesNotKeepTheResponseFromTheOtherWaits()
    {
        var channel = CreateChannel();
        await using var first = await CreateWaiterAsync(channel);
        await using var second = await CreateWaiterAsync(channel);
        using var redis = new Gate();
        var deletes = 0;
        _store.BeforeDelete = _ => Interlocked.Increment(ref deletes) == 1 ? redis.Opened : Task.CompletedTask;

        await _waiters.DeliverToAllAsync(OperationStatus.Completed);

        await EndAsync(Task.WhenAll(first.ResponseTask, second.ResponseTask));
        Assert.True(first.ResponseTask.IsCompletedSuccessfully && second.ResponseTask.IsCompletedSuccessfully,
            $"The response is here, and the waits are {first.ResponseTask.Status} and {second.ResponseTask.Status}.");
    }

    [Fact]
    public async Task AWaitBesideOneWhosePredicateHangs_EndsWithItsOwnTimeout()
    {
        var channel = CreateChannel(options => options.DisposalDrainTimeout = TimeSpan.FromSeconds(10));
        var hangs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Gate? release = null;
        await using var hanging = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, async _ =>
        {
            hangs.TrySetResult();
            await release!.Opened;
            return true;
        }, TimeSpan.FromMinutes(5));
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, static _ => new ValueTask<bool>(false), TimeSpan.FromSeconds(2));
        using var predicate = release = new Gate();
        await _waiters.DeliverToAllAsync(OperationStatus.Running);
        await hangs.Task.WaitAsync(HangGuard);

        _clock.Advance(TimeSpan.FromSeconds(2));

        await EndAsync(waiter.ResponseTask);
        Assert.IsType<TimeoutException>(waiter.ResponseTask.Exception?.InnerException);
    }

    // ---------------------------------------------------------------- a delete that failed

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARegistrationThatCouldNotBeDeleted_IsDeletedLater_AndALateResponseRunsNoCallback(bool theClientSaysThatRedisIsBack)
    {
        // Redis is away when the wait times out. The answer that the outage has held up comes after that.
        var channel = CreateChannel();
        var waiter = await CreateRecoverableWaiterAsync(channel, TimeSpan.FromSeconds(4));
        var tries = 0;
        var isBack = false;
        _store.BeforeDelete = _ => Interlocked.Increment(ref tries) <= 2 && !Volatile.Read(ref isBack) ? Task.FromException(ConnectionLost()) : Task.CompletedTask;
        _clock.Advance(TimeSpan.FromSeconds(4));
        await EndAsync(waiter.ResponseTask);
        Assert.IsType<TimeoutException>(waiter.ResponseTask.Exception?.InnerException);
        await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);
        Assert.Single(_store.All);

        if (theClientSaysThatRedisIsBack)
        {
            Volatile.Write(ref isBack, true);
            _redis.Raise(restored: true, ConnectionType.Interactive);
            await EventuallyAsync(() => _store.All.Count == 0, "the registration to be deleted");
        }
        else
        {
            await DriveAsync(() => _store.All.Count == 0, "the registration to be deleted");
            Assert.Equal(3, tries);
        }

        await PublishAsync(channel, PublishKind.Response);
        Assert.Empty(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task ARegistrationThatWasSavedAfterItsWaitHadEnded_IsDeletedLaterAsWell()
    {
        // The response came while the registration was on its way to Redis, and the delete behind it did not get through.
        var channel = CreateChannel();
        var saving = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var redis = new Gate();
        _store.BeforeSave = () =>
        {
            saving.SetResult();
            return redis.Opened;
        };
        var creating = CreateRecoverableWaiterAsync(channel, TimeSpan.FromMinutes(5));
        await saving.Task.WaitAsync(HangGuard);
        await _waiters.DeliverToAllAsync(OperationStatus.Completed);
        await EventuallyAsync(() => _store.DeletesDone > 0, "the wait to clean up");
        var failures = 1;
        _store.BeforeDelete = _ => Interlocked.Decrement(ref failures) >= 0 ? Task.FromException(ConnectionLost()) : Task.CompletedTask;

        redis.Open();
        await using var waiter = await creating.WaitAsync(HangGuard);
        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully);
        Assert.Single(_store.All);

        await DriveAsync(() => _store.All.Count == 0, "the registration to be deleted");
    }

    [Fact]
    public async Task ASaveThatRedisDidNotAnswer_FailsTheWaitAtOnce_AndWhatItMayHaveWrittenIsDeletedLater()
    {
        // The registration is in Redis, and the reply got lost. A delete right behind it would wait in vain just as long.
        var channel = CreateChannel();
        _store.SaveFaultAfterwards = ConnectionLost();

        Assert.Same(_store.SaveFaultAfterwards, await Record.ExceptionAsync(() => CreateRecoverableWaiterAsync(channel, TimeSpan.FromMinutes(5))));

        Assert.Equal(0, _store.DeletesTried);
        Assert.Single(_store.All);
        await DriveAsync(() => _store.All.Count == 0, "the registration to be deleted");
    }

    [Fact]
    public async Task ASaveThatRedisDidNotAnswer_ThoughTheResponseIsHere_LeavesNothingBehindEither()
    {
        var channel = CreateChannel();
        var saving = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var redis = new Gate();
        _store.BeforeSave = () =>
        {
            saving.SetResult();
            return redis.Opened;
        };
        _store.SaveFaultAfterwards = ConnectionLost();
        var creating = CreateRecoverableWaiterAsync(channel, TimeSpan.FromMinutes(5));
        await saving.Task.WaitAsync(HangGuard);
        await _waiters.DeliverToAllAsync(OperationStatus.Completed);
        await EventuallyAsync(() => _store.DeletesDone > 0, "the wait to clean up");

        redis.Open();
        await using var waiter = await creating.WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully);
        await DriveAsync(() => _store.All.Count == 0, "the registration to be deleted");
    }

    [Fact]
    public async Task WhileRedisIsAway_ARoundTriesNoMoreThanItsFirstBatch_AndOneLineSaysIt()
    {
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, 100);
        var triedByTheWaits = _store.DeletesTried;

        await DriveAsync(() => _store.DeletesTried > triedByTheWaits, "the first round");
        await EventuallyAsync(() => _clock.NextTimerDueAt - _clock.GetUtcNow() <= OwedDeletes.LongestPause, "the pause behind the first round");
        Assert.Equal(32, _store.DeletesTried - triedByTheWaits);

        // Back again: all of them go, and it does not take a round each.
        _store.BeforeDelete = null;
        _redis.Raise(restored: true, ConnectionType.Interactive);
        await EventuallyAsync(() => _store.All.Count == 0, "the registrations to be deleted");
        await EventuallyAsync(() => _logs.Count(LogLevel.Information, "The recovery registrations of 100 ended waits") == 1, "the line that says so");
        Assert.InRange(_logs.Count(LogLevel.Warning, "Failed to delete recovery state"), 1, 3); // one a minute, however slow this machine is
        await EventuallyAsync(() => !(_clock.NextTimerDueAt - _clock.GetUtcNow() <= OwedDeletes.LongestPause), "the loop to end");
    }

    [Fact]
    public async Task ARegistrationThatCannotBeDeletedForAReasonOfItsOwn_DoesNotKeepTheOthers()
    {
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, 40);
        var refused = _store.All[0].RegistrationId;
        _store.BeforeDelete = id => id == refused ? Task.FromException(new InvalidOperationException("not this one")) : Task.CompletedTask;

        await DriveAsync(() => _store.All.Count == 1, "the others to be deleted");

        Assert.Equal(refused, Assert.Single(_store.All).RegistrationId);
        _store.BeforeDelete = null;
        await DriveAsync(() => _store.All.Count == 0, "the last one to be deleted");
    }

    [Fact]
    public async Task RegistrationsOnANodeThatStaysAway_DoNotKeepTheOthersFromTheirTurn()
    {
        // A cluster was away and comes back without one of its nodes. More registrations than a batch holds are on that one.
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, 50);
        var onTheDeadNode = _store.All.Take(40).Select(static state => state.RegistrationId).ToHashSet();
        _store.BeforeDelete = id => onTheDeadNode.Contains(id) ? Task.FromException(ConnectionLost()) : Task.CompletedTask;

        await DriveAsync(() => _store.All.Count == 40, "the registrations on the other nodes to be deleted");

        Assert.All(_store.All, state => Assert.Contains(state.RegistrationId, onTheDeadNode));
    }

    [Fact]
    public async Task AConnectionThatIsRestoredWhileARoundStillFails_StartsTheNextOneAtOnce()
    {
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, 1);
        using var lastFailure = new Gate();
        var roundHasBegun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _store.BeforeDelete = async _ =>
        {
            roundHasBegun.TrySetResult();
            await lastFailure.Opened;
            throw ConnectionLost();
        };
        await DriveAsync(() => roundHasBegun.Task.IsCompleted, "the round to begin");

        _redis.Raise(restored: true, ConnectionType.Interactive);
        _store.BeforeDelete = null;
        lastFailure.Open();

        await EventuallyAsync(() => _store.All.Count == 0, "the registration to be deleted"); // the clock stands still
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADisposeTriesOnceMore_AndSaysWhatStaysBehind(bool redisIsBack)
    {
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, 3);
        if (redisIsBack)
            _store.BeforeDelete = null;

        await channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.Equal(redisIsBack ? 0 : 3, _store.All.Count);
        Assert.Equal(redisIsBack ? 0 : 1, _logs.Count(LogLevel.Warning, "of 3 ended waits could not be deleted before this process stops"));
    }

    /// <summary>
    /// A flow whose wait cannot begin tries again and again, and each try leaves a registration that may exist. Hardly any does, so
    /// nobody is told to look for them.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task ADispose_DoesNotCountWhatRedisMayNeverHaveHad(int stored)
    {
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, stored);
        _store.BeforeSave = static () => Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent));
        for (var i = 0; i < 5; i++)
            Assert.IsType<RedisTimeoutException>(await Record.ExceptionAsync(() => CreateWaiterAsync(channel, $"try-{i}")));

        await channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.Equal(stored > 0 ? 1 : 0, _logs.Count(LogLevel.Warning, "ended waits could not be deleted before this process stops"));
        Assert.Equal(stored > 0 ? 1 : 0, _logs.Count(LogLevel.Warning, $"of {stored} ended waits could not be deleted before this process stops"));
    }

    [Fact]
    public async Task ADisposeWhileRedisDoesNotAnswer_DoesNotWaitForIt()
    {
        var channel = CreateChannel();
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await EndWaitsAsync(channel, 2);
        using var redis = new Gate();
        _store.BeforeDelete = _ => redis.Opened;
        var triedByTheWaits = _store.DeletesTried;

        var disposing = channel.DisposeAsync().AsTask();
        await EventuallyAsync(
            () => _store.DeletesTried == triedByTheWaits + 2 && _clock.NextTimerDueAt - _clock.GetUtcNow() == TimeSpan.FromSeconds(5),
            "the last try to begin");
        Assert.False(disposing.IsCompleted);
        _clock.Advance(TimeSpan.FromSeconds(5));
        await disposing.WaitAsync(HangGuard);

        Assert.Equal(1, _logs.Count(LogLevel.Warning, "of 2 ended waits could not be deleted before this process stops"));
    }

    [Fact]
    public async Task AWaitThatEndsAfterTheDispose_SaysThatItsRegistrationStays()
    {
        var channel = CreateChannel();
        var waiter = await CreateWaiterAsync(channel);
        await channel.DisposeAsync().AsTask().WaitAsync(HangGuard);
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());

        await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.Equal(1, _logs.Count(LogLevel.Warning, "This process is stopping, so the registration stays until it expires"));
    }

    /// <summary>Ends waits with ids of their own by their dispose, and returns once each has had its one try at Redis.</summary>
    private static async Task EndWaitsAsync(RedisAsyncResponseChannel channel, int count)
    {
        for (var i = 0; i < count; i++)
        {
            var waiter = await CreateWaiterAsync(channel, $"wait-{i}");
            await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);
        }
    }

    [Fact]
    public async Task AWaitThatCannotSubscribe_HasNoRegistrationToDelete()
    {
        // Redis is away, so every command keeps the caller waiting for as long as the client's timeout.
        _waiters.SubscribeFault = ConnectionLost();
        var channel = CreateChannel();

        Assert.Same(_waiters.SubscribeFault, await Record.ExceptionAsync(() => CreateWaiterAsync(channel)));

        Assert.Equal(0, _store.DeletesTried);
    }

    // ---------------------------------------------------------------- while nobody can tell who is live

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishJustBeforeAZeroCounts_WaitsForThat_AndRunsTheCallbackOnce(PublishKind kind)
    {
        // This process lost its connection for a moment, 87 seconds ago. Three more, and nobody is still on the way back.
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();
        _clock.Advance(TimeSpan.FromSeconds(87));

        var publish = PublishAsync(channel, kind);
        var took = await RedisClock.RunToTheEndAsync(_clock, publish);

        await publish;
        Assert.InRange(took, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(4));
        Assert.Equal(1, _spy.ResumedPayloads.Count + _spy.Failures.Count);
        Assert.Empty(_store.All);
    }

    [Fact]
    public async Task AJobThatPublishesItsOwnResponse_OutlastsTheGraceWithinFiveAttempts()
    {
        // The process of the wait has died. Redis was away for a second, ten seconds ago.
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();
        _clock.Advance(TimeSpan.FromSeconds(10));

        Exception? refusal = null;
        for (var run = 1; run <= 5; run++)
        {
            var publish = PublishAsync(channel, PublishKind.Response);
            await RedisClock.RunToTheEndAsync(_clock, publish);
            refusal = await Record.ExceptionAsync(() => publish);
            if (refusal is null)
                break;

            Assert.IsType<RecoveryStateUnconfirmedException>(refusal);
            _clock.Advance(TimeSpan.FromSeconds(5)); // until the transport runs the job again
        }

        Assert.True(refusal is null, "The job has been run five times and is dead-lettered.");
        Assert.Single(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task AJobThatAnswersEveryExceptionWithSetException_IsNotReportedAsFailed()
    {
        // The same job, with a catch around its publish as many have it. In its second run the time in doubt would end
        // while SetException asks who is there.
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();
        _clock.Advance(TimeSpan.FromSeconds(10));

        Exception? refusal = null;
        for (var run = 1; run <= 5; run++)
        {
            var job = RunAsync();
            await RedisClock.RunToTheEndAsync(_clock, job);
            refusal = await Record.ExceptionAsync(() => job);
            if (refusal is null)
                break;

            _clock.Advance(TimeSpan.FromSeconds(5)); // until the transport runs the job again
        }

        Assert.Empty(_spy.Failures);
        Assert.Null(refusal);
        Assert.Single(_spy.ResumedPayloads);

        async Task RunAsync()
        {
            try
            {
                await PublishAsync(channel, PublishKind.Response);
            }
            catch (Exception ex)
            {
                await channel.SetException(ex, CorrelationId);
                throw;
            }
        }
    }

    [Fact]
    public async Task TheFirstUseOfTheChannelRightAfterAnOutage_WaitsForTheWaitersToo()
    {
        // The application has its client from the start, and the channel only since it has something to publish.
        _store.Arm();
        _redis.Sockets = 2;
        var channel = CreateChannel();

        var publish = PublishAsync(channel, PublishKind.Response);
        await RedisClock.RunToTheEndAsync(_clock, publish, atMost: TimeSpan.FromSeconds(3));
        _redis.Subscribers = 1;
        await RedisClock.RunToTheEndAsync(_clock, publish);

        await publish;
        Assert.Empty(_spy.ResumedPayloads);
        Assert.Equal(2, _redis.Published.Count); // to nobody, and to the waiter that is back
    }

    [Fact]
    public async Task AResponseWithoutAWaiter_OutlastsTheGraceWithinFiveDeliveries_AndNoneTakesLong()
    {
        // A broker that hands a message back at once. The ingress publishes it four times per delivery.
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();
        var ingress = CreateIngress(channel);

        Exception? refusal = null;
        for (var delivery = 1; delivery <= 5; delivery++)
        {
            var handling = ingress.HandleResponseMessageAsync("""{"Status":2}""", CorrelationId);
            var took = await RedisClock.RunToTheEndAsync(_clock, handling);

            // SQS delivers a message again after 30 seconds unless it is told otherwise, and Kafka's partition waits.
            Assert.InRange(took, TimeSpan.Zero, TimeSpan.FromSeconds(25));
            refusal = await Record.ExceptionAsync(() => handling);
            if (refusal is null)
                break;
        }

        Assert.True(refusal is null, "The response has been delivered five times and is dead-lettered.");
        Assert.Single(_spy.ResumedPayloads);
    }

    /// <summary>
    /// Nobody waits for such a response, but nobody can know that for a while after an outage. With one in every place, the
    /// answers that somebody does wait for would stand behind them.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseInDoubt_GivesItsPlaceToTheNextOne_AndHasOneAgainForTheCallback(bool theWaiterComesBackMeanwhile)
    {
        _store.Arm();
        var ingress = CreateIngress(CreateChannel());
        _redis.LoseTheConnectionForAMoment();
        _clock.Advance(TimeSpan.FromSeconds(88)); // the doubt is over within the first try
        var places = new DeliverySlots(places: 1, waitingLimit: 16);
        DeliverySlot? slot = null;
        Task? doubtful = null;

        // The next one may be taken, on a clock that nobody moves.
        await places.RunAsync(() => doubtful = HandleAsync(), CorrelationId).WaitAsync(HangGuard);
        Assert.Equal(1, places.Waiting);

        // It is still at work when the doubt is over. A recovery callback is user code, and runs in its turn.
        using var work = new Gate();
        var next = places.RunAsync(
            async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                await work.Opened;
            },
            "another id");
        await DriveAsync(() => slot!.State is DeliverySlotState.Returning, "the end of the doubt");
        Assert.Empty(_spy.ResumedPayloads);

        // That may take long, and what the channel has found out before says nothing about a waiter that is back by then.
        if (theWaiterComesBackMeanwhile)
            _redis.Subscribers = 1;
        work.Open();
        await next.WaitAsync(HangGuard);
        await doubtful!.WaitAsync(HangGuard);
        Assert.Equal(theWaiterComesBackMeanwhile ? 0 : 1, _spy.ResumedPayloads.Count);
        Assert.Equal(theWaiterComesBackMeanwhile ? 2 : 1, _redis.Published.Count);
        Assert.Equal(0, places.Waiting);

        async Task HandleAsync()
        {
            await DeliverySlot.TakeTurnAsync();
            slot = DeliverySlot.Current;
            await ingress.HandleResponseMessageAsync("""{"Status":2}""", CorrelationId);
        }
    }

    /// <summary>The job's own code may be at work beside its publish, and jobs never run side by side in one place.</summary>
    [Fact]
    public async Task AJobWhoseResponseIsInDoubt_KeepsItsPlace()
    {
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();
        var places = new DeliverySlots(places: 1, waitingLimit: 16);
        Task? job = null;

        var nextMayRun = places.RunAsync(() => job = RunAsync());
        Assert.NotNull(await RedisClock.WaitForAPauseAsync(_clock, job!));

        Assert.False(nextMayRun.IsCompleted);
        Assert.Equal(0, places.Waiting);
        await RedisClock.RunToTheEndAsync(_clock, job!);
        await EndAsync(nextMayRun);

        async Task RunAsync()
        {
            await DeliverySlot.TakeTurnAsync();
            using var scope = WorkerJobScope.Enter(new WorkerJobEnvelope { Call = new ReflectionCallDto { ServiceInterfaceFullName = "IJob", MethodName = "Run", Params = [] } });
            await Record.ExceptionAsync(() => PublishAsync(channel, PublishKind.Response));
        }
    }

    /// <summary>
    /// The ingress tells the waiter of a response that is too large, and a channel in doubt takes its time for each of these
    /// tries as well.
    /// </summary>
    [Fact]
    public async Task ARefusalInDoubt_TakesNoLongerThanAnyOtherResponse()
    {
        _store.Arm();
        var ingress = CreateIngress(CreateChannel(), new AsyncResponseOptions { MaxInboundMessageChars = 8 });
        _redis.LoseTheConnectionForAMoment();

        var handling = ingress.HandleResponseMessageAsync("""{"Status":2,"Message":"far too long"}""", CorrelationId);

        Assert.InRange(await RedisClock.RunToTheEndAsync(_clock, handling), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(25));
        Assert.IsType<RecoveryStateUnconfirmedException>(await Record.ExceptionAsync(() => handling));
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterThatSubscribesAgainMeanwhile_IsServedByTheSamePublish(PublishKind kind)
    {
        // The outage has cut off the waiter's process too, and its client needs three seconds more.
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();
        _clock.Advance(TimeSpan.FromSeconds(10));

        var publish = PublishAsync(channel, kind);
        await RedisClock.RunToTheEndAsync(_clock, publish, atMost: TimeSpan.FromSeconds(3));
        _redis.Subscribers = 1;
        await RedisClock.RunToTheEndAsync(_clock, publish);

        await publish;
        Assert.Equal(2, _redis.Published.Count);
        Assert.Empty(_spy.ResumedPayloads);
        Assert.Empty(_spy.Failures);
        Assert.Single(_store.All);
    }

    [Fact]
    public async Task AWaiterOfThisProcessThatRedisDoesNotKnowAtTheMoment_IsServedByTheSamePublish()
    {
        // Redis has closed the pub/sub connection alone, and the client subscribes again.
        var channel = CreateChannel();
        await using var waiter = await CreateRecoverableWaiterAsync(channel, TimeSpan.FromMinutes(5));

        var publish = PublishAsync(channel, PublishKind.Response);
        await RedisClock.RunToTheEndAsync(_clock, publish, atMost: TimeSpan.FromSeconds(2));
        _redis.Subscribers = 1;
        await RedisClock.RunToTheEndAsync(_clock, publish);

        await publish;
        await EndAsync(waiter.ResponseTask);
        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully);
        Assert.Empty(_spy.ResumedPayloads);
    }

    [Theory]
    [InlineData(PublishKind.Response, 20)]
    [InlineData(PublishKind.Exception, 20)]
    [InlineData(PublishKind.RawJson, 5)] // the ingress makes four of one delivery
    public async Task APublishThatNobodyCanAnswerInTime_IsRefused_AndConsumesNothing(PublishKind kind, int seconds)
    {
        _store.Arm();
        var channel = CreateChannel();
        _redis.LoseTheConnectionForAMoment();

        var publish = PublishAsync(channel, kind);
        var took = await RedisClock.RunToTheEndAsync(_clock, publish);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);
        Assert.Equal(TimeSpan.FromSeconds(seconds), took);
        Assert.Single(_store.All);
        Assert.Empty(_spy.ResumedPayloads);
        Assert.Empty(_spy.Failures);
        Assert.Equal(1, _logs.Count(LogLevel.Warning, "may not have subscribed again yet"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ThePublishersTokenAndTheHostsStop_EndTheWait(bool byToken)
    {
        _store.Arm();
        using var caller = new CancellationTokenSource();
        var host = new HostLifetime();
        var channel = CreateChannel(hostLifetime: host);
        _redis.LoseTheConnectionForAMoment();
        var publish = PublishAsync(channel, PublishKind.Response, caller.Token);
        await RedisClock.WaitForAPauseAsync(_clock, publish);
        Assert.False(publish.IsCompleted);

        if (byToken)
            await caller.CancelAsync();
        else
            host.StopApplication();

        var end = await Record.ExceptionAsync(() => publish.WaitAsync(HangGuard));
        Assert.True(byToken ? end is OperationCanceledException : end is RecoveryStateUnconfirmedException, $"The publish ended with {end}.");
        Assert.Single(_store.All);

        // Whoever publishes during the stop is not held up at all.
        if (!byToken)
            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, PublishKind.Response).WaitAsync(HangGuard));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ANodeThatDoesNotAnswer_HoldsAPublishUpOnlyAfterAnOutage(bool afterAnOutage)
    {
        // It hangs, and nobody knows for how long. Only an outage is over within a known time.
        _store.Arm();
        var channel = CreateChannel();
        if (afterAnOutage)
            _redis.LoseTheConnectionForAMoment();
        _redis.CountFault = new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent);

        var publish = PublishAsync(channel, PublishKind.Response);
        await RedisClock.WaitForAPauseAsync(_clock, publish);

        Assert.Equal(!afterAnOutage, publish.IsCompleted);
        await RedisClock.RunToTheEndAsync(_clock, publish);
        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);
        Assert.Single(_store.All);
    }

    [Fact]
    public async Task AZeroThatCounts_HoldsNoPublishUp()
    {
        _store.Arm();
        var channel = CreateChannel();

        await PublishAsync(channel, PublishKind.Response).WaitAsync(HangGuard); // the clock stands still

        Assert.Single(_spy.ResumedPayloads);
    }

    // ---------------------------------------------------------------- a wait that cannot begin

    [Theory]
    [InlineData("no answer", true)]
    [InlineData("no connection", true)]
    [InlineData("a node that loads its data", true)]
    [InlineData("a missing right", false)]
    [InlineData("a command that is switched off", false)]
    [InlineData("a refused login", false)]
    [InlineData("no connection, for the login was refused", false)]
    [InlineData("no connection, for one of the nodes refused the login", false)]
    public async Task AWaitThatCannotBegin_IsAnOutage_OnlyWhileRedisIsAway(string why, bool isAnOutage)
    {
        // A durable flow waits for a channel that is away for up to an hour. Nobody but the operator ends the rest.
        var channel = CreateChannel();

        _waiters.BeforeSubscribe = () => Task.FromException(Fault());
        Assert.Equal(isAnOutage, ChannelOutage.IsMarked((await Record.ExceptionAsync(() => CreateWaiterAsync(channel)))!));

        _waiters.BeforeSubscribe = null;
        _store.BeforeSave = () => Task.FromException(Fault());
        Assert.Equal(isAnOutage, ChannelOutage.IsMarked((await Record.ExceptionAsync(() => CreateWaiterAsync(channel)))!));

        Exception Fault() => why switch
        {
            "no answer" => new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent),
            "no connection" => ConnectionLost(),
            "a node that loads its data" => new RedisServerException(RedisErrorKind.Loading, CommandFlags.None, "LOADING Redis is loading the dataset in memory"),
            "a missing right" => new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM No permissions to access a channel"),
            "a command that is switched off" => new RedisCommandException("This operation has been disabled in the command-map and cannot be used: SUBSCRIBE"),
            "a refused login" => LoginRefused(),
            "no connection, for the login was refused" => NoConnection(LoginRefused()),
            _ => NoConnection(new AggregateException(ConnectionLost(), LoginRefused()))
        };

        static RedisConnectionException LoginRefused()
            => new(ConnectionFailureType.AuthenticationFailure, CommandFlags.None, "WRONGPASS invalid username-password pair", null, CommandStatus.WaitingInBacklog);

        static RedisConnectionException NoConnection(Exception because)
            => new(ConnectionFailureType.UnableToResolvePhysicalConnection, CommandFlags.None, "No connection is available to service this operation", because, CommandStatus.WaitingToBeSent);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WaitsThatCannotBegin_AreReportedOnceAMinute_WhileRedisIsAway(bool isAway)
    {
        // Every flow that waits for Redis tries again after a few seconds, and hundreds of them may wait.
        _waiters.SubscribeFault = isAway ? ConnectionLost() : new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM No permissions to access a channel");
        var channel = CreateChannel();

        for (var i = 0; i < 20; i++)
            Assert.Same(_waiters.SubscribeFault, await Record.ExceptionAsync(() => CreateWaiterAsync(channel, $"wait-{i}")));

        Assert.Equal(isAway ? 1 : 20, _logs.Count(LogLevel.Error, "Failed to subscribe to channel"));
        Assert.Equal(isAway ? 19 : 0, _logs.Count(LogLevel.Debug, "Failed to subscribe to channel"));
        Assert.Equal(isAway ? 1 : 20, _logs.CountFrom(LogLevel.Warning));
    }

    [Fact]
    public async Task WaitsThatCouldNotBegin_DoNotPushTheRegistrationOfAnEndedWaitOffTheList()
    {
        // Nobody knows whether their registrations were stored, and hardly any was. That of the ended wait is there.
        var channel = CreateChannel();
        await using var ended = await CreateWaiterAsync(channel);
        _store.BeforeDelete = static _ => Task.FromException(ConnectionLost());
        await ended.DisposeAsync();
        _store.BeforeSave = static () => Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent));
        for (var i = 0; i <= OwedDeletes.Capacity; i++)
            Assert.NotNull(await Record.ExceptionAsync(() => CreateWaiterAsync(channel, $"wait-{i}")));
        Assert.Single(_store.All);

        _store.BeforeDelete = null;
        _redis.Raise(restored: true, ConnectionType.Interactive);

        await EventuallyAsync(() => _store.All.Count == 0, "the registration of the ended wait to be deleted");
    }

    [Fact]
    public async Task AFailureOfTheApplicationsOwnCode_IsNoOutageOfTheChannel()
    {
        // A propagator that asks another Redis, between the subscription of a wait and its registration.
        var itsOwn = ConnectionLost();
        var channel = CreateChannel(propagator: new FailingPropagator(itsOwn));

        Assert.Same(itsOwn, await Record.ExceptionAsync(() => CreateWaiterAsync(channel)));

        Assert.False(ChannelOutage.IsMarked(itsOwn));
    }

    [Theory]
    [InlineData("the subscription")]
    [InlineData("the registration")]
    public async Task AFlowThatReachesItsWaitWhileRedisIsAway_KeepsItsAttempt(string whatFails)
    {
        // It has not asked yet, so nothing has failed that is the flow's. It asks once Redis is back.
        var (isAway, tries) = (true, 0);
        Task Fails()
        {
            Interlocked.Increment(ref tries);
            return Volatile.Read(ref isAway) ? Task.FromException(ConnectionLost()) : Task.CompletedTask;
        }

        if (whatFails == "the subscription")
            _waiters.BeforeSubscribe = Fails;
        else
            _store.BeforeSave = Fails;
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(asked);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<AskingFlow, DurableFlowContextTestSupport.ParkInput>();
        services.AddSingleton<IWorkerTransport>(new DurableFlowContextTestSupport.RecordingTransport());
        services.Replace(ServiceDescriptor.Singleton<IRecoverableAsyncResponseSubscriber>(CreateChannel()));
        await using var host = services.BuildServiceProvider();
        var ledgers = host.GetRequiredService<IFlowStateStore>();
        var ledger = DurableFlowContextTestSupport.State("flow");
        ledger.FlowTypeName = typeof(AskingFlow).FullName;
        Assert.True(await ledgers.TryCreateAsync("flow", ledger, TimeSpan.FromDays(1)));

        var run = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("flow");
        await EventuallyAsync(() => run.IsCompleted || Volatile.Read(ref tries) >= 3, "the flow to try again");
        Assert.False(run.IsCompleted, $"The outage has ended the attempt: {run.Exception?.InnerException?.Message}");
        Assert.False(asked.Task.IsCompleted);

        Volatile.Write(ref isAway, false);
        await asked.Task.WaitAsync(HangGuard);
        await _waiters.DeliverToAllAsync(OperationStatus.Completed);
        await run.WaitAsync(HangGuard);
        ledger = await ledgers.LoadAsync("flow");
        Assert.Equal((FlowRunStatus.Succeeded, 1), (ledger!.Status, ledger.Attempts));
    }

    /// <summary>Asks one question and waits for the answer.</summary>
    internal sealed class AskingFlow(TaskCompletionSource asked) : IDurableFlow<DurableFlowContextTestSupport.ParkInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, DurableFlowContextTestSupport.ParkInput input)
            => flow.AwaitStepAsync<OperationResult>("question", _ => { asked.TrySetResult(); return Task.CompletedTask; }, TimeSpan.FromMinutes(5));
    }

    // ---------------------------------------------------------------- a lost pub/sub connection

    [Fact]
    public async Task ALostPubSubConnection_IsReportedWithTheNumberOfOpenWaits()
    {
        // Redis closes it when its output buffer is full, and what was in there counts as delivered.
        var channel = CreateChannel();
        await using var first = await CreateWaiterAsync(channel);
        await using var second = await CreateWaiterAsync(channel, "another");

        _redis.Raise(restored: false, ConnectionType.Subscription);

        var line = Assert.Single(_logs.Messages, static message => message.Contains("pub/sub connection", StringComparison.Ordinal));
        Assert.Contains("while 2 waits", line, StringComparison.Ordinal);
        Assert.Contains("10.0.0.1", line, StringComparison.Ordinal);
        Assert.Contains("client-output-buffer-limit", line, StringComparison.Ordinal);

        // One outage breaks a connection per node.
        _redis.Raise(restored: false, ConnectionType.Subscription);
        Assert.Equal(1, _logs.Count(LogLevel.Warning, "The pub/sub connection to Redis"));
    }

    [Theory]
    [InlineData("10.0.0.1:6379,protocol=resp3,sharedSubscriptionConnection=true", RedisProtocol.Resp3, true)]
    [InlineData("10.0.0.1:6379,protocol=resp3,sharedSubscriptionConnection=true", RedisProtocol.Resp2, false)] // the server knows no better
    [InlineData("10.0.0.1:6379,protocol=resp3", RedisProtocol.Resp3, false)]
    public async Task TheConnectionOfTheCommands_IsReportedOnlyWhereItCarriesPubSubToo(string configuration, RedisProtocol protocol, bool isReported)
    {
        _redis.Configuration = configuration;
        _redis.Protocol = protocol;
        var channel = CreateChannel();
        await using var waiter = await CreateWaiterAsync(channel);

        _redis.Raise(restored: false, ConnectionType.Interactive);

        Assert.Equal(isReported ? 1 : 0, _logs.Count(LogLevel.Warning, "while 1 waits"));
    }

    [Fact]
    public async Task ALostPubSubConnection_IsNoNewsForAProcessThatWaitsForNothing()
    {
        var channel = CreateChannel();
        await (await CreateWaiterAsync(channel)).DisposeAsync();

        _redis.Raise(restored: false, ConnectionType.Subscription);

        Assert.Equal(0, _logs.Count(LogLevel.Warning, "pub/sub connection"));
    }

    // ---------------------------------------------------------------- helpers

    private RedisAsyncResponseChannel CreateChannel(
        Action<RedisAsyncResponseOptions>? configure = null,
        IHostApplicationLifetime? hostLifetime = null,
        IAsyncResponseContextPropagator? propagator = null)
    {
        var options = new RedisAsyncResponseOptions();
        configure?.Invoke(options);
        return new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            _redis.Client.Object,
            _store,
            Options.Create(options),
            new AsyncResponseContextPropagation(propagator is null ? [] : [propagator]),
            _logs,
            _waiters,
            _clock,
            hostLifetime);
    }

    private AsyncResponseIngress CreateIngress(RedisAsyncResponseChannel channel, AsyncResponseOptions? options = null)
        => new(
            channel,
            channel,
            new WorkerJobExecutor(_services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            NullLogger<AsyncResponseIngress>.Instance,
            _timeProvider: _clock,
            _options: Options.Create(options ?? new AsyncResponseOptions()));

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(RedisAsyncResponseChannel channel, string correlationId = CorrelationId)
        => channel.CreateResponseWaiter<OperationResult>(correlationId, timeout: TimeSpan.FromMinutes(5));

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateRecoverableWaiterAsync(RedisAsyncResponseChannel channel, TimeSpan timeout)
        => channel.CreateRecoverableResponseWaiter<OperationResult>(CorrelationId, Registrations.OnResume, Registrations.OnFailure, timeout: timeout);

    private static Task PublishAsync(RedisAsyncResponseChannel channel, PublishKind kind, CancellationToken cancellationToken = default) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, CorrelationId, cancellationToken),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", CorrelationId, cancellationToken),
        _ => channel.SetException(new InvalidOperationException("boom"), CorrelationId, cancellationToken)
    };

    private static RedisConnectionException ConnectionLost()
        => new(ConnectionFailureType.SocketFailure, CommandFlags.None, "gone", null, CommandStatus.WaitingInBacklog);

    /// <summary>Every line of the channel with its level.</summary>
    private sealed class ChannelLog : ILogger<RedisAsyncResponseChannel>
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _lines = new();

        public IEnumerable<string> Messages => _lines.Select(static line => line.Message);

        public int Count(LogLevel level, string text) => _lines.Count(line => line.Level == level && line.Message.Contains(text, StringComparison.Ordinal));

        public int CountFrom(LogLevel level) => _lines.Count(line => line.Level >= level);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _lines.Enqueue((logLevel, formatter(state, exception)));
    }

    private sealed class FailingPropagator(Exception failure) : IAsyncResponseContextPropagator
    {
        public void Capture(IDictionary<string, string> carrier) => throw failure;

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier) => throw new NotSupportedException();
    }

    private sealed class HostLifetime : IHostApplicationLifetime
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication() => _stopping.Cancel();
    }

    /// <summary>Something that does not go on until the test lets it, or is over.</summary>
    private sealed class Gate : IDisposable
    {
        private readonly TaskCompletionSource _opened = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Opened => _opened.Task;

        public void Open() => _opened.TrySetResult();

        public void Dispose() => Open();
    }

    /// <summary>Waits for the task to end, however it does.</summary>
    private static async Task EndAsync(Task task) => await Task.WhenAny(task, Task.Delay(HangGuard));

    private static async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"Waited in vain for {what}.");
            await Task.Delay(5);
        }
    }

    /// <summary>Lets one pause between two rounds of deletes after the other pass, until <paramref name="condition"/> holds.</summary>
    private Task DriveAsync(Func<bool> condition, string what)
        => EventuallyAsync(
            () =>
            {
                if (condition())
                    return true;

                if (_clock.NextTimerDueAt is { } due && due - _clock.GetUtcNow() <= OwedDeletes.LongestPause)
                    _clock.AdvanceTo(due);
                return false;
            },
            what);

    /// <summary>The recovery registrations as a store keeps them.</summary>
    private sealed class Registrations : IRecoveryStateStore
    {
        private readonly List<RecoveryState> _states = [];
        private int _deletesTried;
        private int _deletesDone;

        public static ReflectionCallDto OnResume { get; } = Callback(nameof(IRecoverySpy.OnResume), PlaceholderType.Payload);
        public static ReflectionCallDto OnFailure { get; } = Callback(nameof(IRecoverySpy.OnFailure), PlaceholderType.Exception);

        /// <summary>Runs before a delete takes effect, and fails or delays it.</summary>
        public Func<Guid, Task>? BeforeDelete { get; set; }

        /// <summary>Runs before a save takes effect.</summary>
        public Func<Task>? BeforeSave { get; set; }

        /// <summary>What a save ends with although it has taken effect: its reply is lost.</summary>
        public Exception? SaveFaultAfterwards { get; set; }

        public int DeletesTried => Volatile.Read(ref _deletesTried);
        public int DeletesDone => Volatile.Read(ref _deletesDone);

        public IReadOnlyList<RecoveryState> All
        {
            get { lock (_states) return _states.ToArray(); }
        }

        /// <summary>A registration whose process has died.</summary>
        public void Arm()
        {
            lock (_states)
            {
                _states.Add(new RecoveryState
                {
                    RegistrationId = Guid.NewGuid(),
                    CorrelationId = CorrelationId,
                    PayloadTypeFullName = typeof(OperationResult).FullName,
                    ResumeCallback = OnResume,
                    FailureCallback = OnFailure
                });
            }
        }

        public async Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
        {
            if (BeforeSave is { } before)
                await before();
            lock (_states)
                _states.Add(state);
            if (SaveFaultAfterwards is { } fault)
                throw fault;
        }

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
        {
            lock (_states)
                return Task.FromResult<IReadOnlyList<RecoveryState>>(_states.FindAll(state => state.CorrelationId == correlationId));
        }

        public async Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _deletesTried);
            if (BeforeDelete is { } before)
                await before(registrationId);
            lock (_states)
            {
                var deleted = _states.RemoveAll(state => state.CorrelationId == correlationId && state.RegistrationId == registrationId) > 0;
                Interlocked.Increment(ref _deletesDone);
                return deleted;
            }
        }

        private static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
        {
            ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
            MethodName = method,
            Params = [CallbackParam.ForPlaceholder(argument)]
        };
    }

    /// <summary>The waits of this process as the client serves them: each has a queue of its own, so each gets every message.</summary>
    private sealed class Waiters : IRedisChannelSubscriber
    {
        private readonly ConcurrentQueue<(RedisChannel Channel, Func<RedisChannel, RedisValue, Task> OnMessage)> _subscribed = new();

        public Exception? SubscribeFault { get; set; }

        /// <summary>Runs before a subscription is made, and fails or delays it.</summary>
        public Func<Task>? BeforeSubscribe { get; set; }

        public Task DeliverToAllAsync(OperationStatus status)
            => DeliverToAllAsync(AsyncResponseEnvelopeJson.Serialize(new AsyncResponseEnvelope<OperationResult> { Success = true, Payload = new OperationResult { Status = status } }));

        public async Task DeliverToAllAsync(string message)
        {
            foreach (var (channel, onMessage) in _subscribed)
                await onMessage(channel, message);
        }

        public async Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
        {
            if (BeforeSubscribe is { } before)
                await before();
            if (SubscribeFault is not null)
                throw SubscribeFault;

            _subscribed.Enqueue((channel, onMessage));
            return new Subscription();
        }

        private sealed class Subscription : IRedisChannelSubscription
        {
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    /// <summary>One Redis node, as the client of this process sees it.</summary>
    private sealed class Redis
    {
        private readonly EndPoint _endPoint = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);

        public Redis(Waiters waiters)
        {
            var node = new Mock<IServer>();
            node.SetupGet(s => s.EndPoint).Returns(_endPoint);
            node.SetupGet(s => s.IsConnected).Returns(true);
            node.SetupGet(s => s.Protocol).Returns(() => Protocol);
            node.Setup(s => s.GetCounters()).Returns(() => Sockets is { } sockets ? Counters(sockets) : null!);
            node.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
                .Returns(() => CountFault is null ? Task.FromResult(Subscribers) : Task.FromException<long>(CountFault));
            var subscriber = new Mock<ISubscriber>();
            subscriber.Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
                .Returns(async (RedisChannel _, RedisValue message, CommandFlags _) =>
                {
                    Published.Enqueue(message.ToString());
                    var reached = Subscribers;
                    if (reached > 0)
                        await waiters.DeliverToAllAsync(message.ToString());
                    return reached;
                });
            Client.SetupGet(m => m.Configuration).Returns(() => Configuration);
            Client.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(subscriber.Object);
            Client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([_endPoint]);
            Client.Setup(m => m.GetServer(_endPoint, It.IsAny<object?>())).Returns(node.Object);
            Client.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>())).Returns(node.Object);
        }

        public Mock<IConnectionMultiplexer> Client { get; } = new();
        public string Configuration { get; set; } = "10.0.0.1:6379";
        public RedisProtocol Protocol { get; set; } = RedisProtocol.Resp2;

        /// <summary>How many clients are subscribed: what PUBLISH and NUMSUB report.</summary>
        public long Subscribers { get; set; }

        /// <summary>How often the client has tried to connect, when it says so.</summary>
        public long? Sockets { get; set; }

        /// <summary>What NUMSUB fails with, when set.</summary>
        public Exception? CountFault { get; set; }

        public ConcurrentQueue<string> Published { get; } = new();

        private ServerCounters Counters(long sockets)
        {
            // The client alone can write the count, so its setter is not public.
            var counters = new ServerCounters(_endPoint);
            typeof(ConnectionCounters).GetProperty(nameof(ConnectionCounters.SocketCount))!.SetValue(counters.Interactive, sockets);
            return counters;
        }

        /// <summary>The connection that the commands use breaks and is back at once.</summary>
        public void LoseTheConnectionForAMoment()
        {
            Raise(restored: false, ConnectionType.Interactive);
            Raise(restored: true, ConnectionType.Interactive);
        }

        public void Raise(bool restored, ConnectionType connection)
        {
            if (restored)
                Client.Raise(m => m.ConnectionRestored += null, new ConnectionFailedEventArgs(Client.Object, _endPoint, connection, ConnectionFailureType.None, null!, "test"));
            else
                Client.Raise(m => m.ConnectionFailed += null, new ConnectionFailedEventArgs(Client.Object, _endPoint, connection, ConnectionFailureType.SocketClosed, ConnectionLost(), "test"));
        }
    }
}
