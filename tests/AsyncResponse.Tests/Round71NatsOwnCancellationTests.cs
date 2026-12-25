using AsyncResponse.Channels.NATS;
using AsyncResponse.Conformance;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using Xunit;
using PublishKind = AsyncResponse.Tests.NatsChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS channel on a connection with <c>NatsOpts.PublishTimeoutOnDisconnected</c>: the client then gives up its waits for a
/// lost connection by itself, with a cancellation that nobody has asked for.
/// </summary>
public sealed class Round71NatsOwnCancellationTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly VirtualTimeProvider _clock = new();

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AResponse_WaitsForTheConnection_AsLongAsWithoutThatOption(PublishKind kind)
    {
        await using var server = new NatsServerDouble();
        await using var proxy = new FaultProxy("127.0.0.1", new Uri(server.Url).Port);
        await using var waiting = new NatsConnection(new NatsOpts { Url = server.Url });
        await using var publishing = new NatsConnection(new NatsOpts
        {
            Url = $"nats://{proxy.Host}:{proxy.Port}",
            PublishTimeoutOnDisconnected = true,
            CommandTimeout = TimeSpan.FromMilliseconds(100),
            ReconnectWaitMin = TimeSpan.FromMilliseconds(10),
            ReconnectWaitMax = TimeSpan.FromMilliseconds(50)
        });
        await publishing.ConnectAsync();
        await using var waiter = await CreateChannel(new NatsResponseChannelClient(new NatsRawRequester(waiting))).CreateResponseWaiter<OperationResult>("corr");
        proxy.Cut();
        await EventuallyAsync(() => publishing.ConnectionState != NatsConnectionState.Open);

        var publish = PublishAsync(CreateChannel(new NatsResponseChannelClient(new NatsRawRequester(publishing))), kind);
        await Task.Delay(TimeSpan.FromMilliseconds(500)); // the client has given up more than once
        proxy.Restore();
        await publish.WaitAsync(HangGuard);

        if (kind is PublishKind.Exception)
            Assert.Contains("boom", (await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask.WaitAsync(HangGuard))).Message, StringComparison.Ordinal);
        else
            Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
    }

    [Fact]
    public async Task AResponse_ThatNeverGetsAConnection_EndsInATimeout_AndCountsAsAnOutageOfTheChannel()
    {
        // As documented for every connection: 25 seconds for the reconnect behind the 5 for the answer.
        var connection = new Mock<INatsConnection>();
        connection.SetupGet(c => c.Opts).Returns(NatsOpts.Default);
        connection.Setup(c => c.RequestAsync<string, string>(
                It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<NatsHeaders?>(), It.IsAny<INatsSerialize<string>?>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<NatsPubOpts?>(), It.IsAny<NatsSubOpts?>(), It.IsAny<CancellationToken>()))
            .Returns<string, string?, NatsHeaders?, INatsSerialize<string>?, INatsDeserialize<string>?, NatsPubOpts?, NatsSubOpts?, CancellationToken>(async (_, _, _, _, _, _, _, token) =>
            {
                await Task.Delay(TimeSpan.FromSeconds(4), _clock, token);
                throw new TaskCanceledException();
            });
        var channel = CreateChannel(new NatsResponseChannelClient(new NatsRawRequester(connection.Object, _clock), timeProvider: _clock));
        var began = _clock.GetUtcNow();

        var publish = channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr");
        await LetTimePassAsync(publish);

        var failure = Assert.IsType<TimeoutException>(publish.Exception?.InnerException);
        Assert.True(ChannelOutage.IsMarked(failure));
        Assert.Equal(TimeSpan.FromSeconds(30), _clock.GetUtcNow() - began);
    }

    [Fact]
    public async Task AWait_WhoseRegistrationTheClientGivesUp_FailsAsAnOutageOfTheChannel()
    {
        // The connection was lost between its subscription and its registration.
        var store = new Mock<INatsKVStore>();
        store.Setup(s => s.TryUpdateAsync(It.IsAny<string>(), It.IsAny<string>(), 0UL, It.IsAny<INatsSerialize<string>?>(), It.IsAny<CancellationToken>()))
            .Returns(static () => ValueTask.FromException<NatsResult<ulong>>(new TaskCanceledException()));

        var wait = CreateChannel(new FakeNatsResponseChannelClient(), Registrations(store)).CreateResponseWaiter<OperationResult>("corr");
        await Task.WhenAny(wait, Task.Delay(HangGuard));

        Assert.True(ChannelOutage.IsMarked(Assert.IsType<TimeoutException>(wait.Exception?.InnerException)));
    }

    [Theory]
    [InlineData("a lookup")]
    [InlineData("the leader")]
    [InlineData("a delete")]
    public async Task ACallToTheBucket_ThatTheClientGivesUp_EndsInATimeout(string what)
    {
        var store = new Mock<INatsKVStore>();
        store.Setup(s => s.DeleteAsync(It.IsAny<string>(), It.IsAny<NatsKVDeleteOpts?>(), It.IsAny<CancellationToken>()))
            .Returns(static () => ValueTask.FromException(new TaskCanceledException()));
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.GetStreamAsync(It.IsAny<string>(), It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()))
            .Returns(static () => ValueTask.FromException<INatsJSStream>(new TaskCanceledException()));
        var bucket = Bucket(store, jetStream);

        await Assert.ThrowsAsync<TimeoutException>(() => what switch
        {
            "a lookup" => bucket.GetAsync("key", CancellationToken.None),
            "the leader" => bucket.CheckLeaderAsync(CancellationToken.None),
            _ => bucket.TryDeleteAsync("key", 1, CancellationToken.None)
        });
    }

    [Fact]
    public async Task ACallThatItsCallerCancels_StaysCancelled()
    {
        using var caller = new CancellationTokenSource();
        await caller.CancelAsync();
        var store = new Mock<INatsKVStore>();
        store.Setup(s => s.TryUpdateAsync(It.IsAny<string>(), It.IsAny<string>(), 0UL, It.IsAny<INatsSerialize<string>?>(), It.IsAny<CancellationToken>()))
            .Returns<string, string, ulong, INatsSerialize<string>?, CancellationToken>(static (_, _, _, _, token) => ValueTask.FromException<NatsResult<ulong>>(new OperationCanceledException(token)));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Bucket(store).TryCreateAsync("key", "value", caller.Token));
    }

    // ---------------------------------------------------------------- helpers

    private static NatsKvStoreAdapter Bucket(Mock<INatsKVStore> store, Mock<INatsJSContext>? jetStream = null)
    {
        var context = new Mock<INatsKVContext>();
        context.Setup(c => c.GetStoreAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(store.Object);
        context.SetupGet(c => c.JetStreamContext).Returns((jetStream ?? new Mock<INatsJSContext>()).Object);
        return new NatsKvStoreAdapter(context.Object, new NatsAsyncResponseChannelOptions());
    }

    private static NatsRecoveryStateStore Registrations(Mock<INatsKVStore> store)
        => new(Bucket(store), Options.Create(new NatsAsyncResponseChannelOptions()), NullLogger<NatsRecoveryStateStore>.Instance);

    private NatsAsyncResponseChannel CreateChannel(INatsResponseChannelClient client, IRecoveryStateStore? registrations = null)
    {
        if (registrations is null)
        {
            var none = new Mock<IRecoveryStateStore>();
            none.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            none.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync([]);
            none.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>())).ReturnsAsync(true);
            registrations = none.Object;
        }

        return new NatsAsyncResponseChannel(
            new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(),
            client,
            registrations,
            Options.Create(new NatsAsyncResponseChannelOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<NatsAsyncResponseChannel>.Instance);
    }

    private static Task PublishAsync(NatsAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "here" }, "corr"),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2,"Message":"here"}""", "corr"),
        _ => channel.SetException(new InvalidOperationException("boom"), "corr")
    };

    /// <summary>Moves the clock from timer to timer until <paramref name="call"/> has ended, one way or the other.</summary>
    private async Task LetTimePassAsync(Task call)
        => await EventuallyAsync(() =>
        {
            if (!call.IsCompleted && _clock.NextTimerDueAt is { } due)
                _clock.AdvanceTo(due);
            return call.IsCompleted;
        });

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}.");
            await Task.Delay(2);
        }
    }
}
