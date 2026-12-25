using AsyncResponse.Channels.NATS;
using AsyncResponse.Conformance;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Moq;
using NATS.Client.Core;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>What the log says about the application's NATS connection: that it is lost, still away, and back.</summary>
public sealed class Round71NatsConnectionNewsTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly VirtualTimeProvider _clock = new();
    private readonly RecordingThrowingLogger<NatsResponseChannelClient> _log = new();
    private readonly Mock<INatsConnection> _connection = new();

    [Fact]
    public void ALostConnection_IsReportedAtOnce_ThenOnceAMinute_AndWhenItIsBack()
    {
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);

        Lost();
        Assert.Equal((1, 0), Lines());
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "NATS channel uses is lost (nats://one:4222)"));

        // The client tries every few seconds.
        for (var tries = 0; tries < 29; tries++)
        {
            _clock.Advance(TimeSpan.FromSeconds(5));
            StillAway();
        }

        Assert.Equal((3, 0), Lines());
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "has been away for 00:01:00"));
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "has been away for 00:02:00"));

        _clock.Advance(TimeSpan.FromSeconds(5));
        Open();
        Assert.Equal((3, 1), Lines());
        Assert.Equal(1, _log.CountEntries(LogLevel.Information, "is back (nats://two:4222), after 00:02:30"));
    }

    [Fact]
    public void TheFirstConnection_IsNoNews()
    {
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);

        Open();

        Assert.Equal((0, 0), Lines());
    }

    [Fact]
    public void AConnectionThatWasLostBeforeAnybodyListened_IsReportedByTheNextFailedAttempt()
    {
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);

        StillAway();

        Assert.Equal((1, 0), Lines());
        Open();
        Assert.Equal((1, 1), Lines());
    }

    [Fact]
    public void AConnectionThatIsLostAgainAndAgain_CostsOneWarningAMinute()
    {
        // A server that throws this client out as often as it comes back.
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);
        for (var second = 0; second < 180; second++)
        {
            Lost();
            Open();
            _clock.Advance(TimeSpan.FromSeconds(1));
        }

        Assert.Equal((3, 3), Lines());
    }

    [Fact]
    public void ASecondOutageRightBehindTheFirst_IsReportedWhenItLasts()
    {
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);
        Lost();
        Open();
        _clock.Advance(TimeSpan.FromSeconds(10));

        Lost();
        Assert.Equal((1, 1), Lines());
        _clock.Advance(TimeSpan.FromSeconds(50));
        StillAway();

        Assert.Equal((2, 1), Lines());
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "has been away for 00:00:50"));
        Open();
        Assert.Equal((2, 2), Lines());
    }

    [Fact]
    public void AFirstConnectionThatDoesNotComeAbout_IsReportedLikeALostOne_WhereSomebodyWaitsForIt()
    {
        // Before its first connection the client raises no event.
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);

        news.NoteWaiting();
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "NATS channel uses is not there yet"));
        _clock.Advance(TimeSpan.FromSeconds(30));
        news.NoteWaiting();
        Assert.Equal((1, 0), Lines());
        _clock.Advance(TimeSpan.FromSeconds(30));
        news.NoteWaiting();
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "has been away for 00:01:00"));

        Open();
        Assert.Equal((2, 1), Lines());
        Assert.Equal(1, _log.CountEntries(LogLevel.Information, "is open (nats://two:4222), after 00:01:00"));

        // The next one is an ordinary outage.
        _clock.Advance(TimeSpan.FromMinutes(1));
        Lost();
        Open();
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "is lost (nats://one:4222)"));
        Assert.Equal(1, _log.CountEntries(LogLevel.Information, "is back (nats://two:4222)"));
    }

    [Fact]
    public void SomebodyWhoWaitsForTheServer_IsNoNews_WhileTheConnectionIsThere_OrItsLossIsReported()
    {
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);
        _connection.SetupGet(c => c.ConnectionState).Returns(NatsConnectionState.Open);
        news.NoteWaiting();
        Assert.Equal((0, 0), Lines());

        _connection.SetupGet(c => c.ConnectionState).Returns(NatsConnectionState.Reconnecting);
        Lost();
        news.NoteWaiting();
        Assert.Equal((1, 0), Lines());
        Open();
        Assert.Equal(1, _log.CountEntries(LogLevel.Information, "is back"));
    }

    [Fact]
    public void OnceDisposed_ItSaysNothing_AndHasLetGoOfTheConnection()
    {
        // The connection is the application's and can outlive the host.
        new NatsConnectionNews(_connection.Object, _log, _clock).Dispose();

        Lost();
        StillAway();
        Open();

        Assert.Equal((0, 0), Lines());
        _connection.VerifyRemove(c => c.ConnectionDisconnected -= It.IsAny<AsyncEventHandler<NatsEventArgs>>(), Times.Once);
        _connection.VerifyRemove(c => c.ReconnectFailed -= It.IsAny<AsyncEventHandler<NatsEventArgs>>(), Times.Once);
        _connection.VerifyRemove(c => c.ConnectionOpened -= It.IsAny<AsyncEventHandler<NatsEventArgs>>(), Times.Once);
    }

    [Fact]
    public void ALoggingProviderThatThrows_ReachesNobody()
    {
        // The client raises its events one after another, for the application's handlers as well.
        _log.ThrowOnMessageContaining = "The NATS connection";
        using var news = new NatsConnectionNews(_connection.Object, _log, _clock);

        Lost();
        _clock.Advance(TimeSpan.FromMinutes(1));
        StillAway();
        Open();
    }

    [Fact]
    public void ItSaysNothing_WithoutALogger()
    {
        using var news = new NatsConnectionNews(_connection.Object, logger: null);

        Lost();
        Open();
    }

    // ---------------------------------------------------------------- the channel, with the real client

    [Fact]
    public async Task AHostWhoseServerGoesAway_SaysSo_AndSaysWhenItIsBack()
    {
        // NATS.Net goes on trying and lets the calls wait, so nothing else would tell: the process looks idle.
        await using var server = new NatsServerDouble();
        await using var proxy = new FaultProxy("127.0.0.1", new Uri(server.Url).Port);
        await using var connection = Connect(proxy);
        await using var services = Host(connection);
        _ = services.GetRequiredService<IAsyncResponseSubscriber>();
        await connection.ConnectAsync();

        proxy.Cut();
        await EventuallyAsync(() => _log.CountEntries(LogLevel.Warning, "NATS channel uses is lost") == 1);
        Assert.Equal(0, _log.CountEntries(LogLevel.Information, "is back"));

        proxy.Restore();
        await EventuallyAsync(() => _log.CountEntries(LogLevel.Information, "NATS channel uses is back") == 1);
        Assert.Equal((1, 1), Lines());
    }

    [Fact]
    public async Task AHostThatStops_SaysNothingAboutItsConnection()
    {
        await using var server = new NatsServerDouble();
        await using var proxy = new FaultProxy("127.0.0.1", new Uri(server.Url).Port);
        await using var connection = Connect(proxy);
        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var services = Host(connection);
        _ = services.GetRequiredService<IAsyncResponseSubscriber>();
        await connection.ConnectAsync();

        await services.DisposeAsync();
        connection.ConnectionDisconnected += (_, _) => // called after the channel's, if that still listened
        {
            disconnected.TrySetResult();
            return ValueTask.CompletedTask;
        };
        proxy.Cut();
        await disconnected.Task.WaitAsync(HangGuard);

        Assert.Equal((0, 0), Lines());
    }

    private static NatsConnection Connect(FaultProxy proxy)
        => new(new NatsOpts
        {
            Url = $"nats://{proxy.Host}:{proxy.Port}",
            ConnectTimeout = HangGuard,
            ReconnectWaitMin = TimeSpan.FromMilliseconds(10),
            ReconnectWaitMax = TimeSpan.FromMilliseconds(50)
        });

    private ServiceProvider Host(INatsConnection connection)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<ILogger<NatsResponseChannelClient>>(_log);
        services.AddSingleton(connection);
        services.AddAsyncResponse().WithNatsChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
        return services.BuildServiceProvider();
    }

    // ---------------------------------------------------------------- helpers

    private (int Warnings, int News) Lines() => (_log.CountEntries(LogLevel.Warning, "The NATS connection"), _log.CountEntries(LogLevel.Information, "The NATS connection"));

    private void Lost() => _connection.Raise(c => c.ConnectionDisconnected += null, _connection.Object, new NatsEventArgs("nats://one:4222"));

    private void StillAway() => _connection.Raise(c => c.ReconnectFailed += null, _connection.Object, new NatsEventArgs("nats://one:4222"));

    private void Open() => _connection.Raise(c => c.ConnectionOpened += null, _connection.Object, new NatsEventArgs("nats://two:4222"));

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}.");
            await Task.Delay(5);
        }
    }
}
