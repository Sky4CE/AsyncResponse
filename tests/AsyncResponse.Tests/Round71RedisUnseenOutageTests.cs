using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Net;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Redis channel on a client that has been through an outage which the channel has not seen: it was created
/// afterwards, or the process started meanwhile. The waiters of other processes may still be on their way back.
/// </summary>
public sealed class Round71RedisUnseenOutageTests
{
    private static readonly TimeSpan OneSecond = TimeSpan.FromSeconds(1);

    private readonly VirtualTimeProvider _clock = new();
    private readonly Mock<IConnectionMultiplexer> _client = new();

    [Theory]
    [InlineData("its connection was replaced")]
    [InlineData("the old primary is down")]
    [InlineData("the old primary is back as a replica")]
    public async Task AChannelThatIsYoungerThanTheOutage_KeepsAZeroUnknownForTheGrace(string whatTheClientHasSeen)
    {
        var used = new Node("10.0.0.1") { Sockets = 3, Operations = 100 };
        var promoted = new Node("10.0.0.2") { Operations = 100 };
        switch (whatTheClientHasSeen)
        {
            case "the old primary is down":
                used.IsConnected = false;
                break;
            case "the old primary is back as a replica":
                used.IsReplica = true;
                break;
        }

        var channel = CreateChannel(whatTheClientHasSeen == "its connection was replaced" ? [used] : [used, promoted]);

        await AssertUnknownForOneGraceAsync(channel);
    }

    [Fact]
    public async Task AProcessThatHasStartedDuringTheOutage_KeepsAZeroUnknownForTheGrace_OnceItIsConnected()
    {
        // It has tried for five minutes. The others were connected before, and are on their way back now, like this one.
        var node = new Node("10.0.0.1") { IsConnected = false };
        var channel = CreateChannel(node);
        _clock.Advance(TimeSpan.FromMinutes(5));

        node.Connect(attempts: 40);
        RaiseRestored(node);

        await AssertUnknownForOneGraceAsync(channel);
    }

    [Theory]
    [InlineData("is connected since its first attempt")]
    [InlineData("connects at its first attempt")]
    [InlineData("has never reached the old primary")] // a deployment that failed over weeks ago still lists it
    [InlineData("reaches a replica after many attempts")] // the same one, when it is back
    public async Task AClientThatHasBeenThroughNoOutage_LetsAZeroCountAtOnce(string client)
    {
        var node = new Node("10.0.0.1") { Operations = 100 };
        var other = new Node("10.0.0.2");
        switch (client)
        {
            case "connects at its first attempt":
                node.IsConnected = false;
                break;
            case "has never reached the old primary":
                (other.IsConnected, other.Sockets) = (false, 900);
                break;
            case "reaches a replica after many attempts":
                (other.IsConnected, other.IsReplica) = (false, true);
                break;
        }

        var channel = CreateChannel(client.StartsWith("is connected", StringComparison.Ordinal) ? [node] : [node, other]);
        if (client == "connects at its first attempt")
        {
            node.Connect(attempts: 1);
            RaiseRestored(node);
        }
        else if (client == "reaches a replica after many attempts")
        {
            _clock.Advance(TimeSpan.FromDays(7));
            other.Connect(attempts: 60_000);
            RaiseRestored(other);
        }

        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task AReplicaWhoseConnectionWasReplacedBefore_DoesNotHoldAZeroUnknownOnceTheGraceIsOver()
    {
        // Nobody has seen a subscriber on it, so its silence means nothing.
        var primary = new Node("10.0.0.1") { Operations = 100 };
        var replica = new Node("10.0.0.2") { IsReplica = true, Sockets = 2, Operations = 100 };
        var channel = CreateChannel(primary, replica);
        _clock.Advance(RedisAsyncResponseChannel.RestoredEndPointGrace);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        replica.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent));

        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    // ---------------------------------------------------------------- helpers

    private RedisAsyncResponseChannel CreateChannel(params Node[] nodes)
    {
        _client.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(Mock.Of<ISubscriber>());
        _client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns(nodes.Select(static node => node.EndPoint).ToArray());
        foreach (var node in nodes)
            _client.Setup(m => m.GetServer(node.EndPoint, It.IsAny<object?>())).Returns(node.Server.Object);

        return new RedisAsyncResponseChannel(
            new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(),
            _client.Object,
            Mock.Of<IRecoveryStateStore>(),
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance,
            Mock.Of<IRedisChannelSubscriber>(),
            _clock);
    }

    private void RaiseRestored(Node node)
        => _client.Raise(
            m => m.ConnectionRestored += null,
            new ConnectionFailedEventArgs(_client.Object, node.EndPoint, ConnectionType.Interactive, ConnectionFailureType.None, null!, "test"));

    private async Task AssertUnknownForOneGraceAsync(RedisAsyncResponseChannel channel)
    {
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        _clock.Advance(RedisAsyncResponseChannel.RestoredEndPointGrace - OneSecond);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        _clock.Advance(OneSecond);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>One Redis node as the client sees it. Nobody is subscribed there.</summary>
    private sealed class Node
    {
        public Node(string address)
        {
            EndPoint = new IPEndPoint(IPAddress.Parse(address), 6379);
            Server.SetupGet(s => s.EndPoint).Returns(EndPoint);
            Server.SetupGet(s => s.ServerType).Returns(ServerType.Standalone);
            Server.SetupGet(s => s.IsConnected).Returns(() => IsConnected);
            Server.SetupGet(s => s.IsReplica).Returns(() => IsReplica);
            Server.Setup(s => s.GetCounters()).Returns(Counters);
        }

        public EndPoint EndPoint { get; }
        public Mock<IServer> Server { get; } = new();
        public bool IsConnected { get; set; } = true;
        public bool IsReplica { get; set; }

        /// <summary>How often the client has tried to connect.</summary>
        public long Sockets { get; set; } = 1;

        /// <summary>How many commands it has written to the node: none, if it has never reached it.</summary>
        public long Operations { get; set; }

        /// <summary>The first connection stands, at the last of so many attempts.</summary>
        public void Connect(long attempts) => (IsConnected, Sockets, Operations) = (true, attempts, 12);

        private ServerCounters Counters()
        {
            // The client alone can write the counts, so their setters are not public.
            var counters = new ServerCounters(EndPoint);
            Set(nameof(ConnectionCounters.SocketCount), Sockets);
            Set(nameof(ConnectionCounters.OperationCount), Operations);
            return counters;

            void Set(string count, long value) => typeof(ConnectionCounters).GetProperty(count)!.SetValue(counters.Interactive, value);
        }
    }
}
