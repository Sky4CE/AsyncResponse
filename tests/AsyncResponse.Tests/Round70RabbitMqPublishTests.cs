using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Xunit;
using static AsyncResponse.Tests.Round69RabbitMqTests;
using static AsyncResponse.Tests.Round70RabbitMqTests;

namespace AsyncResponse.Tests;

/// <summary>
/// What a RabbitMQ publish does when its queue has been deleted meanwhile, and how it ends when the broker does not
/// answer while the channel is being opened.
/// </summary>
public sealed class Round70RabbitMqPublishTests
{
    [Fact]
    public async Task AJobThatFindsNoQueue_IsSentAgain_OnceTheTopologyHasBeenDeclared()
    {
        // A flow that sleeps in a queue somebody deletes has to publish its next wake-up into it.
        var broker = new WorkQueueBroker();
        await using var transport = NewTransport(broker, declareTopology: true);
        await transport.PublishAsync(Envelope("first"));
        broker.DeleteQueue();

        await transport.PublishAsync(Envelope("second")).WaitAsync(HangGuard);
        await transport.PublishAsync(Envelope("third")).WaitAsync(HangGuard);

        Assert.Equal(2, broker.Declares);
        Assert.Equal(2, broker.Left);
        Assert.Single(broker.Published, publish => publish.Body.Contains("second", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AJobThatFindsNoQueue_Fails_WhereTheApplicationDeclaresTheTopologyItself()
    {
        var broker = new WorkQueueBroker();
        await using var transport = NewTransport(broker, declareTopology: false);
        await transport.PublishAsync(Envelope("first"));
        broker.DeleteQueue();

        await Assert.ThrowsAsync<PublishReturnException>(() => transport.PublishAsync(Envelope("second")).WaitAsync(HangGuard));

        Assert.Equal(0, broker.Declares);
    }

    [Fact]
    public async Task AJobThatStaysUnroutable_FailsAfterOneMoreTry()
    {
        // Another binding is missing than those this package declares: asking again does not make one.
        var tries = 0;
        var broker = new WorkQueueBroker
        {
            OnPublish = _ =>
            {
                Interlocked.Increment(ref tries);
                throw new PublishReturnException(1, "312 NO_ROUTE", "worker.ex", "worker.rk", 312, "NO_ROUTE");
            }
        };
        await using var transport = NewTransport(broker, declareTopology: true);

        await Assert.ThrowsAsync<PublishReturnException>(() => transport.PublishAsync(Envelope("job")).WaitAsync(HangGuard));

        Assert.Equal(2, tries);
        Assert.Equal(2, broker.Declares);
    }

    [Fact]
    public async Task AJobWhoseExchangeIsGone_IsSentAgain_OnceTheTopologyHasBeenDeclared()
    {
        // The broker answers that by closing the channel.
        var gone = false;
        var broker = new WorkQueueBroker();
        broker.OnPublish = channel =>
        {
            if (!Volatile.Read(ref gone))
                return Task.CompletedTask;

            Volatile.Write(ref gone, false);
            _ = channel.CloseAsync();
            throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 404, "NOT_FOUND - no exchange 'worker.ex' in vhost '/'"));
        };
        await using var transport = NewTransport(broker, declareTopology: true);
        await transport.PublishAsync(Envelope("first"));
        Volatile.Write(ref gone, true);

        await transport.PublishAsync(Envelope("second")).WaitAsync(HangGuard);

        Assert.Equal(2, broker.Declares);
        Assert.Equal(2, broker.Left);
    }

    [Fact]
    public async Task ManyJobsThatFindNoQueue_DeclareItOnceForAll()
    {
        var broker = new WorkQueueBroker();
        await using var transport = NewTransport(broker, declareTopology: true);
        await transport.PublishAsync(Envelope("first"));
        var release = NewSignal();
        var waiting = 0;
        broker.OnPublish = async _ =>
        {
            Interlocked.Increment(ref waiting);
            await release.Task;
        };
        var publishes = Enumerable.Range(1, 10).Select(number => transport.PublishAsync(Envelope($"job-{number}"))).ToArray();
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref waiting) == 10, HangGuard);
        broker.DeleteQueue();

        release.TrySetResult();
        await Task.WhenAll(publishes).WaitAsync(HangGuard);

        Assert.Equal(10, broker.Left);
        Assert.InRange(broker.Declares, 2, 3); // one more, or two when a publish was late to learn of the first
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AChannelTheBrokerDoesNotOpen_EndsThePublishWithATimeout_AndNotAsCancelled(bool declares)
    {
        // The client gives such a request up by itself after 20 seconds, and cancels it.
        var channel = new Mock<IRabbitMqChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);
        channel
            .Setup(c => c.QueueDeclareAsync(
                It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<IDictionary<string, object?>?>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new TaskCanceledException());
        var connection = new Mock<IRabbitMqConnection>();
        connection.SetupGet(c => c.IsOpen).Returns(true);
        connection.SetupGet(c => c.Block).Returns(RabbitMqBlock.Never);
        var opened = connection.Setup(c => c.CreateChannelAsync(It.IsAny<bool>(), It.IsAny<CancellationToken>()));
        if (declares)
            opened.ReturnsAsync(channel.Object);
        else
            opened.ThrowsAsync(new TaskCanceledException());
        var factory = new Mock<IRabbitMqConnectionFactory>();
        factory.Setup(f => f.CreateConnectionAsync(It.IsAny<CancellationToken>())).ReturnsAsync(connection.Object);
        var options = NewOptions();
        options.DeclareTopology = true;
        await using var transport = new RabbitMqWorkerTransport(Options.Create(options), factory.Object);

        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => transport.PublishAsync(Envelope("job")).WaitAsync(HangGuard));

        Assert.Contains("was not sent", timeout.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("may have been accepted", timeout.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AJobTheBrokerReturned_WasNotAccepted_AndItsTimeoutSaysSo()
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.DeclareTopology = true;
        var connections = new HangingSecondChannel(broker);
        await using var transport = new RabbitMqWorkerTransport(Options.Create(options), connections);
        await transport.PublishAsync(Envelope("first"));
        broker.DeleteQueue();
        options.PublishTimeout = TimeSpan.FromSeconds(1);

        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => transport.PublishAsync(Envelope("second")).WaitAsync(HangGuard));

        Assert.Contains("was not sent", timeout.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("may have been accepted", timeout.Message, StringComparison.Ordinal);
    }

    private static RabbitMqWorkerTransport NewTransport(WorkQueueBroker broker, bool declareTopology)
    {
        var options = NewOptions();
        options.DeclareTopology = declareTopology;
        return new RabbitMqWorkerTransport(Options.Create(options), broker);
    }

    /// <summary>A broker that opens one channel per connection and never answers the request for another.</summary>
    private sealed class HangingSecondChannel(WorkQueueBroker broker) : IRabbitMqConnectionFactory
    {
        public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
        {
            var inner = await broker.CreateConnectionAsync(cancellationToken);
            var channels = 0;
            var connection = new Mock<IRabbitMqConnection>();
            connection.SetupGet(c => c.IsOpen).Returns(() => inner.IsOpen);
            connection.SetupGet(c => c.Block).Returns(RabbitMqBlock.Never);
            connection
                .Setup(c => c.CreateChannelAsync(It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(() => Interlocked.Increment(ref channels) == 1
                    ? inner.CreateChannelAsync(true, CancellationToken.None)
                    : new TaskCompletionSource<IRabbitMqChannel>().Task);
            return connection.Object;
        }
    }
}
