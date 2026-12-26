using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

public sealed class AzureServiceBusClientAdapterTests
{
    [Fact]
    public async Task ReceiverAdapter_AcceptsApplicationPropertiesDifferingOnlyInCase()
    {
        // AMQP application-property names are case-sensitive, so a producer can legally stamp
        // both 'TenantId' and 'tenantId' on one message. Copying them through the Dictionary
        // constructor with a case-insensitive comparer used Add() internally and threw
        // ArgumentException out of ReceiveMessagesAsync — before any delivery in the batch was
        // settled, so the whole batch stalled and redelivered until the lock-expiry DLQ path.
        // The copy must go through the indexer (last-seen wins), like the SQS and Kafka adapters.
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("{}"),
            messageId: "m1",
            correlationId: "c1",
            properties: new Dictionary<string, object>
            {
                ["TenantId"] = "a",
                ["tenantId"] = "b"
            });
        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(inner => inner.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([message]);
        var adapter = new AzureServiceBusReceiverAdapter(receiver.Object, queueOverride: "worker-queue");

        var deliveries = await adapter.ReceiveMessagesAsync(10, TimeSpan.FromMilliseconds(50));

        var delivery = Assert.Single(deliveries);
        // The two casings collapse to one entry under the case-insensitive lookup comparer, and
        // the lookup itself stays case-insensitive.
        Assert.Single(delivery.ApplicationProperties);
        Assert.True(delivery.ApplicationProperties.ContainsKey("TENANTID"));
    }

    [Fact]
    public async Task ReceiverAdapter_BuriesAnUnprojectableMessage_AndKeepsTheRestOfTheBatch()
    {
        // Regression (round 29): ServiceBusReceivedMessage.Body throws NotSupportedException for an
        // AMQP Value/Sequence body — what a JMS or raw-AMQP producer sends — and that throw escaped
        // the WHOLE batch. Nothing was settled, all N locks lapsed, all N DeliveryCounts advanced,
        // and the poison message crashed the receive loop again next cycle while its innocent
        // batch-mates burned attempts toward the entity's MaxDeliveryCount without ever running.
        var poison = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("{}"), messageId: "poison");
        poison.GetRawAmqpMessage().Body = AmqpMessageBody.FromValue("an AMQP Value body");
        Assert.Throws<NotSupportedException>(() => poison.Body);

        var healthy = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("""{"ok":true}"""), messageId: "healthy");

        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(inner => inner.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([poison, healthy]);
        receiver
            .Setup(inner => inner.DeadLetterMessageAsync(
                It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        var adapter = new AzureServiceBusReceiverAdapter(receiver.Object, queueOverride: "worker-queue");

        var deliveries = await adapter.ReceiveMessagesAsync(10, TimeSpan.FromMilliseconds(50));

        // The batch survives, minus the one message that could never be projected...
        Assert.Equal("healthy", Assert.Single(deliveries).MessageId);

        // ...which is buried rather than left to lapse and poison the loop forever.
        receiver.Verify(
            inner => inner.DeadLetterMessageAsync(
                poison,
                "AsyncResponseUnsupportedBody",
                nameof(NotSupportedException),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ReceiverAdapter_WhenBuryingTheUnprojectableMessageAlsoFails_StillReturnsTheRest()
    {
        // Best-effort burial: if the dead-letter itself fails the lock simply lapses and the broker
        // redelivers, which is still strictly better than losing the deliveries already projected.
        var poison = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("{}"), messageId: "poison");
        poison.GetRawAmqpMessage().Body = AmqpMessageBody.FromValue("an AMQP Value body");

        var healthy = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("""{"ok":true}"""), messageId: "healthy");

        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(inner => inner.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([poison, healthy]);
        receiver
            .Setup(inner => inner.DeadLetterMessageAsync(
                It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ServiceBusException("lock lost", ServiceBusFailureReason.MessageLockLost));
        var adapter = new AzureServiceBusReceiverAdapter(receiver.Object, queueOverride: "worker-queue");

        var deliveries = await adapter.ReceiveMessagesAsync(10, TimeSpan.FromMilliseconds(50));

        Assert.Equal("healthy", Assert.Single(deliveries).MessageId);
    }

    /// <summary>
    /// A subscriber that stops gives back a message whose handler has failed. Its receives have got less than they asked for, and with
    /// what is left of that the namespace sends the message to it once more. Closed at that moment, the receiver kept it locked: on the
    /// emulator nobody else got it before its lock had lapsed, and it had one delivery more behind it.
    /// </summary>
    [Theory]
    [InlineData(1, 1, 0, false, true)]
    [InlineData(1, 5, 2, false, true)]
    [InlineData(5, 1, 1, false, true)] // the second receive is met, but three are left of the first one
    [InlineData(1, 1, 1, false, false)] // nothing is left
    [InlineData(1, 1, 0, true, false)] // the client library releases what is in its prefetch window as it closes
    public async Task ReceiverAdapter_WaitsForAMoment_WhenWhatItHasGivenBackMayComeBackToIt(int askedFirst, int asked, int received, bool prefetches, bool waits)
    {
        var clock = new VirtualTimeProvider();
        var adapter = await AfterGivingBackAsync(clock, askedFirst, asked, received, prefetches);

        var waiting = adapter.WaitForReturnsAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(!waits, waiting.IsCompleted);
        clock.Advance(AzureServiceBusReceiverAdapter.LongestReturnTime);
        await waiting.WaitAsync(TimeSpan.FromSeconds(30));
    }

    /// <summary>
    /// With several messages not received it comes back as many times: on the emulator some closes still came in between after a quarter of
    /// a second. How long each takes shows in how long it took to give the message back. But the close needs its share of the stop's time.
    /// </summary>
    [Theory]
    [InlineData(1, 20, 60_000, 250 + 1 * (25 + 20))]
    [InlineData(16, 20, 60_000, 250 + 16 * (25 + 20))]
    [InlineData(16, 1000, 60_000, 2000)]
    [InlineData(16, 20, 500, 500)]
    public async Task ReceiverAdapter_WaitsForLonger_WhenItMayComeBackMoreOften(int asked, int givingBackTakes, int limit, int waits)
    {
        var clock = new VirtualTimeProvider();
        var adapter = await AfterGivingBackAsync(clock, askedFirst: 1, asked, received: 0, givingBackTakes: TimeSpan.FromMilliseconds(givingBackTakes));

        var waiting = adapter.WaitForReturnsAsync(TimeSpan.FromMilliseconds(limit));

        clock.Advance(TimeSpan.FromMilliseconds(waits - 1));
        Assert.False(waiting.IsCompleted);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await waiting.WaitAsync(TimeSpan.FromSeconds(30));
    }

    [Theory]
    [InlineData("nothing was given back")]
    [InlineData("that was a while ago")]
    [InlineData("the stop has no time left")]
    public async Task ReceiverAdapter_DoesNotWait_WhenThereIsNothingToWaitForOrNoTime(string situation)
    {
        var clock = new VirtualTimeProvider();
        var adapter = await AfterGivingBackAsync(clock, askedFirst: 1, asked: 1, received: 0, givesBack: situation != "nothing was given back");
        if (situation == "that was a while ago")
            clock.Advance(AzureServiceBusReceiverAdapter.LongestReturnTime);

        Assert.True(adapter.WaitForReturnsAsync(situation == "the stop has no time left" ? TimeSpan.Zero : TimeSpan.FromMinutes(1)).IsCompleted);
    }

    /// <summary>A receiver whose first receive has brought a message, which was given back after a second receive.</summary>
    private static async Task<AzureServiceBusReceiverAdapter> AfterGivingBackAsync(
        VirtualTimeProvider clock, int askedFirst, int asked, int received, bool prefetches = false, TimeSpan givingBackTakes = default, bool givesBack = true)
    {
        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .SetupSequence(inner => inner.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([Message("failed")])
            .ReturnsAsync([.. Enumerable.Range(0, received).Select(number => Message($"m{number}"))]);
        receiver
            .Setup(inner => inner.AbandonMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                clock.Advance(givingBackTakes);
                return Task.CompletedTask;
            });
        var adapter = new AzureServiceBusReceiverAdapter(receiver.Object, "workers") { Clock = clock, Prefetches = prefetches };
        var first = Assert.Single(await adapter.ReceiveMessagesAsync(askedFirst, TimeSpan.FromSeconds(1)));
        await adapter.ReceiveMessagesAsync(asked, TimeSpan.FromSeconds(1));
        await (givesBack ? first.AbandonAsync() : first.CompleteAsync());
        return adapter;
    }

    private static ServiceBusReceivedMessage Message(string id)
        => ServiceBusModelFactory.ServiceBusReceivedMessage(body: BinaryData.FromString("{}"), messageId: id);
}
