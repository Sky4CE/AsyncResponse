using AsyncResponse.Transports.AzureServiceBus;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// A failed Azure Service Bus message waits for its next delivery under its own lock, against the
/// emulator. A fake cannot show that the broker keeps the message back that long, that it takes the
/// late abandon from a receiver that has gone on receiving, and that a waiting message does not use up
/// the client library's prefetch window for good.
/// </summary>
[Collection(MatrixCloudLightCollection.Name)]
[Trait(Batches.Trait, Batches.MatrixCloudLight)]
public sealed class Round69CloudIntegrationTests(MatrixCloudLightFixture fixture) : IAsyncLifetime
{
    /// <summary>
    /// The emulator takes its queues from a file, so a test cannot create its own. The matrix cells
    /// lease the pairs from 00 upwards; the last one is left to this class. Its locks last a minute.
    /// </summary>
    private const string Queue = "arm-asb-worker-07";

    private ServiceBusClient? _client;

    private ServiceBusClient Client => _client!;

    public async ValueTask InitializeAsync()
    {
        _client = new ServiceBusClient(fixture.AzureServiceBusConnectionString);
        await DrainAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await DrainAsync();
        await Client.DisposeAsync();
    }

    [Fact]
    public async Task AFailedMessage_ComesBackAfterTheRedeliveryDelay_AndTheNextOneIsHandledMeanwhile()
    {
        var redeliveryDelay = TimeSpan.FromSeconds(5);
        var clock = Stopwatch.StartNew();
        var handled = new ConcurrentQueue<(string Body, TimeSpan At)>();
        using var subscriber = Subscriber(
            options => options.RedeliveryDelay = redeliveryDelay,
            body =>
            {
                handled.Enqueue((body, clock.Elapsed));
                return body == "failing" && handled.Count(one => one.Body == "failing") == 1
                    ? Task.FromException(new InvalidOperationException("the first try fails"))
                    : Task.CompletedTask;
            });
        await SendAsync("failing", "healthy");

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => handled.Count >= 3, () => $"handled [{string.Join(", ", handled)}]");
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(["failing", "healthy", "failing"], handled.Select(one => one.Body));
        var pause = handled.Last().At - handled.First().At;
        Assert.True(pause > redeliveryDelay - TimeSpan.FromMilliseconds(200), $"the failed message came back after {pause}");
        Assert.Null(await TakeAsync(TimeSpan.FromSeconds(2))); // the second try has completed it
    }

    [Fact]
    public async Task AStopWhileAFailedMessageWaits_GivesItToAPeerAtOnce()
    {
        // The delay and the lock both last longer than the peer waits, so only the stop's own abandon
        // can bring the message back in time.
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscriber = Subscriber(
            options => options.RedeliveryDelay = TimeSpan.FromSeconds(50),
            _ =>
            {
                failed.TrySetResult();
                return Task.FromException(new InvalidOperationException("handler failed"));
            });
        await SendAsync("job");

        await subscriber.StartAsync(CancellationToken.None);
        await failed.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30));

        var message = await TakeAsync(TimeSpan.FromSeconds(20));
        Assert.NotNull(message);
        Assert.Equal("job", message.Body.ToString());
        Assert.Equal(2, message.DeliveryCount); // the failed try, and this one
    }

    [Theory]
    [InlineData(1, 1)]  // no message may wait here
    [InlineData(2, 2)]
    [InlineData(3, 2)]  // from here on the client library gives places back several at a time
    [InlineData(10, 8)]
    public async Task WithAPrefetchWindow_WaitingMessagesDoNotStopTheOthers(int prefetchCount, int failing)
    {
        // These never succeed, and what waits of them waits longer than this test: a waiting message
        // keeps its place in the window, and nothing frees it before the healthy messages are through.
        string[] failed = [.. Enumerable.Range(0, failing).Select(i => $"failing-{i}")];
        string[] healthy = [.. Enumerable.Range(0, prefetchCount + 3).Select(i => $"healthy-{i}")];
        var handled = new ConcurrentQueue<string>();
        using var subscriber = Subscriber(
            options =>
            {
                options.PrefetchCount = prefetchCount;
                options.RedeliveryDelay = TimeSpan.FromSeconds(50);
            },
            body =>
            {
                handled.Enqueue(body);
                return body.StartsWith("failing", StringComparison.Ordinal)
                    ? Task.FromException(new InvalidOperationException("this message always fails"))
                    : Task.CompletedTask;
            });
        await SendAsync([.. failed, .. healthy]);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(
            () => healthy.All(body => handled.Contains(body)),
            () => $"nothing is received any more; handled [{string.Join(", ", handled)}]");
        await subscriber.StopAsync(CancellationToken.None);
    }

    private AzureServiceBusWorkerSubscriber Subscriber(Action<AzureServiceBusSubscriberOptions> configure, Func<string, Task> handle)
    {
        var options = new AzureServiceBusAsyncResponseOptions { WorkerQueue = Queue };
        configure(options.WorkerSubscriber);
        return new AzureServiceBusWorkerSubscriber(
            Options.Create(options),
            new AzureServiceBusClientAdapter(Client, ownsClient: false),
            new DelegateIngress(handle),
            NullLogger<AzureServiceBusWorkerSubscriber>.Instance);
    }

    private async Task SendAsync(params string[] bodies)
    {
        await using var sender = Client.CreateSender(Queue);
        foreach (var body in bodies)
            await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = body });
    }

    /// <summary>Takes one message off the queue for good, or <c>null</c> when none comes within <paramref name="wait"/>.</summary>
    private async Task<ServiceBusReceivedMessage?> TakeAsync(TimeSpan wait, SubQueue subQueue = SubQueue.None)
    {
        await using var receiver = Client.CreateReceiver(
            Queue,
            new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete, SubQueue = subQueue });
        return await receiver.ReceiveMessageAsync(wait);
    }

    private async Task DrainAsync()
    {
        foreach (var subQueue in (SubQueue[])[SubQueue.None, SubQueue.DeadLetter])
        {
            while (await TakeAsync(TimeSpan.FromSeconds(1), subQueue) is not null)
            {
            }
        }
    }

    private static async Task UntilAsync(Func<bool> condition, Func<string> state)
    {
        var giveUp = Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(giveUp.Elapsed < TimeSpan.FromSeconds(40), state());
            await Task.Delay(50);
        }
    }

    private sealed class DelegateIngress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }
}
