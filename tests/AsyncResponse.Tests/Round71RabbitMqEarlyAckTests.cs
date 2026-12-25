using System.Collections.Concurrent;
using System.Text;
using AsyncResponse.Testing;
using AsyncResponse.Transports.RabbitMQ;
using Moq;
using RabbitMQ.Client;
using Xunit;
using static AsyncResponse.Tests.Round69RabbitMqTests;
using static AsyncResponse.Tests.Round70RabbitMqTests;

namespace AsyncResponse.Tests;

/// <summary>
/// What a stop does with the jobs that a RabbitMQ subscriber has acknowledged as it received them and not started yet. The broker has
/// forgotten them: a dead-letter copy and a report are all that can be left of one.
/// </summary>
public sealed class Round71RabbitMqEarlyAckTests
{
    private const int Queued = 300;
    private static readonly TimeSpan DrainTimeout = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan Reserve = DrainTimeout / 4; // of the drain, for the jobs that were not started

    [Fact]
    public async Task ADeepQueue_IsDeadLetteredTogether_AndEveryJobReported()
    {
        // No copy is confirmed before all of them are on their way: a round trip for each would take longer than a stop may.
        var allSent = NewSignal();
        var sent = 0;
        var stop = await Stop.BeginAsync((_, cancellationToken) =>
        {
            if (Interlocked.Increment(ref sent) == Queued)
                allSent.TrySetResult();
            return allSent.Task.WaitAsync(cancellationToken);
        });

        await UntilAsync(() => Volatile.Read(ref sent) == Queued, () => $"{sent} of {Queued} copies are on their way");
        await UntilAsync(() => stop.Reported.Count == Queued, () => $"{stop.Reported.Count} of {Queued} jobs were reported");

        Assert.Equal(Stop.Jobs.Order(StringComparer.Ordinal), stop.Copies.Order(StringComparer.Ordinal));
        Assert.Equal(Stop.Jobs, stop.Reported);
        await stop.EndAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // they go to a database that is away as well
    public async Task ASilentBroker_CostsNoJobItsReport(bool reportsHang)
    {
        var stop = await Stop.BeginAsync(
            (_, cancellationToken) => Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken),
            reportsHang ? new TaskCompletionSource().Task : Task.CompletedTask);

        for (var passed = TimeSpan.Zero; passed < 2 * Reserve && (reportsHang || stop.Reported.IsEmpty); passed += Stop.Step)
            await stop.PassAsync();

        await UntilAsync(() => stop.Reported.Count == Queued, () => $"{stop.Reported.Count} of {Queued} jobs were reported");
        Assert.Equal(Stop.Jobs, stop.Reported);
        Assert.Empty(stop.Copies);
        await stop.EndAsync();
        Assert.Contains(stop.Log.Messages, message => message.Contains($"lapsed with {Queued} already-ACKed", StringComparison.Ordinal)
            && message.Contains($"{(reportsHang ? 0 : Queued)} of the reports had finished", StringComparison.Ordinal));
        Assert.Contains(stop.Log.Messages, message => message.Contains(Stop.Jobs[^1], StringComparison.Ordinal) && message.Contains("was not started", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ABrokerThatConfirmsSlowly_HasTheWholeReserveForTheCopies_OnceItHasConfirmedOne()
    {
        var release = NewSignal();
        var sent = 0;
        var stop = await Stop.BeginAsync((job, cancellationToken) =>
        {
            Interlocked.Increment(ref sent);
            return job == Stop.Jobs[0] ? Task.CompletedTask : release.Task.WaitAsync(cancellationToken);
        });
        await UntilAsync(
            () => Volatile.Read(ref sent) == Queued && stop.Clock.NextTimerDueAt == stop.Clock.GetUtcNow() + Reserve,
            () => $"{sent} of {Queued} copies are on their way, and the next timer is due at {stop.Clock.NextTimerDueAt:O}");

        stop.Clock.Advance(Reserve - TimeSpan.FromSeconds(1));
        release.TrySetResult();
        await UntilAsync(() => stop.Reported.Count == Queued, () => $"{stop.Reported.Count} of {Queued} jobs were reported");

        Assert.Equal(Queued, stop.Copies.Length);
        await stop.EndAsync();
    }

    private static async Task UntilAsync(Func<bool> condition, Func<string> failure)
    {
        try
        {
            await KafkaTestData.WaitUntilAsync(condition, HangGuard);
        }
        catch (TimeoutException)
        {
            Assert.Fail(failure());
        }
    }

    /// <summary>A subscriber that is told to stop while its one worker is in a long job and <see cref="Queued"/> others wait behind it.</summary>
    private sealed class Stop
    {
        public static readonly string[] Jobs = [.. Enumerable.Range(0, Queued).Select(number => $"job-{number}")];
        public static readonly TimeSpan Step = TimeSpan.FromMilliseconds(100);

        private readonly TaskCompletionSource _longJobEnds = NewSignal();
        private readonly ConcurrentQueue<string> _copies = new();
        private Task _stopping = Task.CompletedTask;

        public VirtualTimeProvider Clock { get; } = new();
        public CollectingLogger Log { get; } = new();

        /// <summary>The jobs whose copies the broker has confirmed.</summary>
        public string[] Copies => [.. _copies];

        /// <summary>The jobs that <see cref="RabbitMqSubscriberOptions.OnBackgroundFailure"/> was called for.</summary>
        public ConcurrentQueue<string> Reported { get; } = new();

        /// <summary>Begins the stop, and lets the time pass that it gives to the running job.</summary>
        /// <param name="publish">What the broker does with a dead-letter copy.</param>
        /// <param name="report">What each report waits for.</param>
        public static async Task<Stop> BeginAsync(Func<string, CancellationToken, Task> publish, Task? report = null)
        {
            var stop = new Stop();
            var copies = new Mock<IRabbitMqCopyPublisher>();
            copies
                .Setup(publisher => publisher.PublishAsync("dlx", It.IsAny<string>(), It.IsAny<BasicProperties>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<RabbitMqPublishKind>(), It.IsAny<CancellationToken>()))
                .Returns(async (string _, string _, BasicProperties _, ReadOnlyMemory<byte> body, RabbitMqPublishKind _, CancellationToken cancellationToken) =>
                {
                    var job = Encoding.UTF8.GetString(body.Span);
                    await publish(job, cancellationToken);
                    stop._copies.Enqueue(job);
                });
            var channel = new Mock<IRabbitMqChannel>();
            channel.SetupGet(c => c.IsOpen).Returns(true);
            channel.Setup(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
            var options = NewOptions();
            options.DeadLetterExchange = "dlx";
            options.WorkerSubscriber.UseAckAfterEnqueue(1, Queued, DrainTimeout);
            options.WorkerSubscriber.OnBackgroundFailure = context =>
            {
                stop.Reported.Enqueue(Encoding.UTF8.GetString(context.Body.Span));
                return new ValueTask(report ?? Task.CompletedTask);
            };
            var runs = NewSignal();
            var dispatcher = RabbitMqMessageDispatcher.Create(
                (_, _) =>
                {
                    runs.TrySetResult();
                    return stop._longJobEnds.Task;
                },
                options,
                options.WorkerSubscriber,
                stop.Log,
                "worker.q",
                RabbitMqSubscriberRole.Worker,
                copies: copies.Object,
                clock: stop.Clock);
            await dispatcher.HandleAsync(Delivery("long", 1), channel.Object, CancellationToken.None);
            await runs.Task.WaitAsync(HangGuard);
            for (var number = 0; number < Queued; number++)
                await dispatcher.HandleAsync(Delivery(Jobs[number], (ulong)number + 2), channel.Object, CancellationToken.None);

            stop._stopping = dispatcher.DisposeAsync().AsTask();
            await KafkaTestData.WaitUntilAsync(() => stop.Clock.NextTimerDueAt is not null, HangGuard);
            stop.Clock.Advance(DrainTimeout - Reserve);
            return stop;
        }

        public async Task PassAsync()
        {
            Clock.Advance(Step);
            await Task.Delay(1);
        }

        /// <summary>The stop is over in the end, although the long job is not.</summary>
        public async Task EndAsync()
        {
            for (var passed = TimeSpan.Zero; passed < 2 * Reserve && !_stopping.IsCompleted; passed += Step)
                await PassAsync();
            await _stopping.WaitAsync(HangGuard);
            _longJobEnds.TrySetResult();
        }

        private static RabbitMqDelivery Delivery(string job, ulong tag)
            => new("tag", tag, false, "worker.ex", "worker.rk", new BasicProperties { MessageId = job }, Encoding.UTF8.GetBytes(job), CancellationToken.None);
    }
}
