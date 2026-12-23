using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Diagnostics;
using System.Net;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.Tests;

public class RedisAsyncResponseChannelWaiterTests
{
    private readonly Mock<IConnectionMultiplexer> _multiplexer = new();
    private readonly Mock<ISubscriber> _subscriber = new();
    private readonly Mock<IRecoveryStateStore> _store = new();
    private readonly FakeRedisChannelSubscriber _channelSubscriber = new();
    private readonly Mock<IRecoverySpy> _resumedFlow = new();
    private readonly ServiceProvider _services;

    public RedisAsyncResponseChannelWaiterTests()
    {
        _services = new ServiceCollection().AddSingleton(_resumedFlow.Object).BuildServiceProvider();
        _multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(_subscriber.Object);
        _store
            .Setup(s => s.SaveAsync(
                It.IsAny<string>(),
                It.IsAny<RecoveryState>(),
                It.IsAny<TimeSpan>(),
                It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _store
            .Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
    }

    /// <summary>
    /// Fake for the channel's async subscribe seam (ChannelMessageQueue is sealed and cannot be
    /// mocked): captures the handler for tests to push messages through, and counts unsubscribes.
    /// </summary>
    private sealed class FakeRedisChannelSubscriber : IRedisChannelSubscriber
    {
        private int _unsubscribeCount;
        private readonly List<Func<RedisChannel, RedisValue, Task>> _handlers = [];

        public RedisChannel SubscribedChannel { get; private set; }
        public Func<RedisChannel, RedisValue, Task>? Handler { get; private set; }

        /// <summary>Every subscription's handler, in subscribe order — one per waiter, as Redis pub/sub fans out.</summary>
        public IReadOnlyList<Func<RedisChannel, RedisValue, Task>> Handlers => _handlers;
        public Exception? SubscribeException { get; set; }
        public Exception? UnsubscribeException { get; set; }
        public RedisValue? InvokeOnSubscribe { get; set; }
        public Action<RedisChannel>? OnSubscribe { get; set; }

        /// <summary>
        /// Run after <see cref="InvokeOnSubscribe"/> is admitted, given the subscription instance
        /// (<c>onMessage.Target</c>) — lets a test await deterministically past the async
        /// admission-only handoff (<c>HandleMessageAsync</c> returns once ADMITTED, not once the
        /// message finished processing) before <see cref="SubscribeAsync"/> returns, so the inline
        /// "cleanup started before the subscription was assigned" race is pinned instead of merely
        /// possible.
        /// </summary>
        public Func<object, Task>? AfterInvokeOnSubscribe { get; set; }
        public int UnsubscribeCount => Volatile.Read(ref _unsubscribeCount);

        /// <summary>Every channel-wide unsubscribe, in call order (the channel names).</summary>
        public System.Collections.Concurrent.ConcurrentQueue<string> UnsubscribeAllCalls { get; } = new();

        public Task UnsubscribeAllAsync(RedisChannel channel)
        {
            UnsubscribeAllCalls.Enqueue(channel.ToString()!);
            return Task.CompletedTask;
        }

        public async Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
        {
            if (SubscribeException is not null)
                throw SubscribeException;

            OnSubscribe?.Invoke(channel);
            SubscribedChannel = channel;
            Handler = onMessage;
            _handlers.Add(onMessage);
            if (InvokeOnSubscribe is { } message)
            {
                await onMessage(channel, message);
                if (AfterInvokeOnSubscribe is { } hook)
                    await hook(onMessage.Target!);
            }
            return new Subscription(this);
        }

        private sealed class Subscription(FakeRedisChannelSubscriber owner) : IRedisChannelSubscription
        {
            public ValueTask DisposeAsync()
            {
                Interlocked.Increment(ref owner._unsubscribeCount);
                return owner.UnsubscribeException is null
                    ? ValueTask.CompletedTask
                    : ValueTask.FromException(owner.UnsubscribeException);
            }
        }
    }

    [Fact]
    public async Task CreateResponseWaiter_TerminalDeliveryDuringRecoverySave_CompensatesTheOrphanedRegistration()
    {
        // The registration-save race: the message pump is live before the recovery state is
        // saved. A terminal response landing in that window runs cleanup, whose delete no-ops
        // (nothing saved yet); the save then commits an orphaned callback-armed registration that
        // would resurrect recovery for a completed wait on any later publish. The creator must
        // compensate with a second delete after the save when cleanup already started.
        //
        // Determinism: awaiting the handler only awaits executor ADMISSION — processing (and the
        // cleanup it triggers) runs on the executor afterwards. If the save were released on a
        // free-running clock, cleanup could land after the save instead, where its own delete
        // removes the committed row (one delete, no orphan — correct, but a different
        // interleaving than the one this test pins). So the save completes only once cleanup's
        // delete has been OBSERVED: cleanup sets cleanupStarted before that delete, so the
        // post-save check deterministically sees it and must compensate.
        var saveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cleanupDeleteIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                saveStarted.TrySetResult();
                await cleanupDeleteIssued.Task;
            });
        _store
            .Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true)
            .Callback(() => cleanupDeleteIssued.TrySetResult());
        var channel = CreateChannel();

        var waiterTask = channel.CreateResponseWaiter<OperationResult>("corr-save-race");
        await saveStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Terminal response arrives while the save is still in flight: waiter completes, cleanup
        // runs its (no-op) delete — which is what releases the parked save.
        await _channelSubscriber.Handler!(
            _channelSubscriber.SubscribedChannel,
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"fast"},"ExceptionMessage":null,"ExceptionStackTrace":null}""");

        await using var waiter = await waiterTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask).Status);

        // One delete from cleanup (pre-save no-op) plus the post-save compensation.
        _store.Verify(
            s => s.TryDeleteAsync("corr-save-race", It.IsAny<Guid>(), It.IsAny<CancellationToken>()),
            Times.AtLeast(2));
    }

    [Fact]
    public async Task CreateResponseWaiter_SaveFailureAfterTerminalSettledTheWait_ReturnsTheCompletedWaiter()
    {
        // A terminal delivery settles the wait while the recovery-state save is in flight, and
        // the save then FAILS. Rethrowing (the plain subscribe-failure contract) would discard a
        // response the waiter already holds — the exact loss the library exists to prevent — and
        // the same interleaving with a healthy store returns the completed waiter. The save is
        // released by failing only once cleanup's delete has been observed, so the failure is
        // deterministically post-settlement.
        var saveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cleanupDeleteIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                saveStarted.TrySetResult();
                await cleanupDeleteIssued.Task;
                throw new InvalidOperationException("recovery save failed");
            });
        _store
            .Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true)
            .Callback(() => cleanupDeleteIssued.TrySetResult());
        var channel = CreateChannel();

        var waiterTask = channel.CreateResponseWaiter<OperationResult>("corr-save-fail");
        await saveStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await _channelSubscriber.Handler!(
            _channelSubscriber.SubscribedChannel,
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"settled"},"ExceptionMessage":null,"ExceptionStackTrace":null}""");

        await using var waiter = await waiterTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("settled", (await waiter.ResponseTask).Message);
    }

    [Fact]
    public async Task CreateResponseWaiter_TerminalDeliveryInsideSubscribe_StillUnsubscribes()
    {
        // Deliveries can start inside SubscribeAsync, before the creator's `subscription` local is
        // assigned. If the message completes the waiter and cleanup runs to completion first, the
        // cleanup's unsubscribe sees a null subscription and the latched cleanup never re-runs —
        // a zombie server-side subscription that makes every future publish/probe report a live
        // waiter, permanently suppressing lost-subscriber recovery for the correlation id. The
        // creator must unsubscribe after the assignment when cleanup already started.
        _channelSubscriber.InvokeOnSubscribe =
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"inline"},"ExceptionMessage":null,"ExceptionStackTrace":null}""";
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-inline");

        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask).Status);

        // Cleanup runs on the executor after handler ADMISSION, so it races the creator: either
        // cleanup's unsubscribe sees the assigned subscription, or it saw null and the creator's
        // post-assignment compensation unsubscribes — and in the overlap BOTH may (unsubscribe is
        // idempotent). The zombie being pinned away is "no unsubscribe ever", so the invariant is
        // eventually-at-least-one, not exactly-one-by-now.
        await Eventually(() => _channelSubscriber.UnsubscribeCount >= 1);
    }

    [Fact]
    public async Task CreateResponseWaiter_TerminalDeliveryInsideSubscribe_WhenTheUnsubscribeLogThrows_DoesNotReportAFailedUnsubscribe()
    {
        // Regression (r2/R2-05): UnsubscribeQuietlyAsync is documented "Never faults", but its
        // success-path LogDebug was unguarded — a throwing logger provider on that one line was
        // caught by the method's OWN catch block and relogged as "Error during unsubscribe-once",
        // reporting a real unsubscribe that succeeded as a failed one (unlike its twin,
        // ReleasePubSubQuietlyAsync, whose lines already went through SafeLog independently).
        _channelSubscriber.InvokeOnSubscribe =
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"inline"},"ExceptionMessage":null,"ExceptionStackTrace":null}""";
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Unsubscribed from channel" };
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger);

        // HandleMessageAsync returns once the message is ADMITTED to the executor, not once it
        // finished processing — so awaiting it alone does not guarantee CleanupStarted is true
        // before SubscribeAsync returns (the compensation branch this pins). CleanupStarted is
        // flipped synchronously as CleanupCoreAsync's very first statement, so once it is true it
        // stays true — this only ever waits for that one-way transition, and a bounded real-time
        // deadline here is a hang guard (a stuck cleanup fails the test loudly), not something the
        // test's correctness depends on the way a fixed sleep would be. (A follow-up work item
        // enqueued on the same channel's executor was tried as a "wait for an event" alternative,
        // but that executor can retire — and get tombstoned — the instant this trivial synchronous
        // predicate's delivery finishes, racing this very hook; enqueuing behind it then never
        // runs at all, which is worse than polling a monotonic flag.)
        _channelSubscriber.AfterInvokeOnSubscribe = async subscription =>
        {
            var cleanupStarted = subscription.GetType().GetProperty("CleanupStarted")!;
            var guard = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!(bool)cleanupStarted.GetValue(subscription)!)
            {
                Assert.True(DateTime.UtcNow < guard, "CleanupStarted never became true before SubscribeAsync returned");
                await Task.Yield();
            }
        };

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-inline-log-throws");

        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask).Status);
        Assert.True(_channelSubscriber.UnsubscribeCount >= 1);

        Assert.False(logger.HasEntry(LogLevel.Error, "Error during unsubscribe-once"));
    }

    [Fact]
    public async Task CreateResponseWaiter_TerminalDeliveryInsideSubscribe_SkipsTheSaveAndItsCompensatingDelete()
    {
        // r3/R3-03: cleanup already started before the save, so the save is skipped; the
        // compensating delete existed only for a save that ran, and issuing it anyway cost a
        // round trip and, when it failed, logged a false "registration remains until TTL".
        _channelSubscriber.InvokeOnSubscribe =
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"inline"},"ExceptionMessage":null,"ExceptionStackTrace":null}""";
        var cleanupDelete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .Callback(() => cleanupDelete.TrySetResult())
            .ThrowsAsync(new InvalidOperationException("delete failed"));
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel>();
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger);
        // The cleanup's recovery delete runs right after CleanupStarted is latched: awaiting it
        // pins "cleanup started before SubscribeAsync returned" on the actual signal.
        _channelSubscriber.AfterInvokeOnSubscribe = _ => cleanupDelete.Task.WaitAsync(TimeSpan.FromSeconds(30));

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-inline-skip-save");

        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask).Status);
        _store.Verify(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()), Times.Never);
        Assert.False(logger.HasEntry(LogLevel.Error, "Post-save recovery-state compensation delete failed"));
    }

    [Fact]
    public async Task CreateResponseWaiter_CompletesFromSubscribedRedisMessage()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-a",
            timeout: TimeSpan.FromSeconds(5));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "done" });

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("done", result.Message);
        Assert.Equal("asyncresponse:response:corr-a", _channelSubscriber.SubscribedChannel.ToString());
        _store.Verify(s => s.SaveAsync(
            "corr-a",
            It.Is<RecoveryState>(state => state.CorrelationId == "corr-a"
                && state.PayloadTypeFullName == typeof(OperationResult).FullName),
            It.IsAny<TimeSpan>(),
            It.IsAny<CancellationToken>()), Times.Once);
        await Eventually(() => _channelSubscriber.UnsubscribeCount == 1);
    }

    [Fact]
    public async Task CreateResponseWaiter_ValidatesCorrelationAndUsesRecoveryExpiryAsTimeoutFallback()
    {
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = null,
            RecoveryStateExpiry = TimeSpan.FromMinutes(1)
        });

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            channel.CreateResponseWaiter<OperationResult>(" "));
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("fallback-timeout");

        Assert.False(waiter.ResponseTask.IsCompleted);
    }

    [Fact]
    public async Task DuplicateTerminalMessages_DoNotReplaceFirstCompletion()
    {
        var channel = CreateChannel();

        await using (var success = await channel.CreateResponseWaiter<OperationResult>("duplicate-success"))
        {
            var handler = _channelSubscriber.Handler!;
            var subscribed = _channelSubscriber.SubscribedChannel;
            var json = JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
            {
                Success = true,
                Payload = new OperationResult { Status = OperationStatus.Completed, Message = "first" }
            }, AsyncResponseEnvelopeOptions<OperationResult>.Instance);
            await handler(subscribed, json);
            await handler(subscribed, json);
            Assert.Equal("first", (await success.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2))).Message);
        }

        await DuplicateFaultAsync(channel, "duplicate-null", "null", typeof(JsonException));
        await DuplicateFaultAsync(
            channel,
            "duplicate-schema",
            JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
            {
                SchemaVersion = AsyncResponseEnvelopeSchema.Current + 1,
                Success = true,
                Payload = new OperationResult()
            }, AsyncResponseEnvelopeOptions<OperationResult>.Instance),
            typeof(InvalidOperationException));
        await DuplicateFaultAsync(
            channel,
            "duplicate-remote",
            JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
            {
                Success = false,
                ExceptionMessage = "remote"
            }, AsyncResponseEnvelopeOptions<OperationResult>.Instance),
            typeof(Exception));
        await DuplicateFaultAsync(channel, "duplicate-malformed", "{not-json", typeof(InvalidDataException));
    }

    [Fact]
    public async Task CreateResponseWaiter_CompletionPredicateCanWaitForLaterMessages()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-a",
            completionPredicate: payload => new ValueTask<bool>(payload.Status == OperationStatus.Completed),
            timeout: TimeSpan.FromSeconds(5));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Running, Message = "still running" });
        await Task.Delay(50);
        Assert.False(waiter.ResponseTask.IsCompleted);

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "done" });

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("done", result.Message);
    }

    [Fact]
    public async Task CreateResponseWaiter_RemoteFailureEnvelopeFaultsWaiter()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-a",
            timeout: TimeSpan.FromSeconds(5));

        await PublishEnvelope(new AsyncResponseEnvelope<OperationResult>
        {
            Success = false,
            ExceptionMessage = "remote failed",
            ExceptionStackTrace = "remote stack"
        });

        var ex = await Assert.ThrowsAsync<Exception>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal("remote failed", ex.Message);
        Assert.Equal("remote stack", ex.Data["RemoteStackTrace"]);
    }

    [Fact]
    public async Task CreateResponseWaiter_MalformedRedisMessageFaultsWaiter()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-a",
            timeout: TimeSpan.FromSeconds(5));

        await _channelSubscriber.Handler!.Invoke(_channelSubscriber.SubscribedChannel, "{not-json");

        // The body-free parse failure (JsonSafety), not the raw reader's JsonException.
        await Assert.ThrowsAsync<InvalidDataException>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    /// <summary>
    /// Round 36: the reader deserialized the wire bytes directly, so a payload that failed to
    /// convert faulted the waiter with — and logged — the raw System.Text.Json exception, whose
    /// message quotes the inbound dictionary key (<c>Path: $.Payload.Values['…']</c>). Pre-fix
    /// failure: the marker is in the waiter's exception and in the channel's error log.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_MalformedPayload_DoesNotEchoInboundKeysIntoLogsOrTheWaiter()
    {
        var logger = new CollectingLogger();
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger.For<RedisAsyncResponseChannel>());

        await using var waiter = await channel.CreateResponseWaiter<Round36RegressionTests.LeakProbePayload>(
            "corr-leak",
            timeout: TimeSpan.FromSeconds(5));

        await _channelSubscriber.Handler!.Invoke(_channelSubscriber.SubscribedChannel, Round36RegressionTests.LeakingEnvelope);

        var ex = await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
        Round36RegressionTests.AssertNoMarker(ex, logger);
    }

    /// <summary>
    /// Fixpoint r1 (S3#8). A failure envelope's <c>ExceptionMessage</c> is chosen by whoever
    /// produced it, yet it went raw into a Warning on every delivery and into the wait's activity
    /// status — megabytes of it, with CR/LF forging log lines — while only the stack trace was
    /// capped. The log no longer quotes it (DB-channel parity) and the status carries a capped,
    /// escaped excerpt; the waiter still receives it whole. Pre-fix: the forged line is in the log
    /// and the status.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_RemoteFailure_KeepsItsMessageOutOfTheLog_AndCapsAndEscapesTheStatus()
    {
        using var activities = new AsyncResponseActivityCollector();
        var logger = new CollectingLogger();
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger.For<RedisAsyncResponseChannel>());
        var hostile = "boom\r\nFORGED entry " + new string('x', 100_000);

        await using (var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-hostile", timeout: TimeSpan.FromSeconds(5)))
        {
            await PublishEnvelope(new AsyncResponseEnvelope<OperationResult> { Success = false, ExceptionMessage = hostile });

            var ex = await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
            Assert.Equal(hostile, ex.Message);
        }

        Assert.DoesNotContain(logger.Entries, entry =>
            entry.Message.Contains("FORGED", StringComparison.Ordinal)
            || entry.Exception?.Message.Contains("FORGED", StringComparison.Ordinal) == true);
        var wait = Assert.Single(activities.All(), activity => activity.OperationName == "asyncresponse.wait");
        Assert.Equal(System.Diagnostics.ActivityStatusCode.Error, wait.Status);
        var status = Assert.IsType<string>(wait.StatusDescription);
        Assert.DoesNotContain('\r', status);
        Assert.DoesNotContain('\n', status);
        Assert.StartsWith("boom\\u000d\\u000aFORGED", status, StringComparison.Ordinal);
        Assert.True(status.Length < 1_000, $"The status quoted {status.Length} characters of the remote message.");
    }

    [Fact]
    public async Task CreateResponseWaiter_NullEnvelopeFaultsWaiter()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-null",
            timeout: TimeSpan.FromSeconds(5));

        await _channelSubscriber.Handler!.Invoke(_channelSubscriber.SubscribedChannel, "null");

        await Assert.ThrowsAsync<JsonException>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task CreateResponseWaiter_UnsubscribeFailureDoesNotMaskCompletedResponse()
    {
        _channelSubscriber.UnsubscribeException = new InvalidOperationException("unsubscribe failed");
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-cleanup",
            timeout: TimeSpan.FromSeconds(5));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "done" });

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("done", result.Message);
        await Eventually(() => _channelSubscriber.UnsubscribeCount >= 1);
    }

    [Fact]
    public async Task CreateResponseWaiter_WhenExecutionContextFlowIsSuppressed_StillProcessesMessage()
    {
        var channel = CreateChannel();
        Task<IAsyncResponseWaiter<OperationResult>> waiterTask;
        using (ExecutionContext.SuppressFlow())
        {
            waiterTask = channel.CreateResponseWaiter<OperationResult>(
                "corr-no-context",
                timeout: TimeSpan.FromSeconds(5));
        }

        await using var waiter = await waiterTask;

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "done" });

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("done", result.Message);
    }

    [Fact]
    public async Task CreateResponseWaiter_TimeoutFaultsAndCleansUp()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-timeout",
            timeout: TimeSpan.FromMilliseconds(5));

        await Assert.ThrowsAsync<TimeoutException>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
        await Eventually(() => _channelSubscriber.UnsubscribeCount == 1);
        _store.Verify(s => s.TryDeleteAsync("corr-timeout", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task CreateResponseWaiter_TimeoutFiresOnTheInjectedClock()
    {
        // Regression: the waiter timeout was armed on a default CancellationTokenSource — the
        // system clock — while the same channel stamped RegisteredAtUtc from the injected
        // TimeProvider. Under a virtual clock a production-sized timeout could never fire
        // (DbChannelShared parity: its timeout CTS is created on the injected clock for exactly
        // this reason).
        var clock = new AsyncResponse.Testing.VirtualTimeProvider();
        var channel = CreateChannel(
            new RedisAsyncResponseOptions
            {
                DefaultTimeout = TimeSpan.FromSeconds(5),
                RecoveryStateExpiry = TimeSpan.FromMinutes(5)
            },
            timeProvider: clock);

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-virtual-timeout",
            timeout: TimeSpan.FromMinutes(10));

        var guard = TimeProvider.System.GetUtcNow() + TimeSpan.FromSeconds(5);
        while (!waiter.ResponseTask.IsCompleted)
        {
            Assert.True(TimeProvider.System.GetUtcNow() < guard, "advancing the virtual clock never fired the waiter timeout");
            clock.Advance(TimeSpan.FromMinutes(11));
            await Task.Delay(TimeSpan.FromMilliseconds(5));
        }

        // The waiter's own timeout — not a real-time guard — must be what faulted the task.
        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => waiter.ResponseTask);
        Assert.Contains("corr-virtual-timeout", timeout.Message);
    }

    [Fact]
    public async Task WaiterTimeout_DrainsTheExecutorBeforeFaulting_SoAnInFlightDeliveryStillWins()
    {
        // Regression (round 29): the timeout faulted the waiter BEFORE draining the per-correlation
        // executor, so a delivery already inside it — mid Until-predicate, holding a message the
        // publisher was told was delivered — lost the race and a consumed response was reported as
        // a timeout. The terminal exception is now applied after the drain, where TrySet loses.
        var channel = CreateChannel();
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-drain-timeout",
            completionPredicate: async _ =>
            {
                insidePredicate.TrySetResult();
                await releasePredicate.Task;
                return true;
            },
            timeout: TimeSpan.FromMilliseconds(50));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "delivered" });
        await insidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // The 50ms timeout fires while the predicate still holds the executor.
        await Task.Delay(300);
        Assert.False(waiter.ResponseTask.IsCompleted, "the waiter was settled before the in-flight delivery had drained");

        releasePredicate.TrySetResult();

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("delivered", result.Message);
    }

    [Fact]
    public async Task WaiterTimeout_WhenTheDrainWinsTheRace_DoesNotReportATimeoutDiagnostic()
    {
        // Regression (r2/R2-04): OnTimeout logged "Timed out", tagged the activity "timeout" and
        // incremented the timeout counter BEFORE the drain, so a delivery already inside the
        // executor that wins the drain race still got a timeout diagnostic on a wait that in fact
        // carries the delivered result. The diagnostics now only fire once the drain confirms the
        // timeout actually won (TrySetException succeeded).
        //
        // Determinism: the timeout is armed on an injected virtual clock (never a real 50ms timer
        // plus a hopeful real sleep), and advancing the clock past it is not enough on its own —
        // it only guarantees the callback was *invoked*, not that its fire-and-forget Task.Run has
        // reached DrainThenCleanupAsync's enqueue. The drain marker showing up as pending work on
        // the correlation's executor — behind the predicate item, which is still running — is the
        // observable proof the timeout's drain has actually started before the predicate is let go.
        using var activities = new AsyncResponseActivityCollector();
        var clock = new VirtualTimeProvider();
        var channel = CreateChannel(
            new RedisAsyncResponseOptions { DefaultTimeout = TimeSpan.FromSeconds(5), RecoveryStateExpiry = TimeSpan.FromMinutes(5) },
            timeProvider: clock);
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using (var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-drain-race-diagnostic",
            completionPredicate: async _ =>
            {
                insidePredicate.TrySetResult();
                await releasePredicate.Task;
                return true;
            },
            timeout: TimeSpan.FromMilliseconds(50)))
        {
            await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "delivered" });
            await insidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Fire the waiter's own timeout on the virtual clock while the predicate still holds
            // the executor, then wait for the drain's marker to actually be admitted behind it.
            var registry = GetExecutorRegistry(channel);
            var channelName = _channelSubscriber.SubscribedChannel.ToString()!;
            clock.Advance(TimeSpan.FromMilliseconds(51));
            await Eventually(() => PendingWorkItems(registry, channelName) >= 1);
            Assert.False(waiter.ResponseTask.IsCompleted, "the waiter was settled before the in-flight delivery had drained");

            releasePredicate.TrySetResult();

            var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("delivered", result.Message);
        }

        var wait = Assert.Single(activities.All(), activity => activity.OperationName == "asyncresponse.wait");
        Assert.NotEqual(System.Diagnostics.ActivityStatusCode.Error, wait.Status);
    }

    [Fact]
    public async Task CreateResponseWaiter_StampsRegisteredAtFromTheInjectedTimeProvider()
    {
        // Regression (round 29): the stamp came from DateTime.UtcNow, which no host can substitute.
        // The watchdog judges staleness as "utcNow - RegisteredAtUtc" from whichever host scans, so
        // a skewed stamp made registrations either never age (a stuck flow stays invisible, health
        // stays green) or age instantly (healthy waits page the operator every scan).
        var time = new VirtualTimeProvider(new DateTimeOffset(2031, 5, 4, 3, 2, 1, TimeSpan.Zero));
        RecoveryState? saved = null;
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Callback((string _, RecoveryState state, TimeSpan _, CancellationToken _) => saved = state)
            .Returns(Task.CompletedTask);

        var channel = CreateChannel(
            new RedisAsyncResponseOptions { DefaultTimeout = TimeSpan.FromSeconds(5), RecoveryStateExpiry = TimeSpan.FromMinutes(5) },
            timeProvider: time);

        await using var waiter = await channel.CreateRecoverableResponseWaiter<OperationResult>(
            "corr-registered-at",
            resumeCallback: new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IAsyncResponsePublisher).FullName!,
                MethodName = "Resume",
                Params = []
            },
            timeout: TimeSpan.FromSeconds(5));

        Assert.NotNull(saved);
        Assert.Equal(time.GetUtcNow().UtcDateTime, saved!.RegisteredAtUtc);
    }

    [Fact]
    public async Task WaiterTimeout_WhenTheTimeoutLogThrows_StillSettlesTheWaiter()
    {
        // Regression: the timeout body logged/tagged/recorded BEFORE calling DrainThenCleanupAsync,
        // so a throwing logger (or metrics listener) skipped the settle-and-cleanup entirely —
        // ResponseTask stayed pending forever with the SUBSCRIBE/executor/recovery registration
        // leaked, only surfaced as an unrelated "Error handling waiter timeout" log. Now that the
        // timeout body's own logging goes through SafeLog, a throwing logger provider on that log
        // line no longer prevents the settle-and-cleanup below it.
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Timed out waiting" };
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger);

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-timeout-throws-settle",
            timeout: TimeSpan.FromMilliseconds(5));

        var ex = await Assert.ThrowsAsync<TimeoutException>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("corr-timeout-throws-settle", ex.Message);
    }

    [Fact]
    public async Task WaiterTimeout_WhoseCleanupFails_WithAThrowingLogger_DoesNotFaultTheTimeoutTask()
    {
        // Regression (fixpoint r3 R3-11/E4): the timeout body runs fire-and-forget, and its catch
        // logged unguarded — a failing cleanup plus a throwing provider left a faulted task nobody
        // observes. The body is awaited directly here (OnTimeout discards it).
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Error handling waiter timeout" };
        var options = new RedisAsyncResponseOptions { DefaultTimeout = TimeSpan.FromSeconds(5), RecoveryStateExpiry = TimeSpan.FromMinutes(5) };
        var channel = CreateChannel(options, logger);
        // Not disposed: its latched cleanup is the one this test makes fail.
        var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-timeout-cleanup-fails", timeout: TimeSpan.FromMinutes(10));
        var subscription = _channelSubscriber.Handler!.Target!;

        // An unusable drain budget: the drain cannot be armed and the unsubscribe wait throws, so
        // the cleanup faults into the timeout body's catch.
        options.DisposalDrainTimeout = TimeSpan.FromMilliseconds(-5);
        var body = subscription.GetType().GetMethod("HandleTimeoutAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

        await ((Task)body.Invoke(subscription, null)!).WaitAsync(TimeSpan.FromSeconds(30));

        await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask);
    }

    [Fact]
    public async Task ProcessMessage_WhenACompletionPredicateFailureLogThrows_StillSettlesTheWaiter()
    {
        // Regression (r2/R2-01): ProcessMessageAsync's generic catch logged BEFORE setting
        // `finished = true`/TrySetException, so a throwing logger provider on that line skipped
        // the settle entirely AND left `finished` false, so the finally block's cleanup never
        // ran either — the waiter hung until its own timeout, misreporting a consumed
        // error/predicate failure as a TimeoutException (sibling of the R1-02/R1-07 fixes).
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Error processing message" };
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger);
        var predicateFailure = new InvalidOperationException("predicate boom");

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-process-throws-settle",
            completionPredicate: _ => throw predicateFailure,
            timeout: TimeSpan.FromSeconds(5));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "x" });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Same(predicateFailure, ex);
    }

    [Fact]
    public async Task CreateResponseWaiter_NonAsciiPayload_RoundTripsThroughTheUtf8BytePath()
    {
        var channel = CreateChannel();

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-utf8",
            timeout: TimeSpan.FromSeconds(5));

        // Delivered as raw UTF-8 bytes, exactly how StackExchange.Redis hands pub/sub values
        // over; the message covers 2-, 3-, and 4-byte UTF-8 sequences.
        var message = "Grüße 数据 🚀";
        var json = JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
        {
            Success = true,
            Payload = new OperationResult { Status = OperationStatus.Completed, Message = message }
        }, AsyncResponseEnvelopeOptions<OperationResult>.Instance);
        await _channelSubscriber.Handler!.Invoke(
            _channelSubscriber.SubscribedChannel,
            Encoding.UTF8.GetBytes(json));

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(message, result.Message);
    }

    [Fact]
    public async Task DrainThenCleanup_WhenTheLapsedDrainLogThrows_StillFaultsTheWaiterAsIndeterminate()
    {
        // Regression: the lapsed-drain catch logged and tagged BEFORE the TrySetException below it,
        // so a throwing logger skipped the indeterminate fault entirely — the waiter's
        // DisposeAsync/timeout then threw with ResponseTask unsettled and the subscription/
        // registration leaked, instead of the explicit indeterminate contract other callers rely on.
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "did not prove settlement" };
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5),
            DisposalDrainTimeout = TimeSpan.FromMilliseconds(100)
        }, logger);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wedged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-drain-lapse-throwing-logger",
            completionPredicate: async _ =>
            {
                started.TrySetResult();
                await wedged.Task;
                return true;
            },
            timeout: TimeSpan.FromSeconds(30));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "wedged" });
        // Wait for the predicate to actually be admitted onto the executor (not a fixed real
        // delay) before disposal starts the drain.
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await waiter.DisposeAsync();

        var ex = await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(
            () => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("corr-drain-lapse-throwing-logger", ex.Message);

        wedged.TrySetResult();
    }

    [Fact]
    public async Task DrainThenCleanup_WhenADeliveryAlreadySettledTheWait_TheLapsedDrainLogsNoIndeterminateWarning()
    {
        // Regression (fixpoint-light r1 C4): the lapsed-drain catch tagged the activity and logged
        // the indeterminate warning BEFORE calling _tcs.TrySetException(...), and unconditionally —
        // even when a delivery had already won the race and TrySetException lost. Fixed to mirror
        // the overload path (OnOverloadedAsync): fault first, log/tag only when TrySetException
        // actually won. Here the wait is settled directly (standing in for a delivery that won
        // through some other path) while the wedged predicate keeps the executor busy, so the
        // disposal drain still lapses despite the wait already carrying a real result.
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel>();
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5),
            DisposalDrainTimeout = TimeSpan.FromMilliseconds(100)
        }, logger);

        var wedged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-drain-lapse-already-won",
            completionPredicate: async _ =>
            {
                await wedged.Task;
                return true;
            },
            timeout: TimeSpan.FromSeconds(30));

        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "wedged" });

        // Reach into the subscription behind the waiter and settle its response task directly —
        // the wedged predicate above still occupies the executor, so the marker-based drain below
        // still lapses even though the wait is already won.
        var cleanupField = waiter.GetType()
            .GetFields(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public)
            .First(f => typeof(Delegate).IsAssignableFrom(f.FieldType));
        var cleanupAsync = (Delegate)cleanupField.GetValue(waiter)!;
        var subscription = cleanupAsync.Target!;
        var subscriptionField = subscription.GetType()
            .GetFields(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public)
            .First(f => f.FieldType.Name.StartsWith("RedisSubscription", StringComparison.Ordinal));
        var subscriptionInstance = subscriptionField.GetValue(subscription)!;
        var tcs = (TaskCompletionSource<OperationResult>)subscriptionInstance.GetType()
            .GetField("_tcs", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(subscriptionInstance)!;
        Assert.True(tcs.TrySetResult(new OperationResult { Status = OperationStatus.Completed, Message = "already-won" }));

        await waiter.DisposeAsync();

        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("already-won", result.Message);
        Assert.False(logger.HasEntry(LogLevel.Warning, "did not prove settlement"));

        wedged.TrySetResult();
    }

    [Fact]
    public async Task CreateResponseWaiter_SubscribeFailureThrowsAndDeletesRecoveryState()
    {
        var failure = new InvalidOperationException("subscribe failed");
        _channelSubscriber.SubscribeException = failure;
        var channel = CreateChannel();

        // Must throw rather than return a pre-faulted waiter: the builder's contract is that the
        // trigger only runs once the subscription AND recovery state exist, so a registration
        // failure has to surface before any trigger could fire the remote operation.
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.CreateResponseWaiter<OperationResult>(
                "corr-a",
                timeout: TimeSpan.FromSeconds(5)));
        Assert.Same(failure, ex);
        _store.Verify(s => s.SaveAsync(
            It.IsAny<string>(),
            It.IsAny<RecoveryState>(),
            It.IsAny<TimeSpan>(),
            It.IsAny<CancellationToken>()), Times.Never);
        _store.Verify(s => s.TryDeleteAsync("corr-a", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    /// <summary>
    /// Fixpoint round 2 (GS4#2). StackExchange.Redis registers a subscription's queue BEFORE it
    /// sends SUBSCRIBE and does not undo that when the command fails, so a failed subscribe never
    /// handed back the queue to remove: it stayed registered unread, was re-subscribed on every
    /// reconnect until process exit, and kept PUBLISH/NUMSUB counting a phantom waiter for a reused
    /// correlation id. The failed waiter's cleanup, holding the channel alone, now removes every
    /// local registration for it. Pre-fix: no channel-wide unsubscribe at all.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_SubscribeFailure_RemovesTheQueueTheClientLeftRegistered()
    {
        _channelSubscriber.SubscribeException = new RedisTimeoutException(CommandFlags.None, "subscribe timed out", CommandStatus.WaitingInBacklog);
        var channel = CreateChannel();

        await Assert.ThrowsAsync<RedisTimeoutException>(() => channel.CreateResponseWaiter<OperationResult>("corr-orphan"));

        var removed = Assert.Single(_channelSubscriber.UnsubscribeAllCalls);
        Assert.EndsWith("corr-orphan", removed, StringComparison.Ordinal);
        Assert.Equal(0, _channelSubscriber.UnsubscribeCount);
    }

    /// <summary>
    /// Fixpoint round 2 (GS4#2): the channel-wide unsubscribe removes EVERY registration for the
    /// channel, so it must not run while a sibling waiter on the same correlation id still holds it
    /// — that would silently cut the sibling off. The failed waiter leaves the orphaned queue to the
    /// last holder, whose release removes it. Pre-fix: the orphan outlives the sibling too.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_SubscribeFailureBesideALiveSibling_LeavesTheOrphanToTheLastHolder()
    {
        var channel = CreateChannel();
        var sibling = await channel.CreateResponseWaiter<OperationResult>("corr-shared");

        _channelSubscriber.SubscribeException = new RedisTimeoutException(CommandFlags.None, "subscribe timed out", CommandStatus.WaitingInBacklog);
        await Assert.ThrowsAsync<RedisTimeoutException>(() => channel.CreateResponseWaiter<OperationResult>("corr-shared"));
        _channelSubscriber.SubscribeException = null;

        Assert.Empty(_channelSubscriber.UnsubscribeAllCalls); // the sibling is still served

        await sibling.DisposeAsync();

        var removed = Assert.Single(_channelSubscriber.UnsubscribeAllCalls);
        Assert.EndsWith("corr-shared", removed, StringComparison.Ordinal);
    }

    /// <summary>
    /// Fixpoint round 2 (GS4#2), against the real client: a SUBSCRIBE that fails (a closed local
    /// port, fail-fast backlog) leaves NO subscription registered in the multiplexer once the create
    /// has failed. Pre-fix: one subscription stays registered — re-subscribed on every reconnect.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_SubscribeFailureOnARealMultiplexer_LeavesNoSubscriptionRegistered()
    {
        int closedPort;
        using (var probe = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0))
        {
            probe.Start();
            closedPort = ((IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop();
        }

        var configuration = new ConfigurationOptions
        {
            AbortOnConnectFail = false,
            ConnectTimeout = 200,
            AsyncTimeout = 500,
            SyncTimeout = 500,
            ConnectRetry = 0,
            BacklogPolicy = BacklogPolicy.FailFast
        };
        configuration.EndPoints.Add(IPAddress.Loopback, closedPort);
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(configuration);
        var subscriptionsCount = typeof(ConnectionMultiplexer).GetMethod("GetSubscriptionsCount", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(subscriptionsCount);
        var channel = new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            multiplexer,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance);

        await Assert.ThrowsAnyAsync<RedisException>(() => channel.CreateResponseWaiter<OperationResult>("corr-real-orphan").WaitAsync(TimeSpan.FromSeconds(30)));

        Assert.Equal(0, (int)subscriptionsCount.Invoke(multiplexer, null)!);
        await channel.DisposeAsync();
    }

    /// <summary>
    /// Fixpoint round 2 (S2#13). The subscribe-failure path logged BEFORE cleaning up; a logging
    /// provider that throws (Microsoft.Extensions.Logging rethrows provider failures) skipped the
    /// cleanup, leaving the SUBSCRIBE and the executor registration behind with no timer — a
    /// zombie that publish and NUMSUB count as a live waiter — and replaced the registration
    /// failure with the logger's. Cleanup now runs first and the log is guarded. Pre-fix: the
    /// logger's exception escapes and nothing is unsubscribed.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_RegistrationFailure_WithAThrowingLogger_StillCleansUp_AndThrowsTheRealFailure()
    {
        var failure = new InvalidOperationException("recovery save failed");
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(failure);
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to subscribe" };
        var channel = CreateChannel(new RedisAsyncResponseOptions(), logger);

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => channel.CreateResponseWaiter<OperationResult>("corr-zombie"));

        Assert.Same(failure, thrown);
        Assert.Equal(1, _channelSubscriber.UnsubscribeCount);
        Assert.False(HasExecutorRegistration(GetExecutorRegistry(channel), _channelSubscriber.SubscribedChannel.ToString()!));
        _store.Verify(s => s.TryDeleteAsync("corr-zombie", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    /// <summary>
    /// Round 5 (R5-08): the registration-failure catch evaluated <c>ex.Message</c> as an argument
    /// BEFORE the cleanup, so an exception whose Message getter throws skipped the cleanup.
    /// Pre-fix: the getter's exception escapes and nothing is unsubscribed.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_RegistrationFailure_WithAThrowingMessageGetter_StillCleansUp()
    {
        var failure = new ThrowingMessageFailure();
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel(new RedisAsyncResponseOptions(), new RecordingThrowingLogger<RedisAsyncResponseChannel>());

        // Caught by hand: the xunit throw helpers read Exception.Message themselves.
        Exception? thrown = null;
        try
        {
            await channel.CreateResponseWaiter<OperationResult>("corr-msg-getter");
        }
        catch (Exception ex)
        {
            thrown = ex;
        }

        Assert.Same(failure, thrown);
        Assert.Equal(1, _channelSubscriber.UnsubscribeCount);
        Assert.False(HasExecutorRegistration(GetExecutorRegistry(channel), _channelSubscriber.SubscribedChannel.ToString()!));
    }

    /// <summary>
    /// Round 5 (R5-10): the per-node NUMSUB read documents "never faults" but logged through an
    /// unguarded logger, so a throwing provider turned the -1 "unknown" answer into an exception.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_WhenTheNodeFailsAndTheLoggerThrows_StillReturnsUnknown()
    {
        var multiplexer = new Mock<IConnectionMultiplexer>();
        multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(new Mock<ISubscriber>().Object);
        var endPoint = new Mock<EndPoint>().Object;
        multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([endPoint]);
        var server = new Mock<IServer>();
        server.SetupGet(s => s.IsConnected).Returns(true);
        server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(new InvalidOperationException("Redis command failed"));
        multiplexer.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(server.Object);
        var channel = new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            multiplexer.Object,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to read subscriber count" });

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    private sealed class ThrowingMessageFailure : Exception
    {
        public override string Message => throw new InvalidOperationException("message getter");
    }

    /// <summary>
    /// Fixpoint round 2 (S2#13): the settled-waiter warning was unguarded — a throwing logging
    /// provider turned a delivered response into a create failure after all. Pre-fix: the create
    /// throws the logger's exception.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_SaveFailureAfterTerminalSettledTheWait_WithAThrowingLogger_StillReturnsTheWaiter()
    {
        var saveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cleanupDeleteIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                saveStarted.TrySetResult();
                await cleanupDeleteIssued.Task;
                throw new InvalidOperationException("recovery save failed");
            });
        _store
            .Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true)
            .Callback(() => cleanupDeleteIssued.TrySetResult());
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Registration step failed" };
        var channel = CreateChannel(new RedisAsyncResponseOptions(), logger);

        var waiterTask = channel.CreateResponseWaiter<OperationResult>("corr-save-fail-log");
        await saveStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await _channelSubscriber.Handler!(
            _channelSubscriber.SubscribedChannel,
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"settled"},"ExceptionMessage":null,"ExceptionStackTrace":null}""");

        await using var waiter = await waiterTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("settled", (await waiter.ResponseTask).Message);
    }

    /// <summary>
    /// Fixpoint round 2 (S2#2). The create path's "already settled" filter is evaluated when the
    /// catch is chosen — BEFORE the second catch's drain. A delivery still inside the executor at
    /// that moment (mid Until predicate) settles the wait during the drain, and the unconditional
    /// rethrow then discarded a response the publisher was told was delivered. The wait is now
    /// re-checked after the drain. Deterministic: the save fails while the predicate is parked, and
    /// the predicate is released only once the failure path has begun (its activity carries the
    /// subscribe failure). Pre-fix: the create throws the save failure.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_SaveFailsWhileADeliveryIsInsideItsPredicate_ReturnsTheWaiterThatDeliverySettled()
    {
        var waitActivities = new System.Collections.Concurrent.ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == AsyncResponseDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = activity =>
            {
                if (activity.OperationName == "asyncresponse.wait")
                    waitActivities.Enqueue(activity);
            }
        };
        ActivitySource.AddActivityListener(listener);

        var saveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failSave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _store
            .Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                saveStarted.TrySetResult();
                await failSave.Task;
                throw new InvalidOperationException("recovery save failed");
            });
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var channel = CreateChannel();

        var waiterTask = channel.CreateResponseWaiter<OperationResult>(
            "corr-s2-2",
            completionPredicate: async _ =>
            {
                insidePredicate.TrySetResult();
                await releasePredicate.Task;
                return true;
            });
        await saveStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await _channelSubscriber.Handler!(
            _channelSubscriber.SubscribedChannel,
            """{"SchemaVersion":1,"Success":true,"Payload":{"Status":2,"Message":"in flight"},"ExceptionMessage":null,"ExceptionStackTrace":null}""");
        await insidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(5));

        failSave.TrySetResult();
        await Eventually(() => waitActivities.Any(activity =>
            activity.GetTagItem("asyncresponse.correlation_id") as string == "corr-s2-2"
            && activity.GetTagItem("error.type") as string == "subscribe_failure"));
        releasePredicate.TrySetResult();

        await using var waiter = await waiterTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("in flight", (await waiter.ResponseTask).Message);
    }

    [Fact]
    public async Task CountActiveSubscribersAsync_UsesMaximumConnectedEndpointCount()
    {
        var endpointA = new DnsEndPoint("redis-a", 6379);
        var endpointB = new DnsEndPoint("redis-b", 6379);
        var endpointC = new DnsEndPoint("redis-c", 6379);
        var serverA = new Mock<IServer>();
        var serverB = new Mock<IServer>();
        var serverC = new Mock<IServer>();
        serverA.SetupGet(s => s.IsConnected).Returns(true);
        serverB.SetupGet(s => s.IsConnected).Returns(false);
        serverC.SetupGet(s => s.IsConnected).Returns(true);
        serverA
            .Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(3);
        serverC
            .Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(new InvalidOperationException("node unavailable"));

        _multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([endpointA, endpointB, endpointC]);
        _multiplexer.Setup(m => m.GetServer(endpointA, It.IsAny<object?>())).Returns(serverA.Object);
        _multiplexer.Setup(m => m.GetServer(endpointB, It.IsAny<object?>())).Returns(serverB.Object);
        _multiplexer.Setup(m => m.GetServer(endpointC, It.IsAny<object?>())).Returns(serverC.Object);
        var channel = CreateChannel();

        Assert.Equal(0, await channel.CountActiveSubscribersAsync(" "));
        Assert.Equal(3, await channel.CountActiveSubscribersAsync("corr-a"));
    }

    [Fact]
    public async Task Publishers_WithBlankCorrelationId_AreNoops()
    {
        var channel = CreateChannel();
        var rawPublisher = (IRawAsyncResponsePublisher)channel;

        await channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, " ");
        await rawPublisher.SetRawResponseJson("""{"Status":2}""", " ");
        await channel.SetException(new InvalidOperationException("missing correlation"), " ");

        _subscriber.Verify(s => s.PublishAsync(
            It.IsAny<RedisChannel>(),
            It.IsAny<RedisValue>(),
            It.IsAny<CommandFlags>()), Times.Never);
    }

    [Fact]
    public async Task Publishers_LogSuccessfulPublishWhenSubscribersArePresent()
    {
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, new TestLogger<RedisAsyncResponseChannel>());
        var rawPublisher = (IRawAsyncResponsePublisher)channel;
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(1);

        await channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr-a");
        await rawPublisher.SetRawResponseJson("""{"Status":2}""", "corr-a");
        await channel.SetException(new InvalidOperationException("remote failure"), "corr-a");

        _subscriber.Verify(s => s.PublishAsync(
            It.IsAny<RedisChannel>(),
            It.IsAny<RedisValue>(),
            It.IsAny<CommandFlags>()), Times.Exactly(3));
    }

    [Fact]
    public async Task SetResponse_WhenPublishFails_Propagates()
    {
        var failure = new InvalidOperationException("publish failed");
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr-a"));

        Assert.Same(failure, ex);
    }

    [Fact]
    public async Task SetRawResponseJson_WhenPublishFails_Propagates()
    {
        var failure = new InvalidOperationException("publish failed");
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel();
        var rawPublisher = (IRawAsyncResponsePublisher)channel;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            rawPublisher.SetRawResponseJson("""{"Status":2}""", "corr-a"));

        Assert.Same(failure, ex);
    }

    /// <summary>
    /// Round 6 (R6-08): the publish-failure catches logged unguarded before <c>throw;</c>, so a
    /// throwing Error provider replaced the real publish exception with its own.
    /// </summary>
    [Fact]
    public async Task SetRawResponseJson_WhenPublishFailsAndTheLoggerThrows_StillThrowsTheRealFailure()
    {
        var failure = new InvalidOperationException("publish failed");
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel(new RedisAsyncResponseOptions(), new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to publish" });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", "corr-a"));

        Assert.Same(failure, ex);
    }

    [Fact]
    public async Task SetException_WhenPublishFailsAndTheLoggerThrows_StillThrowsTheRealFailure()
    {
        var failure = new InvalidOperationException("publish failed");
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel(new RedisAsyncResponseOptions(), new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to publish" });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.SetException(new InvalidOperationException("remote failure"), "corr-a"));

        Assert.Same(failure, ex);
    }

    [Fact]
    public async Task SetResponse_WhenPublishFailsAndTheLoggerThrows_StillThrowsTheRealFailure()
    {
        var failure = new InvalidOperationException("publish failed");
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel(new RedisAsyncResponseOptions(), new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to publish" });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.SetResponse(new OperationResult(), "corr-a"));

        Assert.Same(failure, ex);
    }

    /// <summary>
    /// Round 6 (R6-09): the "Waiting for response" Debug line was unguarded, so a throwing
    /// provider made every CreateResponseWaiter throw the logger's exception.
    /// </summary>
    [Fact]
    public async Task CreateResponseWaiter_WithAThrowingLoggerOnTheWaitingLine_StillCreatesTheWaiter()
    {
        var channel = CreateChannel(new RedisAsyncResponseOptions(), new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Waiting for response" });

        var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-waiting-log");

        Assert.NotNull(waiter);
        await waiter.DisposeAsync();
    }

    [Fact]
    public async Task SetException_WhenPublishFails_Propagates()
    {
        var failure = new InvalidOperationException("publish failed");
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(failure);
        var channel = CreateChannel();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.SetException(new InvalidOperationException("remote failure"), "corr-a"));

        Assert.Same(failure, ex);
    }

    [Fact]
    public async Task CreateResponseWaiter_RegistersExecutorChannelBeforeSubscribing()
    {
        // The subscriber can start delivering before SubscribeAsync returns, and on a correlation
        // id reused within the registry's tombstone lifetime those deliveries are silently dropped
        // for an unregistered channel — so the registration must already be visible when the
        // subscribe call begins.
        var channel = CreateChannel();
        var registry = GetExecutorRegistry(channel);
        bool? registeredAtSubscribeTime = null;
        _channelSubscriber.OnSubscribe = subscribed =>
            registeredAtSubscribeTime = HasExecutorRegistration(registry, subscribed.ToString()!);

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-order",
            timeout: TimeSpan.FromSeconds(5));

        Assert.True(registeredAtSubscribeTime);
    }

    [Fact]
    public async Task RedisWaiter_CleanupStillUnsubscribesAndRetires_WhenRecoveryDeleteThrows()
    {
        _store
            .Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("recovery store down"));
        var channel = CreateChannel();

        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-store-down",
            timeout: TimeSpan.FromSeconds(5));
        await waiter.DisposeAsync();

        // A failed recovery-state delete is a network fault; it must not skip the local teardown:
        // the pub/sub subscription is still disposed and the executor channel retired.
        Assert.Equal(1, _channelSubscriber.UnsubscribeCount);
        var registry = GetExecutorRegistry(channel);
        Assert.False(HasExecutorRegistration(registry, _channelSubscriber.SubscribedChannel.ToString()!));
    }

    [Fact]
    public async Task RedisWaiter_CleanupStillReleasesPubSub_WhenRecoveryDeleteThrowsAndLoggerAlsoThrows()
    {
        // Regression: the recovery-delete catch logged the store failure unguarded. A throwing
        // logger provider escaped that inner catch and skipped the pub/sub release right below it
        // (the comment there says a store failure must never skip that release) — the SUBSCRIBE
        // then outlived the waiter.
        _store
            .Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("recovery store down"));
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to delete recovery state" };
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger);

        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-store-down-throwing-logger",
            timeout: TimeSpan.FromSeconds(5));
        await waiter.DisposeAsync();

        Assert.Equal(1, _channelSubscriber.UnsubscribeCount);
        var registry = GetExecutorRegistry(channel);
        Assert.False(HasExecutorRegistration(registry, _channelSubscriber.SubscribedChannel.ToString()!));
    }

    /// <summary>
    /// Regression (round 33): the channel implemented no <see cref="IAsyncDisposable"/> at all, so
    /// container disposal at host shutdown had nothing to join — an executor retirement scheduled
    /// off a subscription's cleanup was a discarded <c>Task.Run</c> that died with the process.
    /// Pre-fix: the channel was not assignable to <see cref="IAsyncDisposable"/>.
    /// </summary>
    [Fact]
    public void Channel_IsAsyncDisposable_SoHostShutdownJoinsExecutorRetirements()
        => Assert.IsAssignableFrom<IAsyncDisposable>(CreateChannel());

    /// <summary>
    /// Regression (round 33): the executor retirement scheduled from a subscription's cleanup was
    /// a discarded <c>Task.Run(RemoveAsync)</c> and nothing at host shutdown waited for it — a
    /// retirement still draining a user completion predicate was killed mid-flight with the
    /// predicate's side effects half-applied, and no record of it. Retirements are now tracked and
    /// the channel's <c>DisposeAsync</c> joins them: it must NOT return while a retirement is still
    /// inside the predicate, and must return once that predicate has finished. The terminal
    /// message's cleanup schedules the retirement; a second message, admitted while the first was
    /// still in its predicate, runs on the retiring executor and is what the retirement's drain is
    /// parked on. Pre-fix: the cast to <see cref="IAsyncDisposable"/> failed (there was nothing to
    /// join).
    /// </summary>
    [Fact]
    public async Task DisposeAsync_JoinsAnExecutorRetirementStillDrainingACompletionPredicate()
    {
        var channel = CreateChannel();
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondFinished = 0;
        var calls = 0;
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-retire",
            async _ =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    // Terminal once released: its cleanup retires the executor.
                    firstStarted.TrySetResult();
                    await releaseFirst.Task;
                    return true;
                }

                // Runs on the RETIRING executor: the retirement's drain is parked right here.
                secondStarted.TrySetResult();
                await releaseSecond.Task;
                Volatile.Write(ref secondFinished, 1);
                return true;
            },
            timeout: TimeSpan.FromSeconds(30));
        var payload = new OperationResult { Status = OperationStatus.Completed, Message = "done" };

        await PublishSuccess(payload);
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        // Admitted behind the first while it is still inside its predicate, so it can only run
        // after the terminal cleanup has scheduled the retirement — on the executor being retired.
        await PublishSuccess(payload);
        releaseFirst.TrySetResult();
        await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("done", (await waiter.ResponseTask).Message);

        // Through object: the pre-fix channel implemented no IAsyncDisposable to cast to.
        var disposal = ((IAsyncDisposable)(object)channel).DisposeAsync().AsTask();
        await Task.Delay(200);
        Assert.False(
            disposal.IsCompleted,
            "DisposeAsync returned while an executor retirement was still draining a completion predicate");
        Assert.Equal(0, Volatile.Read(ref secondFinished));

        releaseSecond.TrySetResult();
        await disposal.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(1, Volatile.Read(ref secondFinished));
    }

    [Fact]
    public async Task FanOutSibling_CleanupWhileSurvivorHoldsTheSharedExecutor_DoesNotFaultTheSurvivorAsOverloaded()
    {
        // Two waiters on one correlation id share one serial executor (it is keyed by channel, not
        // by waiter). Pre-fix the first waiter's cleanup retired it unconditionally; while the
        // retirement drained the SURVIVOR's in-flight predicate, the survivor's next message found
        // the executor retiring, TryEnqueue reported Full, and the survivor was faulted as
        // overloaded (indeterminate) with nothing overloaded at all — its response discarded.
        var channel = CreateChannel();
        var survivorInsidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSurvivor = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var first = await channel.CreateResponseWaiter<OperationResult>("corr-fanout", timeout: TimeSpan.FromSeconds(30));
        await using var survivor = await channel.CreateResponseWaiter<OperationResult>(
            "corr-fanout",
            completionPredicate: async payload =>
            {
                if (payload.Message != "first")
                    return true;

                survivorInsidePredicate.TrySetResult();
                await releaseSurvivor.Task;
                return false;
            },
            timeout: TimeSpan.FromSeconds(30));
        Assert.Equal(2, _channelSubscriber.Handlers.Count);

        // Redis pub/sub hands the message to both subscriptions; the first waiter completes, the
        // survivor's predicate then holds the shared executor.
        var firstMessage = Envelope(new OperationResult { Status = OperationStatus.Completed, Message = "first" });
        await _channelSubscriber.Handlers[0](_channelSubscriber.SubscribedChannel, firstMessage);
        await _channelSubscriber.Handlers[1](_channelSubscriber.SubscribedChannel, firstMessage);
        Assert.Equal("first", (await first.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5))).Message);
        await survivorInsidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Joins the first waiter's latched cleanup, which schedules its executor retirement.
        await first.DisposeAsync();
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (PendingRetirements(channel) > 0 && !AnyExecutorRetiring(GetExecutorRegistry(channel)) && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        await _channelSubscriber.Handlers[1](
            _channelSubscriber.SubscribedChannel,
            Envelope(new OperationResult { Status = OperationStatus.Completed, Message = "second" }));
        releaseSurvivor.TrySetResult();

        var result = await survivor.ResponseTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("second", result.Message);
    }

    [Fact]
    public async Task RecoveryRoutedPublish_WhileAWaiterHoldsTheExecutor_DoesNotFaultThatWaiterAsOverloaded()
    {
        // Pre-commit review of fixpoint round 1: the per-waiter cleanups retire the shared
        // executor only once nothing is registered on the channel, but the retirement after a
        // recovery-routed publish still ran unconditionally. A waiter that re-attached in that
        // window (the resumed flow waits for the same id again) had its executor marked retiring
        // while its predicate held it; its next message read as a full queue and it was faulted as
        // overloaded (indeterminate), its response discarded.
        var channel = CreateProbeChannel(ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0));
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        IAsyncResponseWaiter<OperationResult>? reattached = null;
        _resumedFlow.Setup(flow => flow.OnResume(It.IsAny<object>())).Returns(async () =>
        {
            reattached = await channel.CreateResponseWaiter<OperationResult>(
                "corr-reattached",
                completionPredicate: async payload =>
                {
                    if (payload.Message != "first")
                        return true;

                    insidePredicate.TrySetResult();
                    await releasePredicate.Task;
                    return false;
                },
                timeout: TimeSpan.FromSeconds(30));
            await _channelSubscriber.Handler!(_channelSubscriber.SubscribedChannel, Envelope(new OperationResult { Status = OperationStatus.Running, Message = "first" }));
        });
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(0L);
        _store
            .Setup(s => s.GetAllAsync("corr-reattached", It.IsAny<CancellationToken>()))
            .ReturnsAsync([new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = "corr-reattached",
                PayloadTypeFullName = typeof(OperationResult).FullName,
                ResumeCallback = new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
                    MethodName = nameof(IRecoverySpy.OnResume),
                    Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
                }
            }]);

        // A publish that reached no subscriber routes to recovery, then retires the executor.
        var publish = channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "lost" }, "corr-reattached");
        await insidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var registry = GetExecutorRegistry(channel);
        var deadline = DateTime.UtcNow.AddSeconds(10); // hang guard only: one of the two always happens
        while (!publish.IsCompleted && !AnyExecutorRetiring(registry) && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        await _channelSubscriber.Handler!(_channelSubscriber.SubscribedChannel, Envelope(new OperationResult { Status = OperationStatus.Completed, Message = "second" }));
        releasePredicate.TrySetResult();

        await using var waiter = reattached!;
        var result = await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("second", result.Message);
        await publish.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task OnOverloaded_WhenTheOverloadLogThrows_StillTearsDownTheSubscription()
    {
        // Regression: the overload path faulted the task, then logged/tagged/recorded the overload
        // BEFORE calling CleanupOnceAsync — a throwing logger or metrics listener skipped that
        // teardown, so the subscription, executor registration and recovery row stayed until the
        // caller disposed, and that dispose would then park on the still-full executor for a whole
        // DisposalDrainTimeout.
        var logger = new RecordingThrowingLogger<RedisAsyncResponseChannel> { ThrowOnMessageContaining = "is overloaded" };
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(30),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5)
        }, logger);

        var wedged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-overload-throwing-logger",
            completionPredicate: async _ =>
            {
                started.TrySetResult();
                await wedged.Task;
                return true;
            },
            timeout: TimeSpan.FromSeconds(30));

        // Admitted onto the executor and starts running the wedged predicate.
        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "running" });
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Fill the remainder of the bounded queue directly so the next delivery finds it full,
        // without needing to run 1024 real predicates.
        var registry = (SerialExecutorRegistry)GetExecutorRegistry(channel);
        var channelName = _channelSubscriber.SubscribedChannel.ToString()!;
        for (var i = 0; i < ChannelSerialExecutorCapacity; i++)
        {
            var outcome = registry.TryEnqueue(channelName, () => Task.CompletedTask);
            Assert.Equal(SerialExecutorRegistry.TryEnqueueOutcome.Accepted, outcome);
        }

        // The next delivery finds the queue full: faults the wait as indeterminate (overloaded)
        // and, despite the throwing logger, must still unsubscribe below.
        await PublishSuccess(new OperationResult { Status = OperationStatus.Completed, Message = "overflow" });

        var ex = await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(
            () => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("corr-overload-throwing-logger", ex.Message);

        await Eventually(() => _channelSubscriber.UnsubscribeCount == 1);

        wedged.TrySetResult();
    }

    private const int ChannelSerialExecutorCapacity = 1024;

    private static string Envelope(OperationResult payload)
        => JsonSerializer.Serialize(
            new AsyncResponseEnvelope<OperationResult> { Success = true, Payload = payload },
            AsyncResponseEnvelopeOptions<OperationResult>.Instance);

    private static int PendingRetirements(RedisAsyncResponseChannel channel)
        => ((System.Collections.ICollection)typeof(RedisAsyncResponseChannel)
            .GetField("_pendingRetirements", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(channel)!).Count;

    private static bool AnyExecutorRetiring(object registry)
    {
        var registryType = registry.GetType();
        var gate = registryType.GetField("_gate", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(registry)!;
        var executors = (System.Collections.IDictionary)registryType
            .GetField("_executors", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(registry)!;
        lock (gate)
        {
            foreach (var entry in executors.Values)
            {
                if ((bool)entry!.GetType().GetProperty("Retiring")!.GetValue(entry)!)
                    return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Pending (accepted-but-not-yet-running) work items on the named channel's executor. Used to
    /// observe deterministically that a drain marker was actually admitted behind an in-flight
    /// item, rather than merely that a timer fired.
    /// </summary>
    private static int PendingWorkItems(object registry, string channelName)
    {
        var registryType = registry.GetType();
        var gate = registryType.GetField("_gate", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(registry)!;
        var executors = (System.Collections.IDictionary)registryType
            .GetField("_executors", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(registry)!;
        lock (gate)
        {
            if (!executors.Contains(channelName))
                return 0;

            var entry = executors[channelName]!;
            var executor = entry.GetType().GetProperty("Executor")!.GetValue(entry)!;
            return (int)executor.GetType()
                .GetProperty("PendingCount", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(executor)!;
        }
    }

    private static object GetExecutorRegistry(RedisAsyncResponseChannel channel)
        => typeof(RedisAsyncResponseChannel)
            .GetField("_executors", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(channel)!;

    private static bool HasExecutorRegistration(object registry, string channelName)
    {
        var registryType = registry.GetType();
        var gate = registryType.GetField("_gate", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(registry)!;
        var registrations = (Dictionary<string, int>)registryType
            .GetField("_registrations", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(registry)!;
        lock (gate)
            return registrations.ContainsKey(channelName);
    }

    [Fact]
    public async Task RedisWaiter_DisposeAsyncRunsCleanup()
    {
        var channel = CreateChannel();

        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-dispose",
            timeout: TimeSpan.FromSeconds(5));

        await waiter.DisposeAsync();

        await Eventually(() => _channelSubscriber.UnsubscribeCount == 1);
        _store.Verify(s => s.TryDeleteAsync("corr-dispose", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task SetException_CapsRemoteStackTrace_OnPublish()
    {
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5),
            MaxRemoteStackTraceLength = 16
        });
        RedisValue publishedValue = default;
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .Callback<RedisChannel, RedisValue, CommandFlags>((_, value, _) => publishedValue = value)
            .ReturnsAsync(1);

        await channel.SetException(MakeThrownException(), "corr-a");

        using var document = JsonDocument.Parse(publishedValue.ToString());
        var stackTrace = document.RootElement.GetProperty("ExceptionStackTrace").GetString();
        Assert.NotNull(stackTrace);
        Assert.Contains("truncated", stackTrace);
        Assert.True(stackTrace!.Length < 80, $"stack trace was not capped: length {stackTrace.Length}");
    }

    [Fact]
    public async Task SetException_OmitsRemoteStackTrace_WhenDisabled()
    {
        var channel = CreateChannel(new RedisAsyncResponseOptions
        {
            DefaultTimeout = TimeSpan.FromSeconds(5),
            RecoveryStateExpiry = TimeSpan.FromMinutes(5),
            IncludeRemoteStackTrace = false
        });
        RedisValue publishedValue = default;
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .Callback<RedisChannel, RedisValue, CommandFlags>((_, value, _) => publishedValue = value)
            .ReturnsAsync(1);

        await channel.SetException(MakeThrownException(), "corr-a");

        using var document = JsonDocument.Parse(publishedValue.ToString());
        var hasStackTrace = document.RootElement.TryGetProperty("ExceptionStackTrace", out var element)
            && element.ValueKind != JsonValueKind.Null;
        Assert.False(hasStackTrace);
    }

    private static Exception MakeThrownException()
    {
        try
        {
            throw new InvalidOperationException("boom with a real stack trace attached");
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private RedisAsyncResponseChannel CreateChannel() => CreateChannel(new RedisAsyncResponseOptions
    {
        DefaultTimeout = TimeSpan.FromSeconds(5),
        RecoveryStateExpiry = TimeSpan.FromMinutes(5)
    });

    private RedisAsyncResponseChannel CreateChannel(
        RedisAsyncResponseOptions options,
        ILogger<RedisAsyncResponseChannel>? logger = null,
        TimeProvider? timeProvider = null) => new(
        _services.GetRequiredService<IServiceScopeFactory>(),
        _multiplexer.Object,
        _store.Object,
        Options.Create(options),
        new AsyncResponseContextPropagation([]),
        logger ?? NullLogger<RedisAsyncResponseChannel>.Instance,
        _channelSubscriber,
        timeProvider);

    [Fact]
    public async Task CreateResponseWaiter_UnsupportedEnvelopeSchema_FaultsWaiter()
    {
        var channel = CreateChannel();
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "corr-schema",
            timeout: TimeSpan.FromSeconds(5));

        await PublishEnvelope(new AsyncResponseEnvelope<OperationResult>
        {
            SchemaVersion = AsyncResponseEnvelopeSchema.Current + 1,
            Success = true,
            Payload = new OperationResult { Status = OperationStatus.Completed }
        });

        var ex = await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask);
        Assert.IsType<InvalidOperationException>(ex);
    }

    private Task PublishSuccess(OperationResult payload)
        => PublishEnvelope(new AsyncResponseEnvelope<OperationResult>
        {
            Success = true,
            Payload = payload
        });

    private Task PublishEnvelope(AsyncResponseEnvelope<OperationResult> envelope)
    {
        var json = JsonSerializer.Serialize(envelope, AsyncResponseEnvelopeOptions<OperationResult>.Instance);
        return _channelSubscriber.Handler!.Invoke(_channelSubscriber.SubscribedChannel, json);
    }

    private async Task DuplicateFaultAsync(
        RedisAsyncResponseChannel channel,
        string correlationId,
        RedisValue message,
        Type exceptionType)
    {
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(correlationId);
        var handler = _channelSubscriber.Handler!;
        var subscribed = _channelSubscriber.SubscribedChannel;
        await handler(subscribed, message);
        await handler(subscribed, message);

        var exception = await Assert.ThrowsAnyAsync<Exception>(() =>
            waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.True(exceptionType.IsAssignableFrom(exception.GetType()));
    }

    private static async Task Eventually(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        while (!condition())
        {
            await Task.Delay(10, timeout.Token);
        }
    }

    [Fact]
    public void ServiceCollectionExtensions_ThrowsWhenNoConnectionStringOrMultiplexer()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsyncResponse().WithRedisChannel();

        var provider = services.BuildServiceProvider();
        Assert.Throws<InvalidOperationException>(() => provider.GetRequiredService<RedisAsyncResponseChannel>());
    }

    [Fact]
    public async Task CreateResponseWaiter_SynchronousCompletion_HandlesDisposedCts()
    {
        var channelName = "corr-sync";
        var validEnvelope = new AsyncResponseEnvelope<OperationResult>
        {
            Success = true,
            Payload = new OperationResult { Status = OperationStatus.Completed }
        };
        var json = JsonSerializer.Serialize(validEnvelope, AsyncResponseEnvelopeOptions<OperationResult>.Instance);

        // Deliver the terminal message during SubscribeAsync itself, so cleanup can dispose the
        // timeout CTS before CreateResponseWaiterCore reaches CancelAfter.
        _channelSubscriber.InvokeOnSubscribe = json;
        var channel = CreateChannel(new RedisAsyncResponseOptions(), new TestLogger<RedisAsyncResponseChannel>());

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(channelName);
        var result = await waiter.ResponseTask;
        Assert.Equal(OperationStatus.Completed, result.Status);
    }

    [Fact]
    public async Task CountActiveSubscribersAsync_HandlesServerException()
    {
        var mockSubscriber = new Mock<ISubscriber>();
        var multiplexer = new Mock<IConnectionMultiplexer>();
        multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(mockSubscriber.Object);

        var endPoint = new Mock<EndPoint>().Object;
        multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([endPoint]);

        var server = new Mock<IServer>();
        server.SetupGet(s => s.IsConnected).Returns(true);
        server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(new InvalidOperationException("Redis command failed"));

        multiplexer.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(server.Object);

        var channel = new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            multiplexer.Object,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            new TestLogger<RedisAsyncResponseChannel>());

        // Nothing could be probed: negative = "unknown" (the watchdog's could-not-probe
        // contract), never 0 — 0 would assert there is definitively no live waiter.
        var count = await channel.CountActiveSubscribersAsync("corr");
        Assert.Equal(-1, count);
    }

    /// <summary>
    /// PUBSUB NUMSUB is node-local and the response channels are key-routed, so the subscription
    /// lives on ONE node. A zero collected while that node was unreachable is the absence of a
    /// waiter on the nodes that answered, not proof there is none.
    /// </summary>
    [Theory]
    // Cluster: the slot owner is unreachable, a sibling primary answers its own node-local zero,
    // and no node table says otherwise: unknown. Read as 0, it consumed a live waiter's recovery
    // registration.
    [InlineData(true, false, false, 0L, -1L)]
    // Outside a cluster the unreachable "primary" is the old one of a failover, which the
    // multiplexer keeps listing (disconnected) until it rejoins: the promoted primary's zero is
    // the whole answer, as it is for the recovery scan (no failover grace: this process never saw
    // the node connected). Read as unknown, every lost-subscriber publish threw until the old
    // primary came back or the process restarted.
    [InlineData(false, false, false, 0L, 0L)]
    // Every primary answered: a zero is now the whole answer.
    [InlineData(true, true, false, 0L, 0L)]
    // A replica holds no key-routed subscription, so its absence decides nothing.
    [InlineData(true, false, true, 0L, 0L)]
    // A positive count is proof of a live waiter wherever it was read.
    [InlineData(true, false, false, 3L, 3L)]
    public async Task CountActiveSubscribersAsync_ReportsZeroOnlyWhenEveryPrimaryAnswered(
        bool cluster,
        bool unreachableIsConnected,
        bool unreachableIsReplica,
        long reachableCount,
        long expected)
    {
        var mockSubscriber = new Mock<ISubscriber>();
        var multiplexer = new Mock<IConnectionMultiplexer>();
        multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(mockSubscriber.Object);

        var ownerEndPoint = new Mock<EndPoint>().Object;
        var siblingEndPoint = new Mock<EndPoint>().Object;
        multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([ownerEndPoint, siblingEndPoint]);

        var serverType = cluster ? ServerType.Cluster : ServerType.Standalone;
        var owner = new Mock<IServer>();
        owner.SetupGet(s => s.IsConnected).Returns(unreachableIsConnected);
        owner.SetupGet(s => s.IsReplica).Returns(unreachableIsReplica);
        owner.SetupGet(s => s.ServerType).Returns(serverType);
        owner.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(0L);
        multiplexer.Setup(m => m.GetServer(ownerEndPoint, It.IsAny<object?>())).Returns(owner.Object);

        var sibling = new Mock<IServer>();
        sibling.SetupGet(s => s.IsConnected).Returns(true);
        sibling.SetupGet(s => s.ServerType).Returns(serverType);
        sibling.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(reachableCount);
        multiplexer.Setup(m => m.GetServer(siblingEndPoint, It.IsAny<object?>())).Returns(sibling.Object);

        var channel = new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            multiplexer.Object,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            new TestLogger<RedisAsyncResponseChannel>());

        Assert.Equal(expected, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// A primary that answers with a failure is no more probed than one that never answered:
    /// the exception arm must not leave a zero looking conclusive either.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_PrimaryThatThrows_MakesAZeroUnknown()
    {
        var mockSubscriber = new Mock<ISubscriber>();
        var multiplexer = new Mock<IConnectionMultiplexer>();
        multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(mockSubscriber.Object);

        var faultingEndPoint = new Mock<EndPoint>().Object;
        var siblingEndPoint = new Mock<EndPoint>().Object;
        multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([faultingEndPoint, siblingEndPoint]);

        var faulting = new Mock<IServer>();
        faulting.SetupGet(s => s.IsConnected).Returns(true);
        faulting.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(new RedisTimeoutException(CommandFlags.None, "probe timed out", CommandStatus.WaitingInBacklog));
        multiplexer.Setup(m => m.GetServer(faultingEndPoint, It.IsAny<object?>())).Returns(faulting.Object);

        var sibling = new Mock<IServer>();
        sibling.SetupGet(s => s.IsConnected).Returns(true);
        sibling.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(0L);
        multiplexer.Setup(m => m.GetServer(siblingEndPoint, It.IsAny<object?>())).Returns(sibling.Object);

        var channel = new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            multiplexer.Object,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            new TestLogger<RedisAsyncResponseChannel>());

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    // -----------------------------------------------------------------------------------------
    // Fixpoint r1 (S6a#1, GS4#6). The round-42 probe counted every disconnected endpoint without
    // the replica flag as a possible slot owner, while the recovery scan had long excused the
    // same nodes through the cluster's node table. A replica down since process start (never
    // handshaken, so not flagged) or a seed entry the cluster no longer lists therefore made the
    // probe answer "unknown" for every correlation id: every lost-subscriber publish threw and the
    // watchdog saw every registration as unknown, until the node came back or the process
    // restarted. The probe now applies the scan's rule: once every slot owner the table lists has
    // answered, the rest cannot hold a key-routed subscription.
    // -----------------------------------------------------------------------------------------

    private const string ProbeClusterNodeTable =
        "07c37dfeb235213a872192d90877d0cd55635b91 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-8191\n" +
        "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 10.0.0.2:6379@16379 master - 0 1426238316232 2 connected 8192-16383\n" +
        "292f8b365bb7edb5e285caf0b7e6ddc7265d2f4f 10.0.0.7:6379@16379 slave 67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 0 1426238317741 2 disconnected\n";

    [Theory]
    // A replica down since before this process started: never handshaken, so not flagged as one.
    [InlineData("10.0.0.7", ProbeClusterNodeTable, 0L)]
    // A configured seed endpoint the cluster no longer lists (decommissioned, DNS gone).
    [InlineData("10.0.0.9", ProbeClusterNodeTable, 0L)]
    // A table that cannot be read leaves the unknown endpoint unknown.
    [InlineData("10.0.0.9", null, -1L)]
    public async Task CountActiveSubscribersAsync_ClusterNodeTable_ExcusesADisconnectedNodeThatCannotOwnTheChannel(
        string disconnectedAddress,
        string? nodeTable,
        long expected)
    {
        var shardA = ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0);
        shardA.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>())).ReturnsAsync(nodeTable);
        var shardB = ProbeClusterServer("10.0.0.2", connected: true, subscribers: 0);
        shardB.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>())).ReturnsAsync(nodeTable);
        var disconnected = ProbeClusterServer(disconnectedAddress, connected: false, subscribers: 0);

        var channel = CreateProbeChannel(shardA, shardB, disconnected);

        Assert.Equal(expected, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// The table excuses nothing that owns slots: an unreachable shard keeps the zero unknown.
    /// Fixpoint round 2 (S11#3): the probe must actually reach the node table for this to pin
    /// anything. The old version probed once, inside the failover grace, and got its -1 from the
    /// grace alone — the probe's final "every owner answered" mapping could have returned 0 (the
    /// false zero that consumes a live waiter's registration) and this stayed green. The shard now
    /// went down more than the grace ago, so only the table can keep the zero unknown.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_ClusterNodeTable_AnUnreachableSlotOwnerStaysUnknown()
    {
        var shardA = ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0);
        shardA.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>())).ReturnsAsync(ProbeClusterNodeTable);
        var shardB = ProbeClusterServer("10.0.0.2", connected: true, subscribers: 0);
        var downReplica = ProbeClusterServer("10.0.0.7", connected: false, subscribers: 0);
        var clock = new VirtualTimeProvider();
        var channel = CreateProbeChannel(clock, shardA, shardB, downReplica);
        SetConnected(shardB, false);
        RaiseConnectionFailed(_multiplexer, shardB);
        await channel.CountActiveSubscribersAsync("corr");
        clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace);

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        shardA.Verify(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>()), Times.Once); // the verdict came from the table
    }

    /// <summary>
    /// The lost-subscriber publish routes the same verdict: with the never-connected replica
    /// excused, a publish that reaches nobody consumes the registration instead of throwing — at
    /// once. Carried from fixpoint round 1 (pre-commit review, pass 2): the failover grace started
    /// at the first probe that saw ANY primary-flagged endpoint down, so a replica that never
    /// connected made every process throw its lost-subscriber publishes for 90 s at its first probe
    /// — longer than most response transports' redelivery budgets, so those responses were
    /// dead-lettered. The grace now covers only an endpoint this process saw go from connected to
    /// disconnected: the failed connect attempt StackExchange.Redis reports for a node it never
    /// reached starts nothing.
    /// </summary>
    [Fact]
    public async Task SetResponse_ClusterWithANeverConnectedReplica_RoutesTheLostResponseInsteadOfThrowing()
    {
        var shardA = ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0);
        shardA.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>())).ReturnsAsync(ProbeClusterNodeTable);
        var shardB = ProbeClusterServer("10.0.0.2", connected: true, subscribers: 0);
        var neverConnectedReplica = ProbeClusterServer("10.0.0.7", connected: false, subscribers: 0);
        var channel = CreateProbeChannel(new VirtualTimeProvider(), shardA, shardB, neverConnectedReplica);
        RaiseConnectionFailed(_multiplexer, neverConnectedReplica, ConnectionFailureType.UnableToConnect);
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(0L);
        var resumedWith = new List<object>();
        _resumedFlow.Setup(flow => flow.OnResume(Capture.In(resumedWith))).Returns(Task.CompletedTask);
        var registration = new RecoveryState
        {
            RegistrationId = Guid.NewGuid(),
            CorrelationId = "corr-lost",
            PayloadTypeFullName = typeof(OperationResult).FullName,
            ResumeCallback = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
                MethodName = nameof(IRecoverySpy.OnResume),
                Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
            }
        };
        _store
            .Setup(s => s.GetAllAsync("corr-lost", It.IsAny<CancellationToken>()))
            .ReturnsAsync([registration]);

        await channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "lost" }, "corr-lost");

        Assert.Equal("lost", Assert.IsType<OperationResult>(Assert.Single(resumedWith)).Message);
        _store.Verify(s => s.TryDeleteAsync("corr-lost", registration.RegistrationId, It.IsAny<CancellationToken>()), Times.Once);
    }

    /// <summary>
    /// Pre-commit review of fixpoint round 1: a disconnected primary was excused the moment it
    /// went down. That moment IS the failover window — this process already routes to the promoted
    /// node, whose zero only means the waiter's multiplexer (another process) has not moved its
    /// subscription there yet — so the waiter's registration was consumed and its recovery
    /// callback ran while it re-subscribed a moment later: a double resume. The old node is now
    /// excused only after it has stayed down for the grace, and a reconnection starts it over.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CountActiveSubscribersAsync_JustDisconnectedPrimary_StaysUnknownUntilItHasBeenDownForTheGrace(bool cluster)
    {
        var (_, oldOwner, clock, channel) = CreateFailedOverProbeChannel(cluster);

        // The old owner goes down: from its ConnectionFailed on, the promoted node's zero proves nothing.
        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace - TimeSpan.FromSeconds(1));
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        // Only a CONTINUOUS disconnection counts: a node that came back and dropped again is a
        // fresh failover window.
        SetConnected(oldOwner, true);
        RaiseConnectionRestored(_multiplexer, oldOwner);
        // Round 65: back from a disconnection, the node's own zero stays unknown for the restored
        // grace — the waiters the same outage dropped may still be re-subscribing.
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(RedisAsyncResponseChannel.RestoredEndPointGrace);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// Carried from fixpoint round 1 (pre-commit review, pass 2): the "down since" a probe recorded
    /// was cleared only when a later probe happened to see the node connected. Probes are rare (a
    /// lost-subscriber publish, a watchdog sweep every few hours), so a blip one probe saw — the
    /// node back a moment later, no probe in between — left a days-old timestamp behind, and the
    /// next real failover of that node was excused at once: the double resume the grace exists to
    /// prevent. The multiplexer's own ConnectionRestored now ends the disconnection. Pre-fix: 0
    /// right after the day-later failover.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_ABlipThatEndedUnprobed_DoesNotShortenTheNextFailoversGrace()
    {
        var (_, oldOwner, clock, channel) = CreateFailedOverProbeChannel(cluster: true);

        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr")); // a probe during the blip
        SetConnected(oldOwner, true);
        RaiseConnectionRestored(_multiplexer, oldOwner); // back, with no probe to see it

        clock.Advance(TimeSpan.FromDays(1));
        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner); // the real failover, a day later

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// Carried from fixpoint round 1 (pre-commit review, pass 2): a probe that saw the node down
    /// wrote its "down since" only after awaiting the other endpoints' answers, over whatever a
    /// later probe had recorded meanwhile — here a later probe that saw the node back — so a stale
    /// timestamp survived the reconnection and excused the node's next failover at once. The probe
    /// no longer writes the disconnection state at all. Pre-fix: 0 right after the next failover.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_AnOlderProbeFinishingLate_DoesNotResurrectAnEndedDisconnection()
    {
        var (shardA, oldOwner, clock, channel) = CreateFailedOverProbeChannel(cluster: true);
        var shardAAnswer = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        shardA.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .Returns(() => shardAAnswer.Task);

        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner);
        var olderProbe = channel.CountActiveSubscribersAsync("corr").AsTask(); // saw the node down; waits on 10.0.0.1

        SetConnected(oldOwner, true);
        RaiseConnectionRestored(_multiplexer, oldOwner);
        shardA.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(0L);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr")); // a later probe sees it back (inside the round-65 restored grace)
        shardAAnswer.SetResult(0);
        Assert.Equal(-1, await olderProbe); // its own observation: inside the grace

        clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace);
        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner);

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// Red-on-old (fixpoint r2 pre-commit, H2): StackExchange.Redis raises ConnectionFailed and
    /// ConnectionRestored on separate work items, so a blip's failure can be handled after its
    /// restore. The late failure recorded "down since" for a CONNECTED node, the next real
    /// failure's transition from connected was never recorded, and that failover's grace was
    /// measured from the blip — a day old, so the old owner was excused at once (a double resume).
    /// Pre-fix: 0 right after the day-later failover.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_ABlipsFailureHandledAfterItsRestore_DoesNotShortenTheNextFailoversGrace()
    {
        var (_, oldOwner, clock, channel) = CreateFailedOverProbeChannel(cluster: true);

        RaiseConnectionRestored(_multiplexer, oldOwner);
        RaiseConnectionFailed(_multiplexer, oldOwner); // the blip's failure, handled late: the node is connected

        clock.Advance(TimeSpan.FromDays(1));
        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner); // the real failover, a day later

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// Red-on-old (fixpoint r2 pre-commit, H2): the probe's half of the fix. A "down since" still
    /// recorded for a node a probe sees connected is stale — whatever delayed its restore — and the
    /// probe now clears it (by compare-and-swap from the value it read), so it cannot excuse the
    /// node's next failover at once. Pre-fix: 0 right after the day-later failover.
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_AProbeThatSeesTheNodeConnected_ClearsAStaleDownSince()
    {
        var (_, oldOwner, clock, channel) = CreateFailedOverProbeChannel(cluster: true);

        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner);
        SetConnected(oldOwner, true); // back, its ConnectionRestored not handled yet
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr")); // round 65: a restore, inside its grace

        clock.Advance(TimeSpan.FromDays(1));
        SetConnected(oldOwner, false);
        RaiseConnectionFailed(_multiplexer, oldOwner); // the real failover, a day later

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>
    /// The redo of the round-1 rework is null-safe: a stand-in multiplexer that answers null for its
    /// endpoint list and servers (the JIT probe's no-op proxy) must still build the channel. Round 1's
    /// version dereferenced <c>GetEndPoints()</c> in the constructor and threw
    /// <see cref="NullReferenceException"/> there.
    /// </summary>
    [Fact]
    public async Task Channel_OverAMultiplexerThatAnswersNullEndPoints_StillBuildsAndDisposes()
    {
        var multiplexer = new Mock<IConnectionMultiplexer>();
        multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(_subscriber.Object);
        multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns((EndPoint[])null!);

        var channel = new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            multiplexer.Object,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance);

        await channel.DisposeAsync();
    }

    /// <summary>The channel does not outlive its hooks on the application-owned multiplexer.</summary>
    [Fact]
    public async Task DisposeAsync_UnhooksTheMultiplexersConnectionEvents()
    {
        var channel = CreateProbeChannel(ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0));

        await channel.DisposeAsync();

        _multiplexer.VerifyRemove(m => m.ConnectionFailed -= It.IsAny<EventHandler<ConnectionFailedEventArgs>>(), Times.Once);
        _multiplexer.VerifyRemove(m => m.ConnectionRestored -= It.IsAny<EventHandler<ConnectionFailedEventArgs>>(), Times.Once);
    }

    /// <summary>Inside the grace the lost-subscriber publish throws for a retry instead of consuming the registration.</summary>
    [Fact]
    public async Task SetResponse_PrimaryDisconnectedMomentsAgo_ThrowsForARetryAndKeepsTheRegistration()
    {
        var shardA = ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0);
        shardA.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>())).ReturnsAsync(ProbeClusterNodeTable);
        var shardB = ProbeClusterServer("10.0.0.2", connected: true, subscribers: 0);
        var justDown = ProbeClusterServer("10.0.0.7", connected: true, subscribers: 0);
        var channel = CreateProbeChannel(new VirtualTimeProvider(), shardA, shardB, justDown);
        SetConnected(justDown, false);
        RaiseConnectionFailed(_multiplexer, justDown);
        _subscriber
            .Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(0L);
        var registration = new RecoveryState
        {
            RegistrationId = Guid.NewGuid(),
            CorrelationId = "corr-failover",
            ResumeCallback = new ReflectionCallDto { ServiceInterfaceFullName = "Svc", MethodName = "Resume", Params = [] }
        };
        _store
            .Setup(s => s.GetAllAsync("corr-failover", It.IsAny<CancellationToken>()))
            .ReturnsAsync([registration]);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(
            () => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr-failover"));

        _store.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    /// <summary>
    /// The endpoints are asked concurrently: one after another, every hung-but-connected node
    /// added its whole command timeout to every probe (twice per lost-subscriber publish, and
    /// again on every ingress retry).
    /// </summary>
    [Fact]
    public async Task CountActiveSubscribersAsync_AsksEveryEndpointBeforeWaitingOnAnyOfThem()
    {
        var hungAnswer = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var hung = ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0);
        hung.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .Returns(hungAnswer.Task);
        var other = ProbeClusterServer("10.0.0.2", connected: true, subscribers: 0);
        var channel = CreateProbeChannel(hung, other);

        var probe = channel.CountActiveSubscribersAsync("corr").AsTask();

        other.Verify(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()), Times.Once);
        Assert.False(probe.IsCompleted);
        hungAnswer.SetResult(0);
        Assert.Equal(0, await probe);
    }

    private static Mock<IServer> ProbeClusterServer(string address, bool connected, long subscribers)
    {
        var server = new Mock<IServer>();
        server.SetupGet(s => s.IsConnected).Returns(connected);
        server.SetupGet(s => s.ServerType).Returns(ServerType.Cluster);
        server.SetupGet(s => s.EndPoint).Returns(new IPEndPoint(IPAddress.Parse(address), 6379));
        server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync(subscribers);
        return server;
    }

    /// <summary>
    /// After a failover: the old owner (10.0.0.2) — connected when the channel was created — is
    /// flagged failed and its slots moved to the promoted replica (10.0.0.7), which answers zero:
    /// the waiter has not re-subscribed yet. The test takes the old owner down.
    /// </summary>
    private (Mock<IServer> ShardA, Mock<IServer> OldOwner, VirtualTimeProvider Clock, RedisAsyncResponseChannel Channel) CreateFailedOverProbeChannel(bool cluster)
    {
        const string failedOverTable =
            "07c37dfeb235213a872192d90877d0cd55635b91 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-8191\n" +
            "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 10.0.0.2:6379@16379 master,fail - 0 1426238316232 2 disconnected\n" +
            "292f8b365bb7edb5e285caf0b7e6ddc7265d2f4f 10.0.0.7:6379@16379 master - 0 1426238317741 3 connected 8192-16383\n";
        var serverType = cluster ? ServerType.Cluster : ServerType.Standalone;
        var shardA = ProbeClusterServer("10.0.0.1", connected: true, subscribers: 0);
        shardA.SetupGet(s => s.ServerType).Returns(serverType);
        shardA.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>())).ReturnsAsync(failedOverTable);
        var oldOwner = ProbeClusterServer("10.0.0.2", connected: true, subscribers: 0);
        oldOwner.SetupGet(s => s.ServerType).Returns(serverType);
        var promoted = ProbeClusterServer("10.0.0.7", connected: true, subscribers: 0);
        promoted.SetupGet(s => s.ServerType).Returns(serverType);
        var clock = new VirtualTimeProvider();
        return (shardA, oldOwner, clock, CreateProbeChannel(clock, shardA, oldOwner, promoted));
    }

    private static void SetConnected(Mock<IServer> server, bool connected)
        => server.SetupGet(s => s.IsConnected).Returns(connected);

    /// <summary>Raises the multiplexer's ConnectionFailed for the server's interactive connection, as StackExchange.Redis does.</summary>
    private static void RaiseConnectionFailed(
        Mock<IConnectionMultiplexer> multiplexer,
        Mock<IServer> server,
        ConnectionFailureType failure = ConnectionFailureType.SocketClosed)
        => multiplexer.Raise(
            m => m.ConnectionFailed += null,
            new ConnectionFailedEventArgs(multiplexer.Object, server.Object.EndPoint!, ConnectionType.Interactive, failure, new InvalidOperationException("connection lost"), "test"));

    /// <summary>Raises the multiplexer's ConnectionRestored for the server's interactive connection.</summary>
    private static void RaiseConnectionRestored(Mock<IConnectionMultiplexer> multiplexer, Mock<IServer> server)
        => multiplexer.Raise(
            m => m.ConnectionRestored += null,
            new ConnectionFailedEventArgs(multiplexer.Object, server.Object.EndPoint!, ConnectionType.Interactive, ConnectionFailureType.None, null!, "test"));

    private RedisAsyncResponseChannel CreateProbeChannel(params Mock<IServer>[] servers)
        => CreateProbeChannel(timeProvider: null, servers);

    private RedisAsyncResponseChannel CreateProbeChannel(TimeProvider? timeProvider, params Mock<IServer>[] servers)
    {
        var endPoints = servers.Select(server => server.Object.EndPoint!).ToArray();
        _multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns(endPoints);
        foreach (var server in servers)
            _multiplexer.Setup(m => m.GetServer(server.Object.EndPoint!, It.IsAny<object?>())).Returns(server.Object);

        return new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            _multiplexer.Object,
            _store.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            new TestLogger<RedisAsyncResponseChannel>(),
            _channelSubscriber,
            timeProvider);
    }
}
