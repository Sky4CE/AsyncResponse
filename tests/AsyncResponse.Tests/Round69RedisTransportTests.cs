using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis Streams transport: the dead-letter copy of a job that was acknowledged before it ran, a full worker
/// stream seen from inside one of the jobs that would drain it, the replies of a Redis that is failing over,
/// and a logger that throws while a subscriber starts.
/// </summary>
public sealed class Round69RedisTransportTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- the dead-letter copy of an acknowledged job

    [Fact]
    public async Task TheCopyOfAnAcknowledgedJob_SurvivesAShortOutage()
    {
        // Redis will not deliver the job again, so the copy is all that is left of it.
        var database = new RedisTransportTests.FakeRedisStreamDatabase { TransientAddFailuresBeforeSuccess = 2 };
        var reports = new Reports();
        await using var dispatcher = CreateEarlyAckDispatcher(database, reports, static (_, _) => throw new InvalidOperationException("boom"));

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await reports.First.WaitAsync(HangGuard);

        var copy = Assert.Single(database.Adds);
        Assert.Equal("asyncresponse:transport:deadletter", copy.Stream);
        Assert.Equal("1-0", RedisTransportTests.Field(copy.Values, "messageId"));
        Assert.Equal("background_handler_failed_after_ack", RedisTransportTests.Field(copy.Values, "reason"));
    }

    [Fact]
    public async Task ACopyRedisWillNeverTake_IsTriedOnce_AndTheFailureIsStillReported()
    {
        var database = new RedisTransportTests.FakeRedisStreamDatabase
        {
            AddException = new RedisServerException(RedisErrorKind.WrongType, CommandFlags.None, "WRONGTYPE Operation against a key holding the wrong kind of value")
        };
        var reports = new Reports();
        await using var dispatcher = CreateEarlyAckDispatcher(database, reports, static (_, _) => throw new InvalidOperationException("boom"));

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        var report = await reports.First.WaitAsync(HangGuard);

        Assert.Equal("1-0", report.MessageId);
        Assert.Equal(1, database.AddAttempts);
        Assert.Empty(database.Adds);
    }

    [Fact]
    public async Task ACopyThatRedisWroteButAnsweredTooLate_IsNotWrittenTwice()
    {
        var database = new ScriptingDatabase { LateAnswers = 2 };
        var reports = new Reports();
        await using var dispatcher = CreateEarlyAckDispatcher(database, reports, static (_, _) => throw new InvalidOperationException("boom"));

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await reports.First.WaitAsync(HangGuard);

        Assert.Equal("1-0", Assert.Single(database.Copies));
        Assert.Equal(3, database.Markers.Count);
        Assert.StartsWith("{asyncresponse:transport:deadletter}:publish:", Assert.Single(database.Markers.Distinct()), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(RedisErrorKind.NoPermission, "NOPERM No permissions to access a key")]
    [InlineData(RedisErrorKind.NoScript, "NOSCRIPT No matching script. Please use EVAL.")]
    [InlineData(null, "This operation has been disabled in the command-map and cannot be used: EVAL")]
    public async Task AHostThatMayNotRunScripts_StillWritesTheCopy(RedisErrorKind? kind, string refusal)
    {
        // It only consumes: its ACL names the streams, and neither scripts nor the marker's key.
        var database = new ScriptingDatabase
        {
            Refusal = kind is null ? new RedisCommandException(refusal) : new RedisServerException(kind.Value, CommandFlags.None, refusal)
        };
        var reports = new Reports();
        await using var dispatcher = CreateEarlyAckDispatcher(database, reports, static (_, _) => throw new InvalidOperationException("boom"));

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await reports.First.WaitAsync(HangGuard);

        Assert.Equal("1-0", Assert.Single(database.Copies));
    }

    [Fact]
    public async Task AnOutageThatOutlastsTheStop_DoesNotHoldIt()
    {
        // One job is inside a handler that does not return, the next one waits behind it. The stop has a
        // moment for the copy of the second, and the pause before its next attempt would last half an hour.
        var database = new RedisTransportTests.FakeRedisStreamDatabase { TransientAddFailuresBeforeSuccess = int.MaxValue };
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = CreateEarlyAckDispatcher(
            database,
            new Reports(),
            (_, _) =>
            {
                running.TrySetResult();
                return finish.Task;
            },
            retryDelay: TimeSpan.FromHours(1),
            drainTimeout: TimeSpan.FromMilliseconds(400));
        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);
        await running.Task.WaitAsync(HangGuard);
        await dispatcher.HandleAsync(Delivery("2-0"), CancellationToken.None);

        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.Empty(database.Adds);
        finish.SetResult();
    }

    [Theory]
    [InlineData("orders:dead", "{orders:dead}:publish:x")]
    [InlineData("{orders}:dead", "{orders}:publish:x")]
    [InlineData("orders{}:dead", null)]
    [InlineData("orders}:dead", null)]
    public void TheMarkerOfACopy_SharesTheClusterSlotOfItsStream_OrThereIsNone(string stream, string? marker)
        => Assert.Equal(marker, new RedisTransportKeySchema(new RedisAsyncResponseTransportOptions { DeadLetterStream = stream }).DeadLetterDedupKey("x")?.ToString());

    [Theory]
    [InlineData(null, true, "", "~")]
    [InlineData(500L, true, "500", "~")]
    [InlineData(500L, false, "500", "=")]
    public async Task TheScriptThatWritesACopy_IsToldHowToTrim(long? maxLength, bool approximately, string limit, string how)
    {
        RedisValue[]? sent = null;
        var database = new Mock<IDatabase>();
        database.Setup(d => d.ScriptEvaluateAsync(
                RedisStreamDatabaseAdapter.AppendTrimmedOnceScript,
                It.Is<RedisKey[]?>(keys => keys!.Length == 2 && keys[0] == "dead" && keys[1] == "{dead}:publish:x"),
                It.IsAny<RedisValue[]?>(),
                It.IsAny<CommandFlags>()))
            .Callback<string, RedisKey[]?, RedisValue[]?, CommandFlags>((_, _, values, _) => sent = values)
            .ReturnsAsync(RedisResult.Create((RedisValue)"7-0"));
        IRedisStreamDatabase adapter = new RedisStreamDatabaseAdapter(database.Object, HangGuard);

        var id = await adapter.StreamAddTrimmedOnceAsync(
            "dead", "{dead}:publish:x", TimeSpan.FromSeconds(66), [new("messageId", "1-0"), new("payload", "{}")], maxLength, approximately, CancellationToken.None);

        Assert.Equal("7-0", id.ToString());
        Assert.Equal(["66000", limit, how, "messageId", "1-0", "payload", "{}"], sent!.Select(static value => value.ToString()));
    }

    // ---------------------------------------------------------------- a full worker stream

    [Fact]
    public async Task AJobThatEnqueuesItsFollowUp_IsNotRefusedByTheStreamItIsIn()
    {
        // Every job still in a full stream holds a place that only its own end gives back. Refused, a job
        // that has to enqueue one before it can end fails until it is dead-lettered.
        var database = new RedisTransportTests.FakeRedisStreamDatabase();
        var transport = new RedisWorkerTransport(Options.Create(new RedisAsyncResponseTransportOptions { StreamMaxLength = 3 }), database);

        await transport.PublishAsync(RedisTransportTests.WorkerJob("from-outside"));
        using (WorkerJobScope.Enter(RedisTransportTests.WorkerJob("running")))
            await transport.PublishAsync(RedisTransportTests.WorkerJob("follow-up"));
        await transport.PublishAsync(RedisTransportTests.WorkerJob("from-outside-again"));

        Assert.Equal([3L, 6L, 3L], database.Adds.Select(static add => add.MaxLength));
    }

    // ---------------------------------------------------------------- replies of a Redis that is failing over

    [Theory]
    [InlineData(RedisErrorKind.Busy, "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")]
    // Redis 6.2 puts what stopped the script behind a text of its own; the client reads the first word only.
    [InlineData(RedisErrorKind.UnknownError, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:41: @user_script: 41: -READONLY You can't write against a read only replica.  ")]
    [InlineData(RedisErrorKind.UnknownCommand, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:41: @user_script: 41: -READONLY You can't write against a read only replica.  ")]
    public void APublishThatMeetsAFailover_IsTriedAgain(RedisErrorKind kind, string reply)
        => Assert.True(RedisTransportRetry.IsTransient(new RedisServerException(kind, CommandFlags.None, reply)));

    [Theory]
    [InlineData(RedisErrorKind.OutOfMemory, "OOM command not allowed when used memory > 'maxmemory'.")]
    [InlineData(RedisErrorKind.UnknownError, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:41: @user_script: 41: -OOM command not allowed when used memory > 'maxmemory'.  ")]
    [InlineData(RedisErrorKind.WrongType, "WRONGTYPE Operation against a key holding the wrong kind of value")]
    public void AFaultThatStays_FailsThePublishAtOnce(RedisErrorKind kind, string reply)
        => Assert.False(RedisTransportRetry.IsTransient(new RedisServerException(kind, CommandFlags.None, reply)));

    // ---------------------------------------------------------------- a logger that throws

    [Fact]
    public async Task ALoggerThatThrows_DoesNotKeepAnEarlyAckSubscriberFromRunningItsJobs()
    {
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = CreateEarlyAckDispatcher(
            new RedisTransportTests.FakeRedisStreamDatabase(),
            new Reports(),
            (_, _) =>
            {
                ran.TrySetResult();
                return Task.CompletedTask;
            },
            new ThrowingLogger());

        await dispatcher.HandleAsync(Delivery("1-0"), CancellationToken.None);

        await ran.Task.WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- helpers

    private static RedisMessageDispatcher CreateEarlyAckDispatcher(
        IRedisStreamDatabase database,
        Reports reports,
        Func<RedisStreamDelivery, CancellationToken, Task> handler,
        ILogger? logger = null,
        TimeSpan? retryDelay = null,
        TimeSpan? drainTimeout = null)
        => RedisMessageDispatcher.Create(
            handler,
            database,
            new RedisAsyncResponseTransportOptions
            {
                PublishRetryBaseDelay = retryDelay ?? TimeSpan.FromMilliseconds(1),
                PublishRetryMaxDelay = retryDelay ?? TimeSpan.FromMilliseconds(5)
            },
            new RedisSubscriberOptions { OnBackgroundFailure = reports.AddAsync }.UseAckAfterEnqueue(1, 8, drainTimeout),
            logger ?? NullLogger.Instance,
            "worker-stream",
            "worker-group",
            RedisSubscriberRole.Worker);

    private static RedisStreamDelivery Delivery(string id)
        => new("worker-stream", "worker-group", id, "{}", "corr", Attempt: 1, new StreamEntry(id, []));

    /// <summary>What OnBackgroundFailure was told.</summary>
    private sealed class Reports
    {
        private readonly TaskCompletionSource<RedisBackgroundFailureContext> _first = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<RedisBackgroundFailureContext> First => _first.Task;

        public ValueTask AddAsync(RedisBackgroundFailureContext context)
        {
            _first.TrySetResult(context);
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>A server that keeps the markers of the copies it has written, and may answer too late or refuse scripts.</summary>
    private sealed class ScriptingDatabase : IRedisStreamDatabase
    {
        /// <summary>The ids of the messages whose copy is in the dead-letter stream.</summary>
        public List<string> Copies { get; } = [];

        /// <summary>The marker each scripted attempt came with.</summary>
        public List<string> Markers { get; } = [];

        /// <summary>How many attempts are applied and then time out.</summary>
        public int LateAnswers { get; set; }

        /// <summary>What every script ends with, when set.</summary>
        public Exception? Refusal { get; init; }

        public Task<RedisValue> StreamAddTrimmedOnceAsync(
            RedisKey stream,
            RedisKey dedupKey,
            TimeSpan dedupTtl,
            NameValueEntry[] values,
            long? maxLength,
            bool useApproximateMaxLength,
            CancellationToken cancellationToken)
        {
            if (Refusal is not null)
                return Task.FromException<RedisValue>(Refusal);

            var known = Markers.Contains(dedupKey.ToString());
            Markers.Add(dedupKey.ToString());
            if (!known)
                Copies.Add(RedisTransportTests.Field(values, "messageId"));

            return LateAnswers-- > 0
                ? Task.FromException<RedisValue>(new TimeoutException("The Redis command did not complete within the operation timeout."))
                : Task.FromResult<RedisValue>(known ? RedisValue.Null : "1-0");
        }

        public Task<RedisValue> StreamAddAsync(RedisKey stream, NameValueEntry[] values, long? maxLength, bool useApproximateMaxLength, CancellationToken cancellationToken)
        {
            Copies.Add(RedisTransportTests.Field(values, "messageId"));
            return Task.FromResult<RedisValue>("1-0");
        }

        public Task<long> StreamAcknowledgeAsync(RedisKey stream, RedisValue groupName, RedisValue messageId, CancellationToken cancellationToken)
            => Task.FromResult(1L);

        public Task<bool> StreamCreateConsumerGroupAsync(RedisKey stream, RedisValue groupName, RedisValue position, bool createStream, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<StreamEntry[]> StreamReadGroupAsync(RedisKey stream, RedisValue groupName, RedisValue consumerName, int count, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<StreamPendingMessageInfo[]> StreamPendingMessagesAsync(
            RedisKey stream, RedisValue groupName, int count, RedisValue consumerName, RedisValue? minId, RedisValue? maxId, long minIdleTimeInMilliseconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<StreamEntry[]> StreamClaimAsync(
            RedisKey stream, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMilliseconds, RedisValue[] messageIds, CancellationToken cancellationToken)
            => throw new NotSupportedException();
    }

    private sealed class ThrowingLogger : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => throw new InvalidOperationException("log sink boom");
    }
}
