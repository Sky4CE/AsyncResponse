using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Net;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis recovery store: a scan that meets a key of another type, and waits of one process that delete their
/// registrations at the same time. And the replies of a Redis that takes no writes for the moment, as the channel and
/// the Streams transport read them.
/// </summary>
public sealed class Round71RedisStoreTests
{
    private const string Prefix = "asyncresponse:recovery:";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly VirtualTimeProvider _clock = new();
    private readonly CollectingLogger _logs = new();

    // ---------------------------------------------------------------- a key of another type

    [Fact]
    public async Task AKeyOfAnotherType_IsCountedAndNamed_AndHidesNothingElse()
    {
        // The application keeps a hash of its own under the same prefix.
        var redis = new ManyKeys();
        for (var i = 0; i < 5; i++)
            redis.Values[$"{Prefix}wait-{i}"] = Stored(Registration($"wait-{i}"));
        redis.Faults[$"{Prefix}stats\r\nforged line"] = WrongType();
        var seen = new List<string?>();

        var failure = await Record.ExceptionAsync(async () =>
        {
            await foreach (var state in StoreOver(redis).ScanAsync())
                seen.Add(state.CorrelationId);
        });

        Assert.Equal(1, Assert.IsType<RecoveryStateScanUnreadableException>(failure).UnreadableCount);
        Assert.Equal(["wait-0", "wait-1", "wait-2", "wait-3", "wait-4"], seen.Order());
        var line = Assert.Single(_logs.Messages, static message => message.Contains("stats", StringComparison.Ordinal));
        Assert.DoesNotContain('\n', line);
    }

    [Fact]
    public async Task AnyOtherErrorOfARead_StillFailsTheScan()
    {
        // The registration is there and could not be read, so nobody may take it for absent.
        var redis = new ManyKeys();
        redis.Values[$"{Prefix}wait"] = Stored(Registration("wait"));
        redis.Faults[$"{Prefix}stats"] = WrongType();
        redis.Faults[$"{Prefix}secret"] = new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM No permissions to access a key");

        var failure = await Record.ExceptionAsync(async () =>
        {
            await foreach (var _ in StoreOver(redis).ScanAsync())
            {
            }
        });

        Assert.Same(redis.Faults[$"{Prefix}secret"], failure);
    }

    // ---------------------------------------------------------------- waits of one process that end together

    [Fact]
    public async Task RegistrationsThatAreRemovedTogether_CostTwoRewrites()
    {
        // The waits of an id end with the same response. One by one, or side by side with all but one in vain, each
        // removal would hold the application's connection for a round trip at least.
        var redis = new SharedKey();
        var store = StoreOver(redis);
        var registrations = await RegisterAsync(store, 20);
        using var firstRead = redis.HoldTheNextRead();

        var removals = registrations.ConvertAll(registration => store.TryDeleteAsync("shared", registration.RegistrationId));
        firstRead.Release();

        Assert.All(await Task.WhenAll(removals).WaitAsync(HangGuard), Assert.True);
        Assert.True(redis.Value.IsNull);
        Assert.Equal(["GET", "EXEC SET", "GET", "EVAL"], redis.Commands);
    }

    [Fact]
    public async Task EveryRemoval_LearnsWhatHasBecomeOfItsOwnRegistration()
    {
        var redis = new SharedKey();
        var store = StoreOver(redis);
        var registrations = await RegisterAsync(store, 3);
        using var firstRead = redis.HoldTheNextRead();

        var first = store.TryDeleteAsync("shared", registrations[0].RegistrationId);
        var second = store.TryDeleteAsync("shared", registrations[1].RegistrationId);
        var unknown = store.TryDeleteAsync("shared", Guid.NewGuid());
        firstRead.Release();

        Assert.True(await first.WaitAsync(HangGuard));
        Assert.True(await second.WaitAsync(HangGuard));
        Assert.False(await unknown.WaitAsync(HangGuard));
        Assert.Equal(registrations[2].RegistrationId, Assert.Single(await store.GetAllAsync("shared")).RegistrationId);
    }

    [Fact]
    public async Task ARemovalThatFails_FailsForThoseWhoJoinedIt_AndTheNextOneIsMade()
    {
        var redis = new SharedKey();
        var store = StoreOver(redis);
        var registrations = await RegisterAsync(store, 3);
        using var firstRead = redis.HoldTheNextRead();
        var first = store.TryDeleteAsync("shared", registrations[0].RegistrationId);
        var joined = registrations.Skip(1).Select(registration => store.TryDeleteAsync("shared", registration.RegistrationId)).ToArray();
        redis.ReadFault = new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM No permissions to access a key"); // from the second read on

        firstRead.Release();

        Assert.True(await first.WaitAsync(HangGuard));
        foreach (var removal in joined)
            Assert.Same(redis.ReadFault, await Record.ExceptionAsync(() => removal.WaitAsync(HangGuard)));

        redis.ReadFault = null;
        Assert.True(await store.TryDeleteAsync("shared", registrations[1].RegistrationId).WaitAsync(HangGuard));
        Assert.Single(await store.GetAllAsync("shared"));
    }

    [Fact]
    public async Task ARemovalThatRedisDoesNotAnswer_FailsTheOnesThatWaitForItToo()
    {
        // Each takes the client's whole timeout to fail. The next one would find Redis no better.
        var redis = new SharedKey();
        var store = StoreOver(redis);
        var registrations = await RegisterAsync(store, 3);
        using var firstRead = redis.HoldTheNextRead();
        var removals = registrations.ConvertAll(registration => store.TryDeleteAsync("shared", registration.RegistrationId));
        redis.HeldReadFault = new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent);

        firstRead.Release();

        foreach (var removal in removals)
            Assert.Same(redis.HeldReadFault, await Record.ExceptionAsync(() => removal.WaitAsync(HangGuard)));
        Assert.Equal(["GET"], redis.Commands);

        // The one who tries again finds nothing in the way.
        Assert.True(await store.TryDeleteAsync("shared", registrations[1].RegistrationId).WaitAsync(HangGuard));
    }

    [Fact]
    public async Task ARemovalThatLosesEveryRace_TellsTheOneWhoTriesAgain()
    {
        // Other processes rewrite the value all the time. To the watchdog and everybody else, "not deleted" is enough.
        using var noPauses = RecoveryStateContention.SuppressPauses();
        var redis = new SharedKey();
        var store = StoreOver(redis);
        var registrations = await RegisterAsync(store, 2);
        redis.LosesEveryRace = true;

        await Assert.ThrowsAsync<InvalidOperationException>(() => store.DeleteAsync("shared", registrations[0].RegistrationId));
        Assert.False(await store.TryDeleteAsync("shared", registrations[0].RegistrationId));

        redis.LosesEveryRace = false;
        await store.DeleteAsync("shared", registrations[0].RegistrationId);
        await store.DeleteAsync("shared", registrations[0].RegistrationId); // gone already
        Assert.Single(await store.GetAllAsync("shared"));
    }

    private static async Task<List<RecoveryState>> RegisterAsync(RedisRecoveryStateStore store, int count)
    {
        var registrations = Enumerable.Range(0, count).Select(static _ => Registration("shared")).ToList();
        foreach (var registration in registrations)
            await store.SaveAsync("shared", registration, TimeSpan.FromDays(7));
        return registrations;
    }

    // ---------------------------------------------------------------- a Redis that takes no writes for the moment

    public static TheoryData<RedisErrorKind, string> RefusedWrites => new()
    {
        { RedisErrorKind.NoReplicas, "NOREPLICAS Not enough good replicas to write." },
        { RedisErrorKind.Misconfigured, "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk." },

        // Redis 6.2, from inside a script. The client goes by the first word.
        { RedisErrorKind.UnknownCommand, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:1: @user_script: 1: -MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk." },
        { RedisErrorKind.UnknownCommand, "ERR Error running script (call to f_9b1f3cf4c9d57ea4c25a8a4c8f3f1c6e5d2b7a10): @user_script:1: @user_script: 1: -NOREPLICAS Not enough good replicas to write." }
    };

    public static TheoryData<RedisErrorKind, string> LostRedirects => new()
    {
        { RedisErrorKind.Moved, "Key has MOVED but CommandFlags.NoRedirect was specified - redirect not followed." },
        { RedisErrorKind.Ask, "ASK 3999 10.0.0.2:6379" },
        { RedisErrorKind.UnknownRedirectTarget, "The server redirected to an endpoint that does not identify a node that can be connected to; a topology refresh has been requested." }
    };

    /// <summary>Redis refuses before it runs anything, so whatever was refused can be sent again.</summary>
    [Theory]
    [MemberData(nameof(RefusedWrites))]
    [MemberData(nameof(LostRedirects))]
    public void ARefusalThatPasses_IsRepeatedByTheTransport_AndNoFailureOfTheResponse(RedisErrorKind kind, string reply)
    {
        var refusal = new RedisServerException(kind, CommandFlags.None, reply);

        Assert.True(RedisTransportRetry.IsTransient(refusal));
        Assert.False(RedisAsyncResponseChannel.MarkOutage(refusal)); // a filter that catches nothing
        Assert.True(ChannelOutage.IsMarked(refusal));
    }

    [Theory]
    [MemberData(nameof(RefusedWrites))]
    public async Task AFinishedJobWhoseAcknowledgementIsRefusedForTheMoment_IsAcknowledgedAgain(RedisErrorKind kind, string reply)
    {
        // Given up at once, the entry is claimed again after a while, and the job runs a second time or is buried.
        var stream = new Mock<IRedisStreamDatabase>();
        var tries = 0;
        stream.Setup(s => s.StreamAcknowledgeAndDeleteAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<RedisValue>(), It.IsAny<CancellationToken>()))
            .Returns(() => ++tries < 3 ? Task.FromException<long>(new RedisServerException(kind, CommandFlags.None, reply)) : Task.FromResult(1L));
        var runs = 0;
        await using var dispatcher = RedisMessageDispatcher.Create(
            (_, _) =>
            {
                runs++;
                return Task.CompletedTask;
            },
            stream.Object,
            new RedisAsyncResponseTransportOptions(),
            new RedisSubscriberOptions(),
            NullLogger.Instance,
            "worker",
            "group",
            RedisSubscriberRole.Worker);

        var outcome = await dispatcher.HandleAsync(
            new RedisStreamDelivery("worker", "group", "1-0", "job", "corr", 1, new StreamEntry("1-0", [new NameValueEntry("payload", "job")])),
            CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(RedisDispatchOutcome.Processed, outcome);
        Assert.Equal((1, 3), (runs, tries));
        stream.Verify(s => s.StreamAcknowledgeAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<RedisValue>(), It.IsAny<CancellationToken>()), Times.Never());
    }

    // ---------------------------------------------------------------- helpers

    private RedisRecoveryStateStore StoreOver(ManyKeys redis) => StoreOver(redis.Client.Object);

    private RedisRecoveryStateStore StoreOver(SharedKey redis)
    {
        redis.Commands.Clear();
        var client = new Mock<IConnectionMultiplexer>();
        client.Setup(m => m.GetDatabase(It.IsAny<int>(), It.IsAny<object?>())).Returns(redis.Database.Object);
        return StoreOver(client.Object);
    }

    private RedisRecoveryStateStore StoreOver(IConnectionMultiplexer client)
        => new(client, Options.Create(new RedisAsyncResponseOptions()), _logs.For<RedisRecoveryStateStore>(), _clock);

    private static RecoveryState Registration(string correlationId) => new() { RegistrationId = Guid.NewGuid(), CorrelationId = correlationId };

    private string Stored(params RecoveryState[] registrations)
        => JsonSerializer.Serialize(new
        {
            Registrations = registrations.Select(registration => new { State = registration, ExpiresAtUtc = _clock.GetUtcNow() + TimeSpan.FromDays(7) })
        });

    private static RedisServerException WrongType()
        => new(RedisErrorKind.WrongType, CommandFlags.None, "WRONGTYPE Operation against a key holding the wrong kind of value");

    /// <summary>
    /// One key as Redis keeps it, for the commands that remove a registration: GET, the script that deletes what it is
    /// given, and a transaction conditioned on what was read before.
    /// </summary>
    private sealed class SharedKey
    {
        private readonly object _gate = new();
        private TaskCompletionSource? _heldRead;

        public SharedKey()
        {
            Database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>())).Returns(async () =>
            {
                Sent("GET");
                if (Interlocked.Exchange(ref _heldRead, null) is { } held)
                {
                    await held.Task;
                    if (HeldReadFault is { } lost)
                        throw lost;
                }
                else if (ReadFault is { } fault)
                    throw fault;
                return Value;
            });
            Database.Setup(d => d.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync((RedisKey _, RedisValue value, Expiration _, ValueCondition _, CommandFlags _) => ReplaceIf(RedisValue.Null, value));
            Database.Setup(d => d.ScriptEvaluateAsync(It.IsAny<string>(), It.IsAny<RedisKey[]?>(), It.IsAny<RedisValue[]?>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync((string _, RedisKey[]? _, RedisValue[]? values, CommandFlags _) =>
                {
                    Sent("EVAL");
                    return RedisResult.Create((RedisValue)(ReplaceIf(Assert.Single(values!), RedisValue.Null) ? 1 : 0));
                });
            Database.Setup(d => d.CreateTransaction(It.IsAny<object?>())).Returns(CreateTransaction);
        }

        public Mock<IDatabase> Database { get; } = new();
        public RedisValue Value { get; private set; } = RedisValue.Null;

        /// <summary>What was sent, in order. A transaction shows as EXEC and the command it carried.</summary>
        public List<string> Commands { get; } = [];

        /// <summary>What every read ends with, when set, but for one that is held.</summary>
        public Exception? ReadFault { get; set; }

        /// <summary>What the held read ends with, when set.</summary>
        public Exception? HeldReadFault { get; set; }

        /// <summary>Somebody else has always written in between.</summary>
        public bool LosesEveryRace { get; set; }

        /// <summary>The next read has its answer only when the test lets it.</summary>
        public HeldRead HoldTheNextRead()
        {
            Commands.Clear();
            return new HeldRead(_heldRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        }

        public sealed class HeldRead(TaskCompletionSource read) : IDisposable
        {
            public void Release() => read.TrySetResult();

            public void Dispose() => Release();
        }

        private void Sent(string command)
        {
            lock (_gate)
                Commands.Add(command);
        }

        private bool ReplaceIf(RedisValue expected, RedisValue value)
        {
            lock (_gate)
            {
                if (LosesEveryRace || Value != expected)
                    return false;

                Value = value;
                return true;
            }
        }

        private ITransaction CreateTransaction()
        {
            var read = Value;
            var command = string.Empty;
            var written = RedisValue.Null;
            var transaction = new Mock<ITransaction>();
            transaction.Setup(t => t.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync((RedisKey _, RedisValue value, Expiration _, ValueCondition _, CommandFlags _) =>
                {
                    (command, written) = ("SET", value);
                    return true;
                });
            transaction.Setup(t => t.KeyDeleteAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>())).ReturnsAsync(() =>
            {
                command = "DEL";
                return true;
            });
            transaction.Setup(t => t.ExecuteAsync(It.IsAny<CommandFlags>())).ReturnsAsync(() =>
            {
                Sent($"EXEC {command}");
                return ReplaceIf(read, written);
            });
            return transaction.Object;
        }
    }

    /// <summary>The keys of a Redis that a SCAN finds, and what a GET of each ends with.</summary>
    private sealed class ManyKeys
    {
        public ManyKeys()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 6379);
            var server = new Mock<IServer>();
            server.SetupGet(s => s.EndPoint).Returns(endPoint);
            server.SetupGet(s => s.IsConnected).Returns(true);
            server.Setup(s => s.KeysAsync(It.IsAny<int>(), It.IsAny<RedisValue>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<int>(), It.IsAny<CommandFlags>()))
                .Returns(() => EnumerateAsync([.. Faults.Keys.Concat(Values.Keys).Select(static key => (RedisKey)key)]));
            var database = new Mock<IDatabase>();
            database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
                .Returns((RedisKey key, CommandFlags _) => Faults.TryGetValue(key.ToString(), out var fault)
                    ? Task.FromException<RedisValue>(fault)
                    : Task.FromResult(Values.TryGetValue(key.ToString(), out var value) ? (RedisValue)value : RedisValue.Null));
            Client.Setup(m => m.GetDatabase(It.IsAny<int>(), It.IsAny<object?>())).Returns(database.Object);
            Client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([endPoint]);
            Client.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(server.Object);
        }

        public Mock<IConnectionMultiplexer> Client { get; } = new();
        public Dictionary<string, string> Values { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, Exception> Faults { get; } = new(StringComparer.Ordinal);

        private static async IAsyncEnumerable<RedisKey> EnumerateAsync(RedisKey[] keys)
        {
            foreach (var key in keys)
            {
                await Task.Yield();
                yield return key;
            }
        }
    }
}
