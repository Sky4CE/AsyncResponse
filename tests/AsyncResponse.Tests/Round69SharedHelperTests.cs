using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.NATS;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.Redis;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 regressions of the helpers several packages share: a time limit on one outside call, one
/// failed first-use attempt answering everybody who waited for it, and the raw response envelope whose
/// parse failure quoted the body. <see cref="FaultProxy"/>, which the container batches use to break
/// connections, is checked here too, against a server of its own.
/// </summary>
public sealed class Round69SharedHelperTests
{
    private const string Secret = "iban-DE02120300000000202051";

    // A producer that prints a NaN with printf("%f"): the reader quotes everything from the 'n' on.
    private const string NotANumber = """{"Score":nan,"Customer":{"Iban":"iban-DE02120300000000202051","Name":"Jane Roe"}}""";

    // A plain-text error where JSON was expected; only HTML and empty bodies are caught before the reader runs.
    private const string PlainText = "failed to charge iban-DE02120300000000202051 of jane@example.com";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData(NotANumber)]
    [InlineData(PlainText)]
    [InlineData("null and iban-DE02120300000000202051")]
    [InlineData("true\r\nERROR forged line iban-DE02120300000000202051")]
    public void ARawResponseThatIsNotJson_IsNeverQuoted(string body)
    {
        var thrown = Assert.Throws<InvalidDataException>(() => AsyncResponseEnvelopeJson.SerializeRawSuccess(body));

        Assert.DoesNotContain(Secret, thrown.ToString(), StringComparison.Ordinal);
        Assert.Contains($"{body.Length} UTF-16 code units", thrown.Message, StringComparison.Ordinal);
        Assert.Contains("byte position", thrown.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ARawResponseWithHalfASurrogatePair_IsRefusedWithoutItsText()
    {
        var thrown = Assert.Throws<InvalidDataException>(() => AsyncResponseEnvelopeJson.SerializeRawSuccess("{\"Name\":\"" + Secret + "\ud83d\"}"));

        Assert.DoesNotContain(Secret, thrown.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void ARawResponse_IsWrappedAsItCame()
    {
        const string body = """{ "Status" : 1.50, "Note":"\u00e4" }""";

        using var envelope = JsonDocument.Parse(AsyncResponseEnvelopeJson.SerializeRawSuccess(body));

        Assert.True(envelope.RootElement.GetProperty("Success").GetBoolean());
        Assert.Equal(AsyncResponseEnvelopeSchema.Current, envelope.RootElement.GetProperty("SchemaVersion").GetInt32());
        Assert.Equal(body, envelope.RootElement.GetProperty("Payload").GetRawText());
    }

    /// <summary>The whole path of one: neither log entry, nor the failure the waiter gets, carries the body.</summary>
    [Theory]
    [InlineData(NotANumber)]
    [InlineData(PlainText)]
    public async Task AMalformedResponse_ReachesNeitherTheLogsNorTheWaiter(string body)
    {
        var published = new List<string>();
        var subscriber = new Mock<ISubscriber>();
        subscriber.Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .Returns<RedisChannel, RedisValue, CommandFlags>((_, message, _) =>
            {
                published.Add(message.ToString());
                return Task.FromResult(1L);
            });
        var multiplexer = new Mock<IConnectionMultiplexer>();
        multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(subscriber.Object);
        var logs = new CollectingLogger();
        await using var services = new ServiceCollection().BuildServiceProvider();
        var scopes = services.GetRequiredService<IServiceScopeFactory>();
        var channel = new RedisAsyncResponseChannel(
            scopes,
            multiplexer.Object,
            Mock.Of<IRecoveryStateStore>(),
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            logs.For<RedisAsyncResponseChannel>());
        var ingress = new AsyncResponseIngress(
            channel,
            channel,
            new WorkerJobExecutor(scopes, NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            logs.For<AsyncResponseIngress>());

        await ingress.HandleResponseMessageAsync(body, "round69-leak");

        Assert.Contains(published, message => message.Contains("\"Success\":false", StringComparison.Ordinal));
        Assert.All(
            logs.Entries.Select(entry => $"{entry.Message} {entry.Exception}").Concat(published),
            text => Assert.DoesNotContain(Secret, text, StringComparison.Ordinal));
    }

    /// <summary>Each of these channels carried its own copy of the writer. None may come back.</summary>
    [Theory]
    [InlineData(typeof(RedisAsyncResponseChannel))]
    [InlineData(typeof(NatsAsyncResponseChannel))]
    [InlineData(typeof(PostgreSqlAsyncResponseChannel))]
    [InlineData(typeof(SqlServerAsyncResponseChannel))]
    [InlineData(typeof(MongoDbAsyncResponseChannel))]
    public void NoChannelWritesTheRawEnvelopeItself(Type channel)
    {
        const System.Reflection.BindingFlags any = System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.Instance
            | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public;
        for (var type = channel; type is not null && type != typeof(object); type = type.BaseType)
            Assert.Null(type.GetMethod("SerializeRawSuccessEnvelope", any));
    }

    [Fact]
    public async Task ABoundedCall_ThatHangs_EndsAtItsLimit_AndIsToldToStop()
    {
        var clock = new VirtualTimeProvider();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = BoundedCall.RunAsync(
            token =>
            {
                token.Register(() => stopped.TrySetResult());
                return release.Task; // a client that ignores its token
            },
            TimeSpan.FromSeconds(30),
            "The probe",
            CancellationToken.None,
            clock);
        Assert.False(call.IsCompleted);
        clock.Advance(TimeSpan.FromSeconds(30));

        var thrown = await Assert.ThrowsAsync<TimeoutException>(() => call.WaitAsync(HangGuard));
        Assert.StartsWith("The probe did not finish within 30s.", thrown.Message, StringComparison.Ordinal);
        await stopped.Task.WaitAsync(HangGuard);
        release.SetException(new InvalidOperationException("late")); // observed: no UnobservedTaskException
    }

    [Fact]
    public async Task ABoundedCall_PassesTheCallsOwnOutcomeThrough()
    {
        Assert.Equal(7, await BoundedCall.RunAsync(_ => Task.FromResult(7), HangGuard, "The probe", CancellationToken.None));

        var own = new TimeoutException("the client's own");
        Assert.Same(own, await Assert.ThrowsAsync<TimeoutException>(
            () => BoundedCall.RunAsync(_ => Task.FromException<int>(own), HangGuard, "The probe", CancellationToken.None)));

        var synchronous = new InvalidOperationException("before the first await");
        Assert.Same(synchronous, await Assert.ThrowsAsync<InvalidOperationException>(
            () => BoundedCall.RunAsync<int>(_ => throw synchronous, HangGuard, "The probe", CancellationToken.None)));
    }

    [Fact]
    public async Task ABoundedCall_WhoseCallerCancels_IsACancellation_NotATimeout()
    {
        using var caller = new CancellationTokenSource();
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var call = BoundedCall.RunAsync(_ => never.Task, HangGuard, "The probe", caller.Token);

        await caller.CancelAsync();

        var thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call.WaitAsync(HangGuard));
        Assert.Equal(caller.Token, thrown.CancellationToken);
    }

    /// <summary>
    /// The client hears of the cancellation, but on another thread. What it does in its callback, and waits for there, is
    /// not the business of whoever cancels: a host that stops its services, for one.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABoundedCall_DoesNotRunTheClientsCallback_OnTheThreadThatCancels(bool whileTheCallBegins)
    {
        using var caller = new CancellationTokenSource();
        var cancelling = 0;
        var ranThere = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = BoundedCall.RunAsync(
            token =>
            {
                token.Register(() => ranThere.TrySetResult(Volatile.Read(ref cancelling) == Environment.CurrentManagedThreadId));
                if (whileTheCallBegins)
                    Cancel();
                return never.Task;
            },
            HangGuard,
            "The probe",
            caller.Token);
        if (!whileTheCallBegins)
            Cancel();

        Assert.False(await ranThere.Task.WaitAsync(HangGuard));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call.WaitAsync(HangGuard));

        void Cancel()
        {
            Volatile.Write(ref cancelling, Environment.CurrentManagedThreadId);
            caller.Cancel();
            Volatile.Write(ref cancelling, 0);
        }
    }

    [Fact]
    public async Task CallersBehindAFailedFirstUse_AreAnsweredByThatFailure()
    {
        using var gate = new FirstUseGate();
        var attempts = 0;
        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task AttemptAsync(CancellationToken _)
        {
            Interlocked.Increment(ref attempts);
            await fail.Task;
        }

        var callers = Enumerable.Range(0, 5).Select(_ => gate.RunAsync(() => false, AttemptAsync, CancellationToken.None)).ToArray();
        fail.SetException(new InvalidOperationException("unreachable"));

        foreach (var caller in callers)
            Assert.Equal("unreachable", (await Assert.ThrowsAsync<InvalidOperationException>(() => caller.WaitAsync(HangGuard))).Message);
        Assert.Equal(1, attempts);

        // The next call does not inherit it.
        var done = false;
        await gate.RunAsync(() => done, _ => { done = true; return Task.CompletedTask; }, CancellationToken.None).WaitAsync(HangGuard);
        Assert.True(done);
    }

    [Fact]
    public async Task ACancelledFirstUse_IsNotSharedWithTheQueue()
    {
        using var gate = new FirstUseGate();
        using var first = new CancellationTokenSource();
        var done = false;
        // SqlClient reports a cancelled command as its own exception type, not as a cancellation.
        var running = gate.RunAsync(
            () => done,
            async token =>
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ContinueWith(_ => { }, TaskScheduler.Default);
                throw new InvalidOperationException("Operation cancelled by user.");
            },
            first.Token);
        var queued = gate.RunAsync(() => done, _ => { done = true; return Task.CompletedTask; }, CancellationToken.None);

        await first.CancelAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => running.WaitAsync(HangGuard));
        await queued.WaitAsync(HangGuard);
        Assert.True(done);
    }

    [Fact]
    public async Task TheFaultProxy_RelaysCutsFreezesAndRestores()
    {
        using var server = new TcpListener(IPAddress.Loopback, 0);
        server.Start();
        using var stop = new CancellationTokenSource();
        _ = EchoAsync(server, stop.Token);
        await using var proxy = new FaultProxy("127.0.0.1", ((IPEndPoint)server.LocalEndpoint).Port);

        using var healthy = await ConnectAsync(proxy);
        Assert.Equal("ping", await EchoOnceAsync(healthy, "ping"));

        // One connection goes silent at its trigger; the other goes on.
        proxy.FreezeNext("find");
        using var silent = await ConnectAsync(proxy);
        Assert.Null(await EchoOnceAsync(silent, "a find command", TimeSpan.FromMilliseconds(300)));
        Assert.False(proxy.FreezePending);
        Assert.Equal("pong", await EchoOnceAsync(healthy, "pong"));

        proxy.Cut();
        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            for (var i = 0; i < 50; i++)
                Assert.NotNull(await EchoOnceAsync(healthy, "dead", TimeSpan.FromMilliseconds(100)));
        });

        proxy.Restore();
        using var again = await ConnectAsync(proxy);
        Assert.Equal("back", await EchoOnceAsync(again, "back"));
        Assert.True(proxy.Accepted >= 3);
        await stop.CancelAsync();

        static async Task<TcpClient> ConnectAsync(FaultProxy proxy)
        {
            var client = new TcpClient();
            await client.ConnectAsync(proxy.Host, proxy.Port);
            return client;
        }

        static async Task<string?> EchoOnceAsync(TcpClient client, string text, TimeSpan? within = null)
        {
            var stream = client.GetStream();
            await stream.WriteAsync(Encoding.ASCII.GetBytes(text));
            var buffer = new byte[64];
            using var limit = new CancellationTokenSource(within ?? HangGuard);
            try
            {
                var read = await stream.ReadAsync(buffer, limit.Token);
                return read == 0 ? null : Encoding.ASCII.GetString(buffer, 0, read);
            }
            catch (OperationCanceledException)
            {
                return null;
            }
        }

        static async Task EchoAsync(TcpListener server, CancellationToken stop)
        {
            try
            {
                while (true)
                {
                    var client = await server.AcceptTcpClientAsync(stop);
                    _ = Task.Run(async () =>
                    {
                        using (client)
                        {
                            try
                            {
                                await client.GetStream().CopyToAsync(client.GetStream(), stop);
                            }
                            catch (Exception)
                            {
                                // Closed by the proxy.
                            }
                        }
                    }, stop);
                }
            }
            catch (OperationCanceledException)
            {
            }
        }
    }
}
