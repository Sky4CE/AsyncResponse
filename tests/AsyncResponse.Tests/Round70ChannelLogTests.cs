using AsyncResponse.Channels.NATS;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;
using Npgsql;
using StackExchange.Redis;
using System.Runtime.CompilerServices;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>What the library writes into the application's log when the application's own data cannot be written.</summary>
public sealed class Round70ChannelLogTests
{
    private const string Secret = "DE89370400440532013000";

    public sealed class Unwritable : IAsyncResponsePayload
    {
        public string Account
        {
            [MethodImpl(MethodImplOptions.NoInlining)]
            get => throw new ArgumentException($"'{Secret}' has been closed.");
        }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>
    /// A payload's own getter or converter may quote the value it refuses. The publisher gets that exception as it is;
    /// the library's line names its type and place only. No server is needed: the payload is written before one is asked.
    /// </summary>
    [Theory]
    [InlineData("redis")]
    [InlineData("nats")]
    [InlineData("postgresql")] // the three database channels share this code
    public async Task WhatAPayloadThrowsWhileItIsWritten_IsNotQuotedInTheChannelsLog(string provider)
    {
        var log = new CollectingLogger();
        await using var services = new ServiceCollection().BuildServiceProvider();
        await using var dataSource = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=u;Password=p;Database=d");
        var publisher = Channel(provider, services, dataSource, log);

        var refusal = await Assert.ThrowsAsync<ArgumentException>(() => publisher.SetResponse(new Unwritable(), "order-17"));

        Assert.Contains(Secret, refusal.Message, StringComparison.Ordinal);
        var (message, logged) = Assert.Single(log.Entries, entry => entry.Message.StartsWith("Failed to publish", StringComparison.Ordinal));
        Assert.Contains("order-17", message, StringComparison.Ordinal);
        Assert.Contains($"{nameof(Unwritable)}.get_Account", logged!.ToString(), StringComparison.Ordinal);
        Assert.All(log.Entries, entry => Assert.DoesNotContain(Secret, entry.Message + entry.Exception, StringComparison.Ordinal));
    }

    public sealed class UnwritableInput
    {
        public string Account
        {
            [MethodImpl(MethodImplOptions.NoInlining)]
            get => throw new ArgumentException($"'{Secret}' has been closed.");
        }
    }

    public sealed class ScheduledFlow : IDurableFlow<UnwritableInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, UnwritableInput input) => Task.CompletedTask;
    }

    /// <summary>The same for the input that a schedule makes: nobody but the log hears of an occurrence that cannot start.</summary>
    [Fact]
    public async Task WhatASchedulesInputThrowsWhileItIsWritten_IsNotQuotedInTheLog()
    {
        var log = new CollectingLogger();
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.StartTime = new DateTimeOffset(2030, 1, 1, 0, 30, 0, TimeSpan.Zero);
            options.ConfigureServices = services => services.AddSingleton(log.For<ScheduledFlowService>());
            options.ConfigureAsyncResponse = builder => builder.WithScheduledFlow<ScheduledFlow, UnwritableInput>("hourly", "0 * * * *", _ => new UnwritableInput());
        });

        await harness.AdvanceAsync(TimeSpan.FromMinutes(31));
        await log.WaitForAsync("failed to start occurrence");

        var (_, logged) = Assert.Single(log.Entries, entry => entry.Message.Contains("failed to start occurrence", StringComparison.Ordinal));
        Assert.Contains($"{nameof(UnwritableInput)}.get_Account", logged!.ToString(), StringComparison.Ordinal);
        Assert.All(log.Entries, entry => Assert.DoesNotContain(Secret, entry.Message + entry.Exception, StringComparison.Ordinal));
    }

    private static IAsyncResponsePublisher Channel(string provider, ServiceProvider services, NpgsqlDataSource dataSource, CollectingLogger log)
    {
        var scopes = services.GetRequiredService<IServiceScopeFactory>();
        var store = new Mock<IRecoveryStateStore>().Object;
        var context = new AsyncResponseContextPropagation([]);
        switch (provider)
        {
            case "redis":
                return new RedisAsyncResponseChannel(
                    scopes, new Mock<IConnectionMultiplexer>().Object, store, Options.Create(new RedisAsyncResponseOptions()), context,
                    log.For<RedisAsyncResponseChannel>(), new Mock<IRedisChannelSubscriber>().Object);
            case "nats":
                return new NatsAsyncResponseChannel(
                    scopes, new Mock<INatsResponseChannelClient>().Object, store, Options.Create(new NatsAsyncResponseChannelOptions()), context,
                    log.For<NatsAsyncResponseChannel>());
            default:
                var options = Options.Create(new PostgreSqlAsyncResponseChannelOptions());
                return new PostgreSqlAsyncResponseChannel(
                    scopes, new PostgreSqlChannelSql(dataSource, options), store, options, context, log.For<PostgreSqlAsyncResponseChannel>());
        }
    }
}
