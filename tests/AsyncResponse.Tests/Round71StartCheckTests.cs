using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.Redis;
using AsyncResponse.Transports.SQS;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// What the check at the start of the host tells an operator about a setup that works until the first restart, until
/// there is a second replica, or for no response that a partner sends: it starts, with one warning for each.
/// </summary>
public sealed class Round71StartCheckTests
{
    /// <summary>The ledgers are there after a restart and the wake-ups are not, so every run in flight stands still.</summary>
    [Theory]
    [InlineData("SQLite", "SqliteFlowStateStore")]
    [InlineData("PostgreSQL", "PostgreSqlFlowStateStore")]
    public async Task AStoreThatOutlivesTheWakeUpsOfItsRuns_IsWarnedAbout(string store, string named)
    {
        var lines = await StartAsync(builder =>
        {
            builder.WithInMemoryChannel().WithInMemoryTransport();
            _ = store == "SQLite"
                ? builder.WithSqliteDurableFlows(options => options.ConnectionString = "Data Source=r71.db")
                : builder.WithPostgreSqlDurableFlows();
        });

        var (level, line) = Assert.Single(lines);
        Assert.Equal(LogLevel.Warning, level);
        Assert.Contains(named, line, StringComparison.Ordinal);
        Assert.Contains("in-memory transport", line, StringComparison.Ordinal);
        Assert.Contains("ResumeAsync", line, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ASetupThatLivesInOneProcessAltogether_StartsWithoutAWord()
        => Assert.Empty(await StartAsync(builder => builder.WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows()));

    [Fact]
    public async Task ASetupThatOutlivesTheProcessAltogether_StartsWithoutAWord()
        => Assert.Empty(await StartAsync(builder => builder
            .WithRedisChannel()
            .WithRedisTransport(static _ => { })
            .WithSqliteDurableFlows(options => options.ConnectionString = "Data Source=r71.db")));

    /// <summary>
    /// An application that brings a transport of its own registers the in-memory one next to it, or it could not start. What counts is
    /// the one that takes the jobs.
    /// </summary>
    [Theory]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    public async Task ATransportOfTheApplicationsOwn_IsNotTakenForTheInMemoryOne(bool own, int warnings)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        if (own)
            services.AddSingleton<IWorkerTransport>(new DurableFlowContextTestSupport.RecordingTransport());
        services.AddSingleton<OwnStore>();
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithDurableFlows<OwnStore>();
        await using var provider = services.BuildServiceProvider();

        Assert.Equal(warnings, (await StartAsync(provider, provider)).Count);
    }

    private sealed class OwnStore() : DurableFlowContextTestSupport.DelegatingFlowStateStore(new InMemoryFlowStateStore());

    /// <summary>A test decides itself what a restart leaves, and its flow store is the one in memory.</summary>
    [Fact]
    public async Task TheTestingKit_StartsWithoutAWord()
    {
        var log = new CapturingLogger<AsyncResponseStartupValidator>();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options => options.ConfigureServices = services =>
            services.AddSingleton<ILogger<AsyncResponseStartupValidator>>(log));

        Assert.DoesNotContain(log.Entries, entry => entry.Level >= LogLevel.Warning);
    }

    /// <summary>
    /// Any replica may take a response, and only the one that waits for it can use it. That is all right for as long as there
    /// is one, so it is a warning.
    /// </summary>
    [Theory]
    [InlineData("PostgreSQL")]
    [InlineData("SqlServer")]
    [InlineData("MongoDB")]
    [InlineData("Kafka")]
    [InlineData("RabbitMQ")]
    [InlineData("Redis")]
    [InlineData("NATS")]
    [InlineData("AzureServiceBus")]
    [InlineData("GooglePubSub")]
    [InlineData("SQS")]
    public async Task TheInMemoryChannelBehindABroker_IsWarnedAbout(string transport)
    {
        var lines = await StartAsync(builder => Register(builder.WithInMemoryChannel(), transport).WithInMemoryDurableFlows());

        var (level, line) = Assert.Single(lines);
        Assert.Equal(LogLevel.Warning, level);
        Assert.Contains("in-memory channel", line, StringComparison.Ordinal);
        Assert.Contains("second replica", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// A named reply target is an address and nothing more: the remote system answers there, and this host does not look. The one
    /// called "own" leads to where it does look.
    /// </summary>
    [Theory]
    [InlineData("PostgreSQL", "partner-responses")]
    [InlineData("SqlServer", "partner-responses")]
    [InlineData("MongoDB", "partner-responses")]
    [InlineData("Kafka", "partner-responses")]
    [InlineData("RabbitMQ", "partner-exchange:partner-key")]
    [InlineData("Redis", "partner-responses")]
    [InlineData("NATS", "partner-responses")]
    [InlineData("AzureServiceBus", "partner-responses")]
    [InlineData("GooglePubSub", "projects/partner-project/topics/partner-responses")]
    [InlineData("SQS", "partner-responses")]
    public async Task AReplyTargetThatThisHostDoesNotRead_IsNamed(string transport, string address)
    {
        var lines = await StartAsync(builder => Register(builder.WithRedisChannel(), transport, withReplyTargets: true).WithInMemoryDurableFlows());

        var (level, line) = Assert.Single(lines);
        Assert.Equal(LogLevel.Warning, level);
        Assert.Contains($"'partner' ({address})", line, StringComparison.Ordinal);
        Assert.Contains("HandleResponseMessageAsync", line, StringComparison.Ordinal);
        Assert.DoesNotContain("'own'", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// The list is made before anything has looked at the options. What is wrong with those is for their own check to say, in its own
    /// words, and a target without an address is refused when a wait asks for it.
    /// </summary>
    [Fact]
    public async Task OptionsThatAreNoGood_DoNotKeepTheListFromBeingMade()
        => Assert.DoesNotContain(
            await StartAsync(builder => builder
                .WithRedisChannel()
                .WithRabbitMqTransport(static options =>
                {
                    options.ReplyTargets["no key"] = new RabbitMqReplyTargetOptions { Exchange = "partner-exchange" };
                    options.ReplyTargets["nothing"] = null!;
                    options.ResponseExchange = null!;
                })
                .WithInMemoryDurableFlows()),
            static line => line.Message.Contains("reply target", StringComparison.Ordinal));

    /// <inheritdoc cref="OptionsThatAreNoGood_DoNotKeepTheListFromBeingMade"/>
    [Fact]
    public async Task ATargetIsNamed_AlsoWhereTheOwnQueueIsNot()
        => Assert.Contains("'partner' (partner-responses)", Assert.Single(await StartAsync(builder => builder
            .WithRedisChannel()
            .WithSqsTransport(static options =>
            {
                options.ResponseQueue = null!;
                options.AddReplyTarget("partner", "partner-responses");
            })
            .WithInMemoryDurableFlows())).Message, StringComparison.Ordinal);

    /// <summary>
    /// What the options cannot tell: the topic behind the subscription that is read, and what an operator has bound to the queue. The
    /// second one can say so in the target.
    /// </summary>
    [Fact]
    public async Task ATargetThatMayWellBeRead_IsNotNamed()
    {
        Assert.Empty(await StartAsync(builder => builder
            .WithRedisChannel()
            .WithGooglePubSubTransport(static options =>
            {
                options.ProjectId = "own-project";
                options.ResponseSubscriptionId = "responses-of-this-service";
                options.AddReplyTarget("partner", "own-project", "responses");
            })
            .WithInMemoryDurableFlows()));
        Assert.Empty(await StartAsync(builder => builder
            .WithRedisChannel()
            .WithRabbitMqTransport(static options => options.ReplyTargets["partner"] = new RabbitMqReplyTargetOptions
            {
                Exchange = "partner-exchange",
                RoutingKey = "partner-key",
                Queue = options.ResponseQueue
            })
            .WithInMemoryDurableFlows()));
    }

    private static async Task<IReadOnlyList<(LogLevel Level, string Message)>> StartAsync(Action<AsyncResponseRegistrationBuilder> register)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        register(services.AddAsyncResponse());
        await using var provider = services.BuildServiceProvider();

        // Without the container: it would build the store and the channel, which look for their servers.
        return await StartAsync(provider, container: null);
    }

    private static async Task<IReadOnlyList<(LogLevel Level, string Message)>> StartAsync(IServiceProvider provider, IServiceProvider? container)
    {
        var log = new CapturingLogger<AsyncResponseStartupValidator>();
        await new AsyncResponseStartupValidator(
            provider.GetServices<AsyncResponseChannelMarker>(),
            provider.GetServices<AsyncResponseTransportMarker>(),
            provider.GetServices<AsyncResponseDurableFlowStoreMarker>(),
            provider.GetRequiredService<IOptions<AsyncResponseOptions>>(),
            provider.GetServices<DurableFlowOptions>(),
            log,
            _observerAudit: null,
            container).StartAsync(CancellationToken.None);
        return log.Entries;
    }

    private static AsyncResponseRegistrationBuilder Register(AsyncResponseRegistrationBuilder builder, string transport, bool withReplyTargets = false)
    {
        return transport switch
        {
            "PostgreSQL" => builder.WithPostgreSqlTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? options.ResponseQueue : "partner-responses"))),
            "SqlServer" => builder.WithSqlServerTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? options.ResponseQueue : "partner-responses"))),
            "MongoDB" => builder.WithMongoDbTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? options.ResponseQueue : "partner-responses"))),
            "Kafka" => builder.WithKafkaTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? "asyncresponse.transport.response" : "partner-responses"))),
            "RabbitMQ" => builder.WithRabbitMqTransport(options => Targets((name, own) => options.AddReplyTarget(
                name, own ? options.ResponseExchange : "partner-exchange", own ? options.ResponseRoutingKey : "partner-key"))),
            "Redis" => builder.WithRedisTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? "asyncresponse:transport:response" : "partner-responses"))),
            "NATS" => builder.WithNatsTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? "asyncresponse.transport.response" : "partner-responses"))),
            // The names of queues there are not case-sensitive.
            "AzureServiceBus" => builder.WithAzureServiceBusTransport(options => Targets((name, own) => options.AddReplyTarget(name, own ? options.ResponseQueue.ToUpperInvariant() : "partner-responses"))),
            "GooglePubSub" => builder.WithGooglePubSubTransport(options =>
            {
                options.ProjectId = "own-project";
                options.ResponseTopicId = "responses";
                Targets((name, own) => options.AddReplyTarget(name, own ? "own-project" : "partner-project", own ? "responses" : "partner-responses"));
            }),
            // A partner in another account needs the URL of the queue that this host knows by its name.
            "SQS" => builder.WithSqsTransport(options => Targets((name, own) => options.AddReplyTarget(
                name, own ? $"https://sqs.eu-west-1.amazonaws.com/123456789012/{options.ResponseQueue}" : "partner-responses"))),
            _ => throw new ArgumentOutOfRangeException(nameof(transport), transport, "Unknown transport case.")
        };

        void Targets(Func<string, bool, object> add)
        {
            if (!withReplyTargets)
                return;

            add("own", true);
            add("partner", false);
        }
    }
}
