using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.SQS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The pages an operator copies from and acts on. The registrations they print for production keep the rules of the reference
/// pages, the checklist names only options that exist, the page about dead letters names the fields the transports write, and
/// every link leads somewhere.
/// </summary>
public sealed class Round71DocumentationTests
{
    private const string Readme = "README.md";
    private const string Examples = "docs/provider-examples.md";
    private const string Reference = "docs/configuration.md";
    private const string Checklist = "docs/before-production.md";
    private const string DeadLetters = "docs/dead-letters.md";

    private static readonly string Root = Round69FlowStoreDocsTests.FindRepoRoot();

    // ------------------------------------------------------------------ the registrations to copy

    private static readonly Dictionary<string, (string Page, string Heading, Action<Application> Register)> Samples = new()
    {
        ["Kafka"] = (Readme, "### Broker transport — Kafka", Kafka),
        ["PostgreSQL"] = (Readme, "### Everything on PostgreSQL", PostgreSql),
        ["SQL Server"] = (Readme, "### Everything on SQL Server", SqlServer),
        ["AWS"] = (Readme, "### AWS-native stack — SQS transport + durable channel", Aws),
        ["RabbitMQ transport"] = (Examples, "### RabbitMQ transport", RabbitMq),
        ["SQS transport"] = (Examples, "### AWS SQS transport", Sqs),
        ["composition"] = (Examples, "## Complete production composition", Composition)
    };

    public static TheoryData<string> SampleNames => [.. Samples.Keys];

    [Theory]
    [MemberData(nameof(SampleNames))]
    public void ThePrintedRegistration_IsTheOneBuiltHere(string sample)
    {
        var (page, heading, _) = Samples[sample];
        var printed = Regex.Replace(CSharpIn(Section(page, heading)).First().Code, @"(?m)^using [A-Z][\w.]*;\n", "");

        Assert.Equal(Squeeze(CodeOf(sample)), Squeeze(printed));

        static string Squeeze(string text) => Regex.Replace(text, @"\s+", " ").Trim();
    }

    /// <summary>
    /// With early ACK the queue has forgotten a job before it has run, and a process that dies takes every job with it that it had
    /// accepted.
    /// </summary>
    [Theory]
    [MemberData(nameof(SampleNames))]
    public void ARegistrationToCopy_KeepsAJobInItsQueueUntilItHasRun(string sample)
    {
        using var services = Build(sample);

        var transport = services.GetRequiredService<AsyncResponseTransportMarker>();
        Assert.False(transport.WorkerSubscriberUsesEarlyAck, $"{transport.WorkerAckModePath} is early ACK.");
        Assert.False(transport.ResponseSubscriberUsesEarlyAck, $"{transport.ResponseAckModePath} is early ACK.");
        Assert.False(services.GetRequiredService<DurableFlowOptions>().AllowEarlyAckWorkerSubscriber);
    }

    [Theory]
    [InlineData("RabbitMQ transport")]
    [InlineData("composition")]
    public void ARegistrationToCopy_OnRabbitMq_GivesUpWhatAlwaysFails_AndKeepsIt(string sample)
    {
        using var services = Build(sample);
        var options = services.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>().Value;

        RabbitMqMessageDispatcher.ValidateOptions(options, options.WorkerSubscriber, RabbitMqSubscriberRole.Worker);
        RabbitMqMessageDispatcher.ValidateOptions(options, options.ResponseSubscriber, RabbitMqSubscriberRole.ResponseIngress);
        Assert.Equal((5, 5), (options.WorkerSubscriber.MaxDeliveryAttempts, options.ResponseSubscriber.MaxDeliveryAttempts));
        Assert.False(string.IsNullOrEmpty(options.DeadLetterExchange) || string.IsNullOrEmpty(options.DeadLetterQueue));
    }

    [Fact]
    public void ARegistrationToCopy_OnKafka_HasConsumerGroupsOfItsOwn()
    {
        using var services = Build("Kafka");
        var options = services.GetRequiredService<IOptions<KafkaAsyncResponseTransportOptions>>().Value;

        KafkaMessageDispatcher.ValidateOptions(options, options.WorkerSubscriber, KafkaSubscriberRole.Worker);
        KafkaMessageDispatcher.ValidateOptions(options, options.ResponseSubscriber, KafkaSubscriberRole.ResponseIngress);
        var defaults = new KafkaAsyncResponseTransportOptions();
        Assert.NotEqual(defaults.WorkerConsumerGroup, options.WorkerConsumerGroup);
        Assert.NotEqual(defaults.ResponseConsumerGroup, options.ResponseConsumerGroup);
    }

    [Theory]
    [InlineData("AWS")]
    [InlineData("SQS transport")]
    public void ARegistrationToCopy_OnSqs_KeepsTheMessageOfALongJobToItself(string sample)
    {
        using var services = Build(sample);
        var options = services.GetRequiredService<IOptions<SqsAsyncResponseOptions>>().Value;

        SqsMessageDispatcher.ValidateOptions(options, options.WorkerSubscriber, SqsSubscriberRole.Worker);
        SqsMessageDispatcher.ValidateOptions(options, options.ResponseSubscriber, SqsSubscriberRole.ResponseIngress);
        Assert.Equal(TimeSpan.FromMinutes(5), options.WorkerSubscriber.VisibilityTimeout);
        Assert.Equal(TimeSpan.FromMinutes(1), options.WorkerSubscriber.VisibilityRenewalInterval);
        // Left out, a failed job would wait for what is left of the five minutes.
        Assert.Equal(TimeSpan.FromSeconds(30), options.WorkerSubscriber.RedeliveryDelay);
    }

    // The same rules for every sample of the two pages people copy from, also for one that is added later.

    [Fact]
    public void NoSample_AcknowledgesAJobBeforeItHasRun()
        => Assert.Empty(SamplesToCopy(@"UseAckAfterEnqueue\(|AllowEarlyAckWorkerSubscriber = true"));

    /// <summary>RabbitMQ's cap is 0 by default, "never give up", so without one no failed message gets to the exchange.</summary>
    [Fact]
    public void ASampleWithADeadLetterExchange_HasTheCapThatFillsIt()
        => AssertEachHas(@"DeadLetterExchange = ", "WorkerSubscriber.MaxDeliveryAttempts = 5", "ResponseSubscriber.MaxDeliveryAttempts = 5");

    /// <summary>The groups do not follow the topic prefix, and one that is renamed later runs every retained job again.</summary>
    [Fact]
    public void AKafkaSample_NamesBothConsumerGroups()
        => AssertEachHas(@"\.WithKafkaTransport\(", "WorkerConsumerGroup = ", "ResponseConsumerGroup = ");

    [Fact]
    public void AnSqsSample_RenewsTheVisibilityOfARunningJob()
        => AssertEachHas(@"\.WithSqsTransport\(", "WorkerSubscriber.VisibilityTimeout = ", "WorkerSubscriber.VisibilityRenewalInterval = ");

    /// <summary>The one server setting that matters: under any other policy a full Redis deletes registrations and jobs.</summary>
    [Theory]
    [InlineData(Readme, "### Durable recovery — Redis channel")]
    [InlineData(Examples, "### Redis channel")]
    [InlineData(Examples, "### Redis Streams transport")]
    [InlineData(Examples, "## Complete production composition")]
    public void WhereRedisIsRegistered_ThePolicyItNeedsIsNamed(string page, string heading)
        => Assert.Contains("`maxmemory-policy noeviction`", Section(page, heading), StringComparison.Ordinal);

    // ------------------------------------------------------------------------------------ the pages

    /// <summary>Every relative link of every page leads to a file, and to a heading or an anchor in it.</summary>
    [Fact]
    public void EveryLink_LeadsSomewhere()
    {
        var pages = Directory.EnumerateFiles(Root, "*.md").Concat(Directory.EnumerateFiles(Path.Combine(Root, "docs"), "*.md")).ToArray();
        var broken = new List<string>();
        var links = 0;
        foreach (var page in pages)
        {
            var text = Regex.Replace(WithoutCode(File.ReadAllText(page).ReplaceLineEndings("\n")), @"`[^`\n]*`", "");
            foreach (Match link in Regex.Matches(text, @"\]\((?<file>[^)\s#]*)(?:#(?<anchor>[^)\s]+))?(?:\s+""[^""]*"")?\)"))
            {
                var (file, anchor) = (link.Groups["file"].Value, link.Groups["anchor"].Value);
                if (Regex.IsMatch(file, "^[a-z]+:"))
                    continue;

                links++;
                var target = file.Length == 0 ? page : Path.GetFullPath(Path.Combine(Path.GetDirectoryName(page)!, file));
                if (!Path.Exists(target))
                    broken.Add($"{Path.GetRelativePath(Root, page)}: {file} does not exist");
                else if (anchor.Length > 0 && target.EndsWith(".md", StringComparison.Ordinal) && !AnchorsOf(target).Contains(anchor))
                    broken.Add($"{Path.GetRelativePath(Root, page)}: {file}#{anchor} has no such heading");
            }
        }

        Assert.True(links > 400, $"Only {links} links found in {pages.Length} pages.");
        Assert.Empty(broken);
    }

    /// <summary>
    /// The reference page has a row for every option of the engine, the flow stores, the channels and the transports. A row says in two
    /// sentences at most what the option does; the rest stands on the page that it links to.
    /// </summary>
    [Fact]
    public void TheReferencePage_HasAShortRowForEveryOption()
    {
        var rows = File.ReadLines(Path.Combine(Root, Reference))
            .Where(static line => line.StartsWith("| ", StringComparison.Ordinal))
            .Select(static line => Regex.Split(line, @"(?<!\\)\|"))
            .ToArray();
        // The first cell has the names. The parts of early ACK are set by one method, in whose row they stand.
        var named = rows.SelectMany(static cells => cells[1].Contains("UseAckAfterEnqueue", StringComparison.Ordinal) ? cells : [cells[1]])
            .SelectMany(static cell => Regex.Matches(cell, "`([^`]+)`"))
            .Select(static match => match.Groups[1].Value.Split('(')[0].Split('.')[^1])
            .ToHashSet(StringComparer.Ordinal);

        var missing = Packages.Select(static type => type.Assembly).Distinct()
            .SelectMany(static assembly => assembly.GetExportedTypes())
            .Where(static type => type.Name.EndsWith("Options", StringComparison.Ordinal))
            // A schedule's options are on the page about timers; a reply target has the names of its transport.
            .Where(static type => type != typeof(ScheduledFlowOptions) && !type.Name.EndsWith("ReplyTargetOptions", StringComparison.Ordinal))
            .SelectMany(static type => type.GetProperties(BindingFlags.Public | BindingFlags.Instance).Select(property => (type, property)))
            .Where(option => !option.property.PropertyType.Name.EndsWith("Options", StringComparison.Ordinal) && !named.Contains(option.property.Name))
            .Select(static option => $"{option.type.Name}.{option.property.Name}")
            .ToArray();
        Assert.True(missing.Length == 0, $"{Reference} has no row for {string.Join(", ", missing)}");

        var tooLong = rows.Select(static cells => cells[^2].Trim())
            .Where(static cell => Regex.Count(Regex.Replace(cell, @"\]\([^)]*\)|\d\.\d|`[^`]*`", "x"), @"[.!?](\s|$)") > 2)
            .ToArray();
        Assert.True(tooLong.Length == 0, $"{Reference} has cells of more than two sentences: {string.Join(" / ", tooLong)}");
    }

    /// <summary>An operator types these names into a configuration. Each part of a name is a type or a member of the library, or of the client it configures.</summary>
    [Theory]
    [InlineData(Checklist)]
    [InlineData(DeadLetters)]
    public void ThePagesForOperators_NameOnlyWhatExists(string page)
    {
        var known = KnownNames();
        var unknown = Regex.Matches(WithoutCode(ReadPage(page)), @"`(?<name>[A-Z][A-Za-z0-9]+(?:\.[A-Z][A-Za-z0-9]+)*)(?:\([^`]*\))?(?: = [^`]+)?`")
            .SelectMany(static match => match.Groups["name"].Value.Split('.'))
            .Where(name => name.Any(char.IsLower) && !known.Contains(name))
            .Distinct(StringComparer.Ordinal)
            .ToArray();

        Assert.Empty(unknown);
    }

    /// <summary>What tells an operator where an entry came from, as the transports write it.</summary>
    [Theory]
    [InlineData("### PostgreSQL", "PostgreSQL/PostgreSqlTransportStore.cs", "AR-DeadLetter-Source-Queue", "AR-DeadLetter-Reason")]
    [InlineData("### SQL Server", "SqlServer/SqlServerTransportStore.cs", "AR-DeadLetter-Source-Queue", "AR-DeadLetter-Reason")]
    [InlineData("### MongoDB", "MongoDB/MongoDbTransportStore.cs", "AR-DeadLetter-Source-Queue", "AR-DeadLetter-Reason", "AR-DeadLetter-Source-Id")]
    [InlineData("### Redis Streams", "Redis/RedisMessageDispatcher.cs", "sourceStream", "subscriberRole", "reason", "exceptionMessage", "payload", "correlationId")]
    [InlineData("### NATS JetStream", "NATS/NatsMessageDispatcher.cs", "AR-DeadLetter-Source-Subject", "AR-DeadLetter-Role", "AR-DeadLetter-Reason")]
    [InlineData("### RabbitMQ", "RabbitMQ/RabbitMqMessageDispatcher.cs", "AR-DeadLetter-Source-Queue", "AR-DeadLetter-Role", "AR-DeadLetter-Reason")]
    [InlineData("### Kafka", "Kafka/KafkaMessageDispatcher.cs", "sourceTopic", "subscriberRole", "reason", "exceptionMessage")]
    public void ThePageAboutDeadLetters_NamesTheFieldsOfATransport(string heading, string source, params string[] fields)
    {
        var code = File.ReadAllText(Path.Combine(Root, "src", "Transports", $"AsyncResponse.Transports.{source}"));
        var section = Section(DeadLetters, heading);

        Assert.All(fields, field =>
        {
            Assert.Contains($"\"{field}\"", code, StringComparison.Ordinal);
            Assert.Contains($"`{field}`", section, StringComparison.Ordinal);
        });
    }

    // ------------------------------------------------------------------ the samples, as they are printed

    private static void Kafka(Application builder)
    {
        // Sample: Kafka
        var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");

        builder.Services.AddAsyncResponse()
            .WithRedisChannel(options => options.KeyPrefix = "orders")
            .WithKafkaTransport(options =>
            {
                options.BootstrapServers = bootstrapServers;
                options.TopicPrefix = "orders";
                // The groups do not follow TopicPrefix. Name them before the first start: a group with a new
                // name runs every plain job again that the topic still holds.
                options.WorkerConsumerGroup = "orders-workers";
                options.ResponseConsumerGroup = "orders-responses";
                options.TopicNumPartitions = 12;
                options.CreateTopics = true;
            })
            .WithInMemoryDurableFlows();
        // Sample ends
    }

    private static void PostgreSql(Application builder)
    {
        // Sample: PostgreSQL
        var connectionString = builder.Configuration.GetConnectionString("PostgreSQL")
            ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

        builder.Services.AddAsyncResponse()
            .WithPostgreSqlChannel(options =>
                options.SchemaName = "public")
            .WithPostgreSqlTransport(options =>
                options.SchemaName = "public")
            .WithPostgreSqlDurableFlows(options =>
                options.SchemaName = "public");
        // Sample ends
    }

    private static void SqlServer(Application builder)
    {
        // Sample: SQL Server
        var connectionString = builder.Configuration.GetConnectionString("SqlServer")
            ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

        builder.Services.AddAsyncResponse()
            .WithSqlServerChannel(options =>
                options.ConnectionString = connectionString)
            .WithSqlServerTransport(options =>
                options.ConnectionString = connectionString)
            .WithSqlServerDurableFlows(options =>
                options.ConnectionString = connectionString);
        // Sample ends
    }

    private static void Aws(Application builder)
    {
        // Sample: AWS
        builder.Services.AddAsyncResponse()
            .WithRedisChannel(options => options.KeyPrefix = "orders")
            .WithSqsTransport(options =>
            {
                options.Region = "eu-central-1";
                options.WorkerQueue = "orders-worker";
                options.ResponseQueue = "orders-response";
                options.CreateQueues = true; // development; provision queues and DLQs with IaC in production
                options.MaxReceiveCount = 5;
                // Off by default: another replica then gets the message of a long job, or of a flow that waits.
                options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromMinutes(5);
                options.WorkerSubscriber.VisibilityRenewalInterval = TimeSpan.FromMinutes(1);
                options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(30); // for a failed job, not the five minutes
            })
            .WithDynamoDbDurableFlows(options =>
                options.TableName = "orders-flow-state");
        // Sample ends
    }

    private static void RabbitMq(Application builder)
    {
        // Sample: RabbitMQ transport
        var connectionString = builder.Configuration.GetConnectionString("RabbitMQ")
            ?? throw new InvalidOperationException("ConnectionStrings:RabbitMQ is required.");

        builder.Services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithRabbitMqTransport(options =>
            {
                options.ConnectionString = connectionString;
                options.WorkerExchange = "orders.worker";
                options.WorkerQueue = "orders.worker";
                options.WorkerRoutingKey = "orders.worker";
                options.ResponseExchange = "orders.response";
                options.ResponseQueue = "orders.response";
                options.ResponseRoutingKey = "orders.response";
                options.DeadLetterExchange = "orders.dead"; // without one, a message that is given up is dropped
                options.DeadLetterQueue = "orders.dead";
                options.WorkerSubscriber.MaxDeliveryAttempts = 5; // the default, 0, never gives up; needs quorum queues, see below
                options.ResponseSubscriber.MaxDeliveryAttempts = 5;
                options.DeclareTopology = true;
            })
            .WithInMemoryDurableFlows();
        // Sample ends
    }

    private static void Sqs(Application builder)
    {
        // Sample: SQS transport
        builder.Services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithSqsTransport(options =>
            {
                options.Region = "eu-central-1";
                options.WorkerQueue = "orders-worker";
                options.ResponseQueue = "orders-response";
                options.CreateQueues = true;  // convenient for development; prefer IaC in production
                options.MaxReceiveCount = 5;  // redrive to the provisioned DLQs after five receives
                // Off by default: another replica then gets the message of a long job, or of a flow that waits.
                options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromMinutes(5);
                options.WorkerSubscriber.VisibilityRenewalInterval = TimeSpan.FromMinutes(1);
                options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(30); // for a failed job, not the five minutes
            })
            .WithInMemoryDurableFlows();
        // Sample ends
    }

    private static void Composition(Application builder)
    {
        // Sample: composition
        var redisConnectionString = builder.Configuration.GetConnectionString("Redis")
            ?? throw new InvalidOperationException("ConnectionStrings:Redis is required.");
        var rabbitConnectionString = builder.Configuration.GetConnectionString("RabbitMQ")
            ?? throw new InvalidOperationException("ConnectionStrings:RabbitMQ is required.");
        var postgresConnectionString = builder.Configuration.GetConnectionString("PostgreSQL")
            ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

        builder.Services.AddSingleton<IConnectionMultiplexer>(
            _ => ConnectionMultiplexer.Connect(redisConnectionString));
        builder.Services.AddScoped<TenantProvisioningFlow>();

        builder.Services.AddAsyncResponse()
            .WithRedisChannel(options =>
            {
                options.KeyPrefix = "orders";
                options.RecoveryStateExpiry = TimeSpan.FromDays(14);
            })
            .WithRabbitMqTransport(options =>
            {
                options.ConnectionString = rabbitConnectionString;
                // All six belong to this deployment: another one bound to the same exchange and routing key
                // would get a copy of every job and response, whatever its queues are called.
                options.WorkerExchange = "orders-worker";
                options.WorkerRoutingKey = "orders-worker";
                options.WorkerQueue = "orders-worker";
                options.ResponseExchange = "orders-response";
                options.ResponseRoutingKey = "orders-response";
                options.ResponseQueue = "orders-response";
                // Without a dead-letter exchange a message that is given up is dropped, and without a cap
                // none is ever given up. The cap needs quorum queues (see below).
                options.DeadLetterExchange = "orders-dead";
                options.DeadLetterQueue = "orders-dead";
                options.WorkerSubscriber.MaxDeliveryAttempts = 5;
                options.ResponseSubscriber.MaxDeliveryAttempts = 5;
            })
            .WithPostgreSqlDurableFlows(options =>
            {
                // Above the channel's effective default waiter timeout (DefaultTimeout, else
                // RecoveryStateExpiry = 14 days above). Awaited steps are covered either way; a wait made
                // through IAsyncResponseBuilder inside a StepAsync body is not, so startup warns otherwise.
                options.StateExpiry = TimeSpan.FromDays(30);
                options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(20);
                options.ConnectionString = postgresConnectionString;
                options.SchemaName = "public";
                options.TableName = "asyncresponse_flow_state";
            });
        // Sample ends
    }

    // ------------------------------------------------------------------------------------ helpers

    /// <summary>What the samples use of the application's builder.</summary>
    private sealed class Application
    {
        /// <summary>Two samples take their Redis connection from the example before them. None of them connects here.</summary>
        public IServiceCollection Services { get; } = new ServiceCollection().AddLogging()
            .AddSingleton<IConnectionMultiplexer>(static _ => throw new InvalidOperationException("No test connects."));

        public Settings Configuration { get; } = new();
    }

    private sealed class Settings
    {
        public string? this[string key] => key == "Kafka:BootstrapServers" ? "localhost:9092" : null;

        public string? GetConnectionString(string name) => name switch
        {
            "PostgreSQL" => "Host=localhost;Username=app;Password=app",
            "SqlServer" => "Server=localhost;Database=app;User Id=app;Password=app",
            "RabbitMQ" => "amqp://app:app@localhost/",
            "Redis" => "localhost:6379",
            _ => null
        };
    }

    private sealed class TenantProvisioningFlow : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input) => Task.CompletedTask;
    }

    private static ServiceProvider Build(string sample)
    {
        var application = new Application();
        Samples[sample].Register(application);
        return application.Services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
    }

    /// <summary>The code of a sample above, from this file.</summary>
    private static string CodeOf(string sample)
    {
        var source = ReadPage($"tests/AsyncResponse.Tests/{nameof(Round71DocumentationTests)}.cs");
        var start = source.IndexOf($"// Sample: {sample}\n", StringComparison.Ordinal);
        Assert.True(start >= 0, $"This file has no sample '{sample}'.");
        start = source.IndexOf('\n', start);
        return source[start..source.IndexOf("// Sample ends", start, StringComparison.Ordinal)];
    }

    private static string ReadPage(string page) => File.ReadAllText(Path.Combine(Root, page)).ReplaceLineEndings("\n");

    /// <summary>The page with everything between code fences blank, so that no line of code passes for a heading or a link.</summary>
    private static string WithoutCode(string text)
        => Regex.Replace(text, "(?ms)^```.*?^```", static fence => Regex.Replace(fence.Value, "[^\n]", " "));

    /// <summary>What stands under <paramref name="heading"/>, up to the next heading of its level or a higher one.</summary>
    private static string Section(string page, string heading)
    {
        var text = ReadPage(page);
        var prose = WithoutCode(text);
        var start = prose.IndexOf($"\n{heading}\n", StringComparison.Ordinal);
        Assert.True(start >= 0, $"{page} has no heading '{heading}'.");
        start += heading.Length + 2;
        var next = Regex.Match(prose[start..], $"(?m)^#{{1,{heading.IndexOf(' ')}}} ");
        return next.Success ? text.Substring(start, next.Index) : text[start..];
    }

    private static IEnumerable<(int Index, string Code)> CSharpIn(string text)
        => Regex.Matches(text, "(?ms)^```csharp\n(?<code>.*?)^```").Select(static block => (block.Index, block.Groups["code"].Value));

    /// <summary>The samples of the two pages people copy from in which <paramref name="pattern"/> occurs, each with its place.</summary>
    private static (string Where, string Code)[] SamplesToCopy(string pattern)
        =>
        [
            .. from page in new[] { Readme, Examples }
               let text = ReadPage(page)
               from sample in CSharpIn(text)
               where Regex.IsMatch(sample.Code, pattern)
               select ($"{page}:{text.AsSpan(0, sample.Index).Count('\n') + 1}", sample.Code)
        ];

    private static void AssertEachHas(string pattern, params string[] settings)
    {
        var samples = SamplesToCopy(pattern);
        Assert.NotEmpty(samples);
        Assert.Empty(
            from sample in samples
            from setting in settings
            where !sample.Code.Contains(setting, StringComparison.Ordinal)
            select $"{sample.Where} lacks {setting}");
    }

    /// <summary>The anchors GitHub gives the headings of a page, and those the page sets itself.</summary>
    private static HashSet<string> AnchorsOf(string file)
    {
        var text = WithoutCode(File.ReadAllText(file).ReplaceLineEndings("\n"));
        var anchors = Regex.Matches(text, "(?:id|name)=\"(?<anchor>[^\"]+)\"").Select(static match => match.Groups["anchor"].Value).ToHashSet(StringComparer.Ordinal);
        var seen = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (Match heading in Regex.Matches(text, @"(?m)^#{1,6} +(?<title>.*?) *$"))
        {
            var title = Regex.Replace(heading.Groups["title"].Value, @"\[(?<text>[^\]]*)\]\([^)]*\)", "${text}").Replace("`", "", StringComparison.Ordinal);
            var anchor = string.Concat(title.ToLowerInvariant().Where(static c => char.IsLetterOrDigit(c) || c is ' ' or '-' or '_')).Replace(' ', '-');
            seen[anchor] = seen.TryGetValue(anchor, out var times) ? times + 1 : 0;
            anchors.Add(seen[anchor] == 0 ? anchor : $"{anchor}-{seen[anchor]}");
        }

        return anchors;
    }

    /// <summary>The public types and members of the library, and of the clients whose settings the pages name.</summary>
    private static HashSet<string> KnownNames()
    {
        var names = Packages.Append(typeof(NatsOpts)).Append(typeof(ConfigurationOptions)).Select(static type => type.Assembly).Distinct()
            .SelectMany(static assembly => assembly.GetExportedTypes())
            .SelectMany(static type => type.GetMembers(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static).Select(static member => member.Name).Append(type.Name))
            .ToHashSet(StringComparer.Ordinal);

        // How the transports write the role of a dead letter.
        names.UnionWith([nameof(KafkaSubscriberRole.Worker), nameof(KafkaSubscriberRole.ResponseIngress)]);
        names.UnionWith(NamesOfOthers);
        return names;
    }

    /// <summary>One type of each package: that loads its assembly, where its extension methods live as well.</summary>
    private static readonly Type[] Packages =
    [
        typeof(IAsyncResponseBuilder),
        typeof(DurableFlowOptions),
        typeof(AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseChannelOptions),
        typeof(AsyncResponse.Channels.NATS.NatsAsyncResponseChannelOptions),
        typeof(AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseChannelOptions),
        typeof(AsyncResponse.Channels.Redis.RedisAsyncResponseOptions),
        typeof(AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseChannelOptions),
        typeof(AsyncResponse.DurableFlows.Cosmos.CosmosDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.DynamoDB.DynamoDbDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.EFCore.EFCoreDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.MongoDB.MongoDbDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.MySql.MySqlDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.Oracle.OracleDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.PostgreSQL.PostgreSqlDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.Sqlite.SqliteDurableFlowOptions),
        typeof(AsyncResponse.DurableFlows.SqlServer.SqlServerDurableFlowOptions),
        typeof(AsyncResponse.Transports.AzureServiceBus.AzureServiceBusAsyncResponseOptions),
        typeof(AsyncResponse.Transports.GooglePubSub.GooglePubSubAsyncResponseOptions),
        typeof(KafkaAsyncResponseTransportOptions),
        typeof(AsyncResponse.Transports.MongoDB.MongoDbAsyncResponseTransportOptions),
        typeof(AsyncResponse.Transports.NATS.NatsAsyncResponseTransportOptions),
        typeof(AsyncResponse.Transports.PostgreSQL.PostgreSqlAsyncResponseTransportOptions),
        typeof(RabbitMqAsyncResponseOptions),
        typeof(AsyncResponse.Transports.Redis.RedisAsyncResponseTransportOptions),
        typeof(AsyncResponse.Transports.SqlServer.SqlServerAsyncResponseTransportOptions),
        typeof(SqsAsyncResponseOptions)
    ];

    /// <summary>Names of the servers and their clients, and of packages that this project does not reference.</summary>
    private static readonly string[] NamesOfOthers =
    [
        "HostOptions", // Microsoft.Extensions.Hosting
        "DefaultMessageTimeToLive", "MaxDeliveryCount", "ServiceBusClient", "DeadLetterReason", "DeadLetterErrorDescription", "AsyncResponseUnsupportedBody", // Azure Service Bus
        "DeadLetterPolicy", "RetryPolicy", "CloudPubSubDeadLetterSourceSubscription", // Google Pub/Sub
        "UseAffectedRows", // MySqlConnector
        "OracleConfiguration",
        "DefaultTimeToLive", // Azure Cosmos DB
        "MaxErrorRetry" // AWS SDK
    ];
}
