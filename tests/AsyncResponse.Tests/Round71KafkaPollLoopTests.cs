using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Kafka subscribers from their start on: when they take the first job, which client settings the start refuses, and what
/// an operator learns of brokers that are away, of messages that Kafka has deleted, and of flows that hold their partitions.
/// </summary>
public sealed class Round71KafkaPollLoopTests
{
    private const string Topic = "workers";
    private const string Responses = "responses";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------- the first job ----------

    [Fact]
    public async Task AJobPublishedBeforeTheHostHasStarted_DoesNotRunWhileALaterServiceIsStillStarting()
    {
        // The host starts its services one after the other. When a later one fails, the process ends in the middle of the
        // jobs taken by then, and Kafka counts nothing: a broken deploy would run each of them once more at every restart.
        var jobs = new FakeKafkaConsumerClient();
        jobs.Enqueue(KafkaTestData.Message(Topic, offset: 10, "job"));
        var responses = new FakeKafkaConsumerClient();
        responses.Enqueue(KafkaTestData.Message(Responses, offset: 20, "response"));
        var late = new LateService();
        var ranAfterIt = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var answered = NewSignal();
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton<IKafkaConsumerClientFactory>(new ConsumerPerRole(jobs, responses));
        builder.Services.AddSingleton<IKafkaProducerClient>(new FakeKafkaProducerClient());
        builder.Services.AddSingleton<IKafkaAdminClient>(new FakeKafkaAdminClient());
        builder.Services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithKafkaTransport(options =>
        {
            options.BootstrapServers = "localhost:9092";
            options.WorkerTopic = Topic;
            options.ResponseTopic = Responses;
        });
        builder.Services.AddSingleton<IAsyncResponseIngress>(new DelegateIngress(
            _ =>
            {
                ranAfterIt.TrySetResult(late.HasStarted);
                return Task.CompletedTask;
            },
            _ =>
            {
                answered.TrySetResult();
                return Task.CompletedTask;
            }));
        builder.Services.AddHostedService(_ => late);
        using var host = builder.Build();

        var starting = host.StartAsync();
        await late.IsStarting.WaitAsync(HangGuard);
        await answered.Task.WaitAsync(HangGuard); // responses are received from the start
        var states = host.Services.GetRequiredService<SubscriberStates>();
        await KafkaTestData.WaitUntilAsync(() => states.All.Any(state => state is { Role: "worker", Condition: SubscriberCondition.Paused }), HangGuard);
        Assert.Equal(1, jobs.PendingMessages);
        late.Go();

        await starting.WaitAsync(HangGuard);
        Assert.True(await ranAfterIt.Task.WaitAsync(HangGuard), "the job ran while the application was still starting");
        await host.StopAsync().WaitAsync(HangGuard);
    }

    // ---------- settings that no client can be built with ----------

    [Theory]
    [InlineData("acks", "1", "enable.idempotence")]
    [InlineData("max.in.flight", "10", "max.in.flight")]
    [InlineData("sasl.mechanism", "PLAIN", "sasl.username")]
    [InlineData("ssl.ca.location", "/no/such/ca.pem", "ssl.ca.location")]
    public async Task TheStartFails_WhenNoProducerCanBeBuiltWithItsSettings(string setting, string value, string named)
    {
        // Where another service publishes the jobs, the first thing this producer is needed for is a dead letter.
        var options = NewOptions(options => options.ConfigureProducer = config => Set(config, setting, value));
        using var producer = new KafkaProducerClientAdapter(options);
        using var subscriber = CreateWorkerSubscriber(new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()), options, producer);

        var refused = await StartAndStopAsync(subscriber);

        Assert.NotNull(refused);
        Assert.Contains("ConfigureProducer", refused.Message, StringComparison.Ordinal);
        Assert.Contains(named, refused.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("group.protocol", "consumer", "session.timeout.ms")]
    [InlineData("fetch.max.bytes", "100000", "fetch.max.bytes")]
    [InlineData("ssl.ca.location", "/no/such/ca.pem", "ssl.ca.location")]
    public async Task TheStartFails_WhenNoConsumerCanBeBuiltWithItsSettings(string setting, string value, string named)
    {
        var options = NewOptions(options => options.ConfigureConsumer = config =>
        {
            if (setting == "group.protocol")
                config.SessionTimeoutMs = 45_000;
            Set(config, setting, value);
        });
        using var subscriber = CreateWorkerSubscriber(new KafkaConsumerClientFactory(options), options);

        var refused = await StartAndStopAsync(subscriber);

        Assert.NotNull(refused);
        Assert.Contains("ConfigureConsumer", refused.Message, StringComparison.Ordinal);
        Assert.Contains(named, refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheStartFails_WhenNoAdminClientCanBeBuiltWithItsSettings()
    {
        var options = NewOptions(options =>
        {
            options.CreateTopics = true;
            options.ConfigureAdminClient = config => Set(config, "ssl.ca.location", "/no/such/ca.pem");
        });
        using var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()), options, admin: new KafkaAdminClientAdapter(options));

        var refused = await StartAndStopAsync(subscriber);

        Assert.NotNull(refused);
        Assert.Contains("ConfigureAdminClient", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AProducerHookThatFailsForNow_FailsNoStart_AndThePublishThatFindsItWorkingGoesThrough()
    {
        using var cluster = new Round68KafkaTests.MockCluster();
        cluster.CreateTopic(Topic, partitions: 1);
        var isUp = false;
        var options = cluster.TransportOptions();
        options.WorkerTopic = Topic;
        options.CreateTopics = false;
        options.ConfigureProducer = _ =>
        {
            if (!isUp)
                throw new InvalidOperationException("the secret store is not up yet");
        };
        using var producer = new KafkaProducerClientAdapter(options);
        using var subscriber = CreateWorkerSubscriber(new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()), options, producer);
        Assert.Null(await StartAndStopAsync(subscriber));

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => producer.PublishAsync(Topic, null, [1], [], CancellationToken.None));
        Assert.Contains("secret store", refused.Message, StringComparison.Ordinal);

        isUp = true;
        Assert.Equal(0, (await producer.PublishAsync(Topic, null, [1], [], CancellationToken.None).WaitAsync(HangGuard)).Offset);
    }

    // ---------- what the client has to say ----------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WhatTheClientLogs_ReachesTheApplication(bool asProducer)
    {
        // By itself it writes to stderr, where a line has no level. The one that this waits for names the client's own option,
        // and is written whenever a client is built.
        var log = new Round69KafkaTests.LevelLogger();
        var options = NewOptions(options =>
        {
            options.BootstrapServers = "127.0.0.1:1";
            options.ConfigureProducer = config => config.Debug = "conf";
            options.ConfigureConsumer = config => config.Debug = "conf";
        });
        using var producer = new KafkaProducerClientAdapter(options, log);
        if (asProducer)
            _ = producer.PublishAsync(Topic, null, [1], [], CancellationToken.None);
        else
            new KafkaConsumerClientFactory(options, log).Create(KafkaSubscriberRole.Worker).Dispose();

        await KafkaTestData.WaitUntilAsync(() => log.Entries.Any(entry => entry.Level == LogLevel.Debug && entry.Message.Contains("(CONF)", StringComparison.Ordinal)), HangGuard);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MessagesThatKafkaHasDeletedUnhandled_AreNamedInTheLog(bool whileThePartitionStoodStill)
    {
        // The real client over librdkafka's mock cluster, which keeps five megabytes of a partition. First a partition that
        // stands still behind a long job, then a group that was away.
        using var cluster = new Round68KafkaTests.MockCluster();
        cluster.CreateTopic(Topic, partitions: 1);
        var log = new Round69KafkaTests.LevelLogger();
        var options = NewOptions(options =>
        {
            options.BootstrapServers = cluster.TransportOptions().BootstrapServers;
            options.OffsetCommitInterval = TimeSpan.FromMilliseconds(100);
            options.ConfigureConsumer = config => config.SessionTimeoutMs = 6_000; // the mock cluster makes the next member wait for as long
        });
        using var producer = new KafkaProducerClientAdapter(options);
        var handled = new ConcurrentQueue<string>();
        var firstRuns = NewSignal();
        var firstEnds = NewSignal();
        KafkaWorkerSubscriber NewSubscriber() => CreateWorkerSubscriber(
            new KafkaConsumerClientFactory(options, log),
            options,
            producer,
            handle: async job =>
            {
                handled.Enqueue(job[..Math.Min(job.Length, 5)]);
                if (job != "first")
                    return;
                firstRuns.TrySetResult();
                await firstEnds.Task;
            },
            logger: log);
        async Task PublishAsync(string job) => await producer.PublishAsync(Topic, null, System.Text.Encoding.UTF8.GetBytes(job), [], CancellationToken.None).WaitAsync(HangGuard);
        async Task PublishMoreThanThePartitionKeepsAsync()
        {
            for (var i = 0; i < 8; i++)
                await PublishAsync(new string('x', 900_000));
        }

        using (var subscriber = NewSubscriber())
        {
            await PublishAsync("first");
            await subscriber.StartAsync(CancellationToken.None);
            await firstRuns.Task.WaitAsync(HangGuard);
            if (whileThePartitionStoodStill)
                await PublishMoreThanThePartitionKeepsAsync();
            firstEnds.SetResult();
            await KafkaTestData.WaitUntilAsync(() => handled.Count > (whileThePartitionStoodStill ? 1 : 0), HangGuard);
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard); // commits what it has handled
        }

        if (!whileThePartitionStoodStill)
        {
            await PublishMoreThanThePartitionKeepsAsync();
            using var next = NewSubscriber();
            await next.StartAsync(CancellationToken.None);
            await KafkaTestData.WaitUntilAsync(() => handled.Count > 1, HangGuard);
            await next.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        var lost = Assert.Single(log.Entries, entry => entry.Message.Contains("had not handled", StringComparison.Ordinal));
        Assert.Equal(LogLevel.Error, lost.Level);
        Assert.Contains($"{Topic}[0]", lost.Message, StringComparison.Ordinal);
        Assert.Contains("offsets 1 to ", lost.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, 6, 6, 1L)] // offsets 1 to 5 are gone
    [InlineData(true, 0, 6, null)] // they are not, but were no messages: the markers of a transaction
    [InlineData(false, 6, 6, null)] // the client has not looked for an offset in vain
    public void AGapBehindTheLastMessage_IsALoss_WhenThePartitionBeginsBehindIt(bool clientWentElsewhere, long beginning, long offset, long? expected)
    {
        var (adapter, client, _) = NewAdapter();
        client.Setup(c => c.GetWatermarkOffsets(It.IsAny<TopicPartition>())).Returns(new WatermarkOffsets(beginning, 100));
        Assert.Null(Poll(adapter, client, offset: 0)!.DeletedFrom);

        if (clientWentElsewhere)
            adapter.OnOffsetReset();

        Assert.Equal(expected, Poll(adapter, client, offset)!.DeletedFrom);
        Assert.Null(Poll(adapter, client, offset + 1)!.DeletedFrom);
        client.Verify(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>()), Times.Never);
    }

    [Theory]
    [InlineData(6, 2L, 2L)] // the group was at 2 when it was here last
    [InlineData(6, 6L, null)]
    [InlineData(6, null, null)] // a new group begins at the oldest message by itself
    [InlineData(8, 2L, null)] // not the oldest message, so somebody has committed it
    public void TheFirstMessageOfAnAssignment_IsComparedWithWhatTheGroupHasCommitted(long offset, long? committed, long? expected)
    {
        var (adapter, client, _) = NewAdapter();
        client.Setup(c => c.GetWatermarkOffsets(It.IsAny<TopicPartition>())).Returns(new WatermarkOffsets(6, 100));
        client.Setup(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>()))
            .Returns([new TopicPartitionOffset(Topic, new Partition(0), committed is { } known ? new Offset(known) : Offset.Unset)]);
        adapter.OnOffsetReset();

        Assert.Equal(expected, Poll(adapter, client, offset)!.DeletedFrom);
    }

    [Fact]
    public void AQuestionThatTheBrokersDoNotAnswer_IsNotRepeatedForEveryPartition()
    {
        // Each one holds the poll thread for a second.
        var (adapter, client, _) = NewAdapter();
        client.Setup(c => c.GetWatermarkOffsets(It.IsAny<TopicPartition>())).Returns(new WatermarkOffsets(6, 100));
        client.Setup(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>())).Throws(new KafkaException(new Error(ErrorCode.Local_TimedOut)));
        adapter.OnOffsetReset();

        for (var partition = 0; partition < 5; partition++)
            Assert.Null(Poll(adapter, client, offset: 6, partition)!.DeletedFrom);

        client.Verify(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>()), Times.Once);
    }

    // ---------- whether the brokers serve a subscriber ----------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AConsumerThatHasLostItsBrokers_LooksWhetherOneIsBack(bool aMessageComesFirst)
    {
        var (adapter, client, clock) = NewAdapter();
        var isUp = false;
        client.Setup(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>()))
            .Returns(() => isUp ? new List<TopicPartitionOffset>() : throw new KafkaException(new Error(ErrorCode.Local_TimedOut)));
        Assert.Null(Poll(adapter, client, offset: null));
        Assert.Null(adapter.IsServed); // nobody has answered yet
        adapter.OnPartitionsAssigned([]); // the others have all partitions
        Assert.True(adapter.IsServed);

        adapter.OnError(new Error(ErrorCode.Local_Transport)); // one connection
        Assert.True(adapter.IsServed);
        adapter.OnError(new Error(ErrorCode.Local_AllBrokersDown));
        Assert.False(adapter.IsServed);

        // A poll brings nothing, as from a quiet topic. Asking takes a second, so that is done now and then.
        Poll(adapter, client, offset: null);
        client.Verify(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>()), Times.Never);
        clock.Advance(TimeSpan.FromMinutes(4));
        Poll(adapter, client, offset: null);
        Assert.False(adapter.IsServed);
        Assert.Equal(TimeSpan.FromMinutes(4), adapter.WithoutBrokersFor);

        isUp = true;
        Poll(adapter, client, offset: null);
        Assert.False(adapter.IsServed); // has asked a moment ago
        if (!aMessageComesFirst)
            clock.Advance(TimeSpan.FromSeconds(10));
        Poll(adapter, client, offset: aMessageComesFirst ? 1 : null);
        Assert.True(adapter.IsServed);
        Assert.Equal(TimeSpan.Zero, adapter.WithoutBrokersFor);
    }

    [Theory]
    [InlineData(1, LogLevel.Warning)] // every restart of a broker
    [InlineData(3, LogLevel.Error)]
    public void AnErrorOfAConsumer_IsAnAlarm_OnceItHasBeenWithoutBrokersForMinutes(int minutes, LogLevel expected)
    {
        var log = new Round69KafkaTests.LevelLogger();
        var factory = new KafkaConsumerClientFactory(NewOptions(), log);

        factory.OnConsumerError("client-a#consumer-1", KafkaSubscriberRole.Worker, new Error(ErrorCode.Local_AllBrokersDown, "1/1 brokers are down"), TimeSpan.FromMinutes(minutes));

        Assert.Equal(expected, Assert.Single(log.Entries).Level);
    }

    [Fact]
    public void ALineOfTheClient_KeepsItsLevel_AndComesOnceAMinute()
    {
        var log = new Round69KafkaTests.LevelLogger();
        var clientLog = new KafkaClientLog(log);
        (SyslogLevel, string, LogLevel, int)[] kinds =
        [
            (SyslogLevel.Critical, "FATAL", LogLevel.Critical, 1),
            (SyslogLevel.Error, "COMMITFAIL", LogLevel.Error, 1),
            (SyslogLevel.Error, "FAIL", LogLevel.Debug, 1), // the error callback says it as well
            (SyslogLevel.Warning, "OFFSET", LogLevel.Warning, 1),
            (SyslogLevel.Info, "SESSTMOUT", LogLevel.Information, 1),
            (SyslogLevel.Debug, "CGRP", LogLevel.Debug, 3) // whoever has asked for these wants them all
        ];
        foreach (var (level, facility, _, _) in kinds)
        {
            for (var i = 0; i < 3; i++)
                clientLog.Write("producer", new LogMessage("client-a#producer-1", level, facility, $"line {i}\r\nforged"));
        }

        Assert.Equal(kinds.SelectMany(kind => Enumerable.Repeat((kind.Item3, $"Kafka producer ({kind.Item2})"), kind.Item4)), log.Entries.Select(entry => (entry.Level, entry.Message.Split(':')[0])));
        Assert.All(log.Entries, entry => Assert.DoesNotContain('\n', entry.Message));
    }

    [Fact]
    public async Task ASubscriber_SaysWhetherItsBrokersServeIt()
    {
        var consumer = new FakeKafkaConsumerClient { IsServed = null };
        var states = new SubscriberStates();
        using var host = new StartingHost();
        using var subscriber = CreateWorkerSubscriber(new FakeKafkaConsumerClientFactory(consumer), NewOptions(), states: states, host: host);

        await subscriber.StartAsync(CancellationToken.None);
        await StateIsAsync(states, SubscriberCondition.Paused); // on purpose
        host.HasStarted();

        // A poll does not fail without a broker, and brings nothing, like one of an idle topic.
        await KafkaTestData.WaitUntilAsync(() => consumer.ConsumeCalls > 3, HangGuard);
        Assert.NotEqual(SubscriberCondition.Receiving, Assert.Single(states.All).Condition);
        consumer.IsServed = false;
        await StateIsAsync(states, SubscriberCondition.Failing);
        consumer.IsServed = true;
        await StateIsAsync(states, SubscriberCondition.Receiving);

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Empty(states.All);
    }

    [Fact]
    public async Task ASubscriberWithoutBrokers_IsNotTakenForAQuietOne()
    {
        // The real client. Every connection is refused, and no poll says so.
        var options = NewOptions(options => options.BootstrapServers = "127.0.0.1:1");
        var states = new SubscriberStates();
        using var subscriber = CreateWorkerSubscriber(new KafkaConsumerClientFactory(options, NullLogger.Instance), options, states: states);

        await subscriber.StartAsync(CancellationToken.None);
        await StateIsAsync(states, SubscriberCondition.Failing);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task AFlowThatWaits_IsCounted()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, 0, 10, "waits"));
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, 1, 20, "works"));
        var states = new SubscriberStates();
        var ends = NewSignal();
        using var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClientFactory(consumer),
            NewOptions(),
            states: states,
            handle: async job =>
            {
                if (job == "waits")
                    DeliverySlot.Current?.Leave();
                await ends.Task;
            });

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.IsPartitionPaused(1) && states.All.Single().CountWaitingFlows?.Invoke() == 1, HangGuard);
        ends.SetResult();
        await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 2 && states.All.Single().CountWaitingFlows?.Invoke() == 0, HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    // ---------- flows that hold their partitions ----------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWorkerWithDurableFlows_SaysAtItsStart_WhatTheyDoToTheJobsBesideThem(bool hasFlows)
    {
        var log = new Round69KafkaTests.LevelLogger();
        using var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()), NewOptions(), logger: log, flows: Flows(hasFlows));

        Assert.Null(await StartAndStopAsync(subscriber));

        var warnings = log.Entries.Where(entry => entry.Level == LogLevel.Warning).ToArray();
        Assert.Equal(hasFlows ? 1 : 0, warnings.Length);
        if (hasFlows)
            Assert.Contains("a flow that waits for an answer or a timer holds its partition", warnings[0].Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, 3, true)]
    [InlineData(true, 0, false)] // nothing is behind it
    [InlineData(false, 3, false)] // it works, and will be done one day
    public async Task JobsThatWaitBehindAFlowThatWaits_AreWarnedAbout(bool onlyWaits, int behind, bool isWarnedAbout)
    {
        var clock = new VirtualTimeProvider();
        var log = new Round69KafkaTests.LevelLogger();
        var consumer = new FakeKafkaConsumerClient();
        consumer.EndOffsets[4] = 11 + behind;
        var ends = NewSignal();
        var isAt = NewSignal();
        await using var dispatcher = KafkaMessageDispatcher.Create(
            async (_, _) =>
            {
                if (onlyWaits)
                    DeliverySlot.Current?.Leave();
                isAt.SetResult();
                await ends.Task;
            },
            consumer,
            new FakeKafkaProducerClient(),
            KafkaTestData.NewOptions(),
            new KafkaSubscriberOptions { DetachHandlerAfter = TimeSpan.Zero },
            log,
            Topic,
            "workers-group",
            KafkaSubscriberRole.Worker,
            clock: clock);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10, partition: 4), CancellationToken.None);
        await isAt.Task.WaitAsync(HangGuard);
        try
        {
            Pass(TimeSpan.FromMinutes(1));
            Assert.Empty(Warnings()); // may have come a moment ago
            for (var minute = 0; minute < 50; minute++)
                Pass(TimeSpan.FromMinutes(1));

            Assert.Equal(isWarnedAbout ? 1 : 0, Warnings().Length);
            if (isWarnedAbout)
            {
                var (_, message) = Warnings()[0];
                Assert.Contains("3 message(s) have been waiting", message, StringComparison.Ordinal);
                Assert.Contains("in partition(s) 4", message, StringComparison.Ordinal);
                for (var minute = 0; minute < 20; minute++)
                    Pass(TimeSpan.FromMinutes(1));
                Assert.Equal(2, Warnings().Length); // once an hour while it lasts
            }
        }
        finally
        {
            ends.SetResult();
        }

        (LogLevel, string)[] Warnings() => [.. log.Entries.Where(entry => entry.Level >= LogLevel.Warning)];

        void Pass(TimeSpan time)
        {
            clock.Advance(time);
            dispatcher.SettleCompleted(); // the poll loop's tick
        }
    }

    // ---------- a topic that keeps its jobs for a shorter time than the option says ----------

    [Theory]
    [InlineData(24, 24)]
    [InlineData(24 * 30, 24 * 7)] // the option is the lower one
    public async Task AWakeUpIsThere_ForAsLongAsItsTopicKeepsIt(int topicKeepsHours, int expectedHours)
    {
        var writtenAtUtc = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 10, "job") with { WrittenAtUtc = writtenAtUtc });
        var log = new Round69KafkaTests.LevelLogger();
        var admin = new FakeKafkaAdminClient { Retention = new KafkaTopicRetention(TimeSpan.FromHours(topicKeepsHours), BytesPerPartition: null) };
        DateTime? endsUtc = null;
        using var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClientFactory(consumer),
            NewOptions(options => options.WorkerTopicRetention = TimeSpan.FromDays(7)),
            admin: admin,
            handle: _ =>
            {
                endsUtc = DeliverySlot.Current?.MessageEndsUtc;
                return Task.CompletedTask;
            },
            logger: log);

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1, HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(writtenAtUtc.AddHours(expectedHours), endsUtc);
        var warnings = log.Entries.Where(entry => entry.Level == LogLevel.Warning).ToArray();
        Assert.Equal(topicKeepsHours < 24 * 7 ? 1 : 0, warnings.Length);
        if (warnings is [var (_, message)])
        {
            Assert.Contains($"The Kafka topic {Topic} deletes a message after 1.00:00:00", message, StringComparison.Ordinal);
            Assert.Contains("KafkaAsyncResponseTransportOptions.WorkerTopicRetention is 7.00:00:00", message, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(true, LogLevel.Warning)]
    [InlineData(false, LogLevel.Information)] // no flow, so no partition stands still for long
    public async Task ATopicThatDeletesBySize_IsNamedAtTheStart(bool hasFlows, LogLevel level)
    {
        var log = new Round69KafkaTests.LevelLogger();
        using var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()),
            NewOptions(),
            admin: new FakeKafkaAdminClient { Retention = new KafkaTopicRetention(TimeSpan.FromDays(7), BytesPerPartition: 5_000_000) },
            logger: log,
            flows: Flows(hasFlows));

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => log.Entries.Any(entry => entry.Message.Contains("retention.bytes", StringComparison.Ordinal)), HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        var line = Assert.Single(log.Entries, entry => entry.Message.Contains("retention.bytes", StringComparison.Ordinal));
        Assert.Equal(level, line.Level);
        Assert.Contains("larger than 5000000 bytes", line.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(ErrorCode.UnknownTopicOrPart, true)] // a broker does not know a new topic yet
    [InlineData(ErrorCode.TopicAuthorizationFailed, false)]
    public async Task ARetentionThatCannotBeRead_IsAskedForAgain_UnlessItIsRefused(ErrorCode code, bool isAskedForAgain)
    {
        var log = new Round69KafkaTests.LevelLogger();
        var admin = new FakeKafkaAdminClient { Retention = new KafkaTopicRetention(TimeSpan.FromHours(1), null) };
        admin.RetentionExceptions.Enqueue(new DescribeConfigsException([new DescribeConfigsReport { Error = new Error(code) }]));
        using var subscriber = CreateWorkerSubscriber(new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()), NewOptions(), admin: admin, logger: log);

        await subscriber.StartAsync(CancellationToken.None);
        var expected = isAskedForAgain ? "deletes a message after 01:00:00" : "takes the right to describe its configuration";
        await KafkaTestData.WaitUntilAsync(() => log.Entries.Any(entry => entry.Message.Contains(expected, StringComparison.Ordinal)), HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.DoesNotContain(log.Entries, entry => entry.Level == LogLevel.Error);
    }

    [Theory]
    [InlineData(null, "-1")]
    [InlineData(36, "129600000")]
    public void AWorkerTopic_IsCreatedWithItsRetention(int? hours, string expected)
    {
        var options = NewOptions(options => options.WorkerTopicRetention = hours is { } limit ? TimeSpan.FromHours(limit) : null);

        var topics = KafkaAdminClientAdapter.Specify(options, [Topic, $"{Topic}.deadletter"], numPartitions: 8, replicationFactor: -1, withRetention: true);

        Assert.Equal(expected, topics[0].Configs["retention.ms"]);
        Assert.Null(topics[1].Configs); // nobody waits for what is in there
        Assert.Null(KafkaAdminClientAdapter.Specify(options, [Topic], numPartitions: 8, replicationFactor: -1, withRetention: false)[0].Configs);
    }

    [Theory]
    [InlineData("delete", "3600000", "-1", 1.0, null)]
    [InlineData("compact,delete", "3600000", "5000", 1.0, 5000L)]
    [InlineData("compact", "3600000", "5000", null, null)] // deletes only what a newer message replaces
    [InlineData("delete", "-1", "-1", null, null)]
    [InlineData(null, null, null, null, null)] // a broker that leaves them out
    public void WhatATopicKeeps_IsReadFromItsSettings(string? policy, string? milliseconds, string? bytes, double? hours, long? bytesPerPartition)
    {
        var retention = KafkaAdminClientAdapter.ReadRetention(name => name switch { "cleanup.policy" => policy, "retention.ms" => milliseconds, "retention.bytes" => bytes, _ => null });

        Assert.Equal(new KafkaTopicRetention(hours is { } time ? TimeSpan.FromHours(time) : null, bytesPerPartition), retention);
        Assert.True(KafkaAdminClientAdapter.ReadRetention(name => name == "retention.ms" ? long.MaxValue.ToString() : null).Time > TimeSpan.FromDays(3_650));
    }

    [Fact]
    public void ARetentionThatIsNone_AndABlankFormerGroup_AreRefused()
    {
        var tooShort = Assert.Throws<InvalidOperationException>(() => KafkaTransportOptionsValidator.ValidateCommon(NewOptions(options => options.WorkerTopicRetention = TimeSpan.FromMilliseconds(999))));
        Assert.Contains("WorkerTopicRetention must be at least 1 second", tooShort.Message, StringComparison.Ordinal);
        var blank = Assert.Throws<InvalidOperationException>(() => KafkaTransportOptionsValidator.ValidateCommon(NewOptions(options => options.FormerResponseConsumerGroups = ["old", " "])));
        Assert.Contains("FormerResponseConsumerGroups must not contain a blank name", blank.Message, StringComparison.Ordinal);
    }

    // ---------- helpers ----------

    private static (KafkaConsumerClientAdapter Adapter, Mock<IConsumer<string?, byte[]>> Client, VirtualTimeProvider Clock) NewAdapter()
    {
        var client = new Mock<IConsumer<string?, byte[]>>();
        var clock = new VirtualTimeProvider();
        var adapter = new KafkaConsumerClientAdapter(client.Object, null, clock);
        adapter.Subscribe(Topic);
        return (adapter, client, clock);
    }

    /// <summary>One poll, which brings the message at <paramref name="offset"/>, or nothing.</summary>
    private static KafkaIncomingMessage? Poll(KafkaConsumerClientAdapter adapter, Mock<IConsumer<string?, byte[]>> client, long? offset, int partition = 0)
    {
        var result = offset is not { } at
            ? null
            : new ConsumeResult<string?, byte[]>
            {
                TopicPartitionOffset = new TopicPartitionOffset(Topic, new Partition(partition), new Offset(at)),
                Message = new Message<string?, byte[]> { Value = [1] }
            };
        client.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(result!);
        return adapter.Consume(TimeSpan.Zero);
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static void Set(ClientConfig config, string setting, string value)
    {
        if (setting == "ssl.ca.location")
            config.SecurityProtocol = SecurityProtocol.Ssl;
        if (setting == "sasl.mechanism")
            config.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        config.Set(setting, value);
    }

    /// <summary>What the start fails with, or <c>null</c>.</summary>
    private static async Task<Exception?> StartAndStopAsync(IHostedService service)
    {
        var refused = await Record.ExceptionAsync(() => service.StartAsync(CancellationToken.None));
        await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        return refused;
    }

    private static Task StateIsAsync(SubscriberStates states, SubscriberCondition condition)
        => KafkaTestData.WaitUntilAsync(() => states.All is [var state] && state.Condition == condition, HangGuard);

    private static KafkaAsyncResponseTransportOptions NewOptions(Action<KafkaAsyncResponseTransportOptions>? configure = null)
    {
        var options = KafkaTestData.NewOptions();
        options.WorkerTopic = Topic;
        options.ResponseTopic = Responses;
        options.CreateTopics = false;
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5);
        options.WorkerSubscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
        options.WorkerSubscriber.BackpressurePollDelay = TimeSpan.FromMilliseconds(5);
        options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
        configure?.Invoke(options);
        return options;
    }

    private static KafkaWorkerSubscriber CreateWorkerSubscriber(
        IKafkaConsumerClientFactory consumers,
        KafkaAsyncResponseTransportOptions options,
        IKafkaProducerClient? producer = null,
        IKafkaAdminClient? admin = null,
        Func<string, Task>? handle = null,
        ILogger? logger = null,
        SubscriberStates? states = null,
        IHostApplicationLifetime? host = null,
        IEnumerable<DurableFlowRegistration>? flows = null)
        => new(
            Options.Create(options),
            consumers,
            producer ?? new FakeKafkaProducerClient(),
            admin ?? new FakeKafkaAdminClient(),
            new DelegateIngress(handle ?? (_ => Task.CompletedTask), _ => Task.CompletedTask),
            new TypedLogger<KafkaWorkerSubscriber>(logger ?? NullLogger.Instance),
            host,
            states,
            flows);

    /// <summary>What an application registers with durable flows, and without.</summary>
    private static DurableFlowRegistration[] Flows(bool any)
    {
        var services = new ServiceCollection();
        var registration = services.AddAsyncResponse();
        if (any)
            registration.WithDurableFlow<NoFlow, string>();
        return [.. services.Select(service => service.ImplementationInstance).OfType<DurableFlowRegistration>()];
    }

    public sealed class NoFlow : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input) => Task.CompletedTask;
    }

    private sealed class TypedLogger<T>(ILogger inner) : ILogger<T>
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => inner.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => inner.Log(logLevel, eventId, state, exception, formatter);
    }

    private sealed class ConsumerPerRole(IKafkaConsumerClient jobs, IKafkaConsumerClient responses) : IKafkaConsumerClientFactory
    {
        public IKafkaConsumerClient Create(KafkaSubscriberRole role) => role is KafkaSubscriberRole.Worker ? jobs : responses;
    }

    private sealed class DelegateIngress(Func<string, Task> handle, Func<string, Task> handleResponse) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handleResponse(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>A hosted service that is registered last, and takes its time.</summary>
    private sealed class LateService : IHostedService
    {
        private readonly TaskCompletionSource _isStarting = NewSignal();
        private readonly TaskCompletionSource _go = NewSignal();

        public Task IsStarting => _isStarting.Task;

        public volatile bool HasStarted;

        public void Go() => _go.SetResult();

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            _isStarting.SetResult();
            await _go.Task.WaitAsync(cancellationToken);
            HasStarted = true;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>An application that is still starting.</summary>
    private sealed class StartingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _started = new();

        public CancellationToken ApplicationStarted => _started.Token;

        public CancellationToken ApplicationStopping => CancellationToken.None;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void HasStarted() => _started.Cancel();

        public void StopApplication()
        {
        }

        public void Dispose() => _started.Dispose();
    }
}
