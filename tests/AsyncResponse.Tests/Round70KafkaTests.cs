using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Kafka transport while something it depends on is away: a job's own dependency, the response channel, the
/// topic it writes to, the brokers. Also what a sender's header can do to a response, and which consumer settings
/// startup refuses. The poll loop is in <see cref="Round70KafkaPollLoopTests"/>.
/// </summary>
public sealed class Round70KafkaTests
{
    private const string Topic = "workers";
    private const string Group = "workers-group";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------- a job whose dependency is away ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJob_SurvivesAnOutageOfItsDependency_AtTheDefaults(bool earlyAck)
    {
        // A database that restarts refuses connections for some seconds. A job that is given up meanwhile may be
        // a flow's only wake-up.
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var done = NewSignal();
        var options = new KafkaSubscriberOptions();
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                if (clock.GetElapsedTime(began) < TimeSpan.FromSeconds(8))
                    return Task.FromException(new TimeoutException("the flow store refuses connections"));

                done.TrySetResult();
                return Task.CompletedTask;
            },
            options,
            consumer,
            producer,
            clock: clock);

        var handling = dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await AdvanceUntilAsync(clock, () => done.Task.IsCompleted || producer.Publishes.Count > 0);

        Assert.Empty(producer.Publishes);
        await handling.WaitAsync(HangGuard);
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task ADrain_DoesNotSpendItsTimeOnThePausesOfAFailingJob()
    {
        // Every job in the queue is committed. What the drain does not reach is dead-lettered unstarted, so a job
        // that always fails must not keep the worker from the healthy ones behind it.
        var producer = new FakeKafkaProducerClient();
        var failed = NewSignal();
        var handled = new ConcurrentQueue<long>();
        var options = new KafkaSubscriberOptions
        {
            HandlerRetryBaseDelay = TimeSpan.FromMinutes(1),
            HandlerRetryMaxDelay = TimeSpan.FromMinutes(1)
        }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(20));
        var dispatcher = CreateDispatcher(
            (delivery, _) =>
            {
                if (delivery.Offset == 1)
                {
                    failed.TrySetResult();
                    return Task.FromException(new InvalidOperationException("boom"));
                }

                handled.Enqueue(delivery.Offset);
                return Task.CompletedTask;
            },
            options,
            new FakeKafkaConsumerClient(),
            producer);
        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 1), CancellationToken.None);
        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 2), CancellationToken.None);
        await failed.Task.WaitAsync(HangGuard);

        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.Equal([2L], handled);
        var copy = Assert.Single(producer.Publishes);
        Assert.Equal(("1", "5", "background_handler_failed_after_commit"), (Header(copy, "sourceOffset"), Header(copy, "attempts"), Header(copy, "reason")));
    }

    [Fact]
    public void AMaximumDelayBelowTheDefaultBase_IsStillAValidConfiguration()
    {
        // An application that has set only the maximum must go on starting when the default base grows.
        var options = new KafkaSubscriberOptions { HandlerRetryMaxDelay = TimeSpan.FromSeconds(1) };

        KafkaMessageDispatcher.ValidateOptions(KafkaTestData.NewOptions(), options, KafkaSubscriberRole.Worker);
        Assert.Equal(TimeSpan.FromSeconds(1), options.HandlerRetryBaseDelay);

        options.HandlerRetryBaseDelay = TimeSpan.FromSeconds(2); // said on purpose, and wrong
        Assert.Throws<InvalidOperationException>(() => KafkaMessageDispatcher.ValidateOptions(KafkaTestData.NewOptions(), options, KafkaSubscriberRole.Worker));
    }

    // ---------- a response whose channel is away ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseThatArrivesWhileItsChannelIsDown_IsKeptUntilTheChannelIsBack(bool earlyAck)
    {
        // First the channel's server is away. Then it is back, and for a while cannot tell who is still waiting.
        await using var partition = new Round69KafkaTests.ResponsePartition(
            refuses: (_, elapsed) => elapsed < TimeSpan.FromSeconds(90),
            earlyAck,
            refusal: elapsed => elapsed < TimeSpan.FromSeconds(60) ? ChannelIsDown() : Round69KafkaTests.CannotTellYet());
        partition.Append("response");

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("response") || !partition.DeadLetters.IsEmpty);

        Assert.Empty(partition.DeadLetters);
        Assert.InRange(partition.Taken["response"], TimeSpan.FromSeconds(90), TimeSpan.FromSeconds(105));
        Assert.Single(partition.Logger.Entries, entry => entry.Level >= LogLevel.Warning); // said once, not at every look
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseWhoseChannelStaysDown_CountsItsAttempts_OnceTheWaitForItIsOver(bool earlyAck)
    {
        await using var partition = new Round69KafkaTests.ResponsePartition(refuses: (_, _) => true, earlyAck, refusal: _ => ChannelIsDown());
        partition.Append("response");

        await partition.RunUntilAsync(() => !partition.DeadLetters.IsEmpty);

        var (at, attempts) = partition.DeadLetters["response"];
        Assert.InRange(at, KafkaMessageDispatcher.UnconfirmedResponseWait, KafkaMessageDispatcher.UnconfirmedResponseWait + TimeSpan.FromSeconds(30));
        Assert.Equal("2", attempts); // as configured
    }

    [Theory]
    [InlineData(200, false)]
    [InlineData(200, true)]
    [InlineData(300, false)] // longer than a response may wait for the end of an outage
    public async Task AnOutage_DoesNotUseUpTheTimeThatTheChannelNeedsAfterIt(int outageSeconds, bool earlyAck)
    {
        // For a while after an outage the channel asks everybody to wait whose response finds no live waiter. A
        // response that is given up in that time never reaches its recovery callback.
        var back = TimeSpan.FromSeconds(outageSeconds);
        var canTell = back + TimeSpan.FromSeconds(90);
        await using var partition = new Round69KafkaTests.ResponsePartition(
            refuses: (_, elapsed) => elapsed < canTell,
            earlyAck,
            refusal: elapsed => elapsed < back ? ChannelIsDown() : Round69KafkaTests.CannotTellYet());
        partition.Append("early");
        var lateArrives = back + TimeSpan.FromSeconds(10);
        await partition.RunUntilAsync(() => partition.Elapsed >= lateArrives || !partition.DeadLetters.IsEmpty);
        if (partition.Elapsed < lateArrives)
            partition.Clock.Advance(lateArrives - partition.Elapsed);
        partition.Append("late");

        // Each is looked at in its own time, so either may be the first.
        await partition.RunUntilAsync(() => new[] { "early", "late" }.All(name => partition.Taken.ContainsKey(name) || partition.DeadLetters.ContainsKey(name)));

        Assert.DoesNotContain("late", partition.DeadLetters.Keys);
        Assert.InRange(partition.Taken["late"], canTell, canTell + TimeSpan.FromSeconds(15));
        if (back < KafkaMessageDispatcher.UnconfirmedResponseWait)
            Assert.InRange(partition.Taken["early"], canTell, canTell + TimeSpan.FromSeconds(15));
    }

    [Fact]
    public async Task AnOutageRightAfterAnotherOne_HasATimeOfItsOwn()
    {
        // The channel goes away again before it could tell who is still waiting.
        var goesAwayAgain = TimeSpan.FromSeconds(200);
        var back = TimeSpan.FromSeconds(400);
        await using var partition = new Round69KafkaTests.ResponsePartition(
            refuses: (_, elapsed) => elapsed < back,
            refusal: elapsed => elapsed < goesAwayAgain ? Round69KafkaTests.CannotTellYet() : ChannelIsDown());
        partition.Append("response");

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("response") || !partition.DeadLetters.IsEmpty);

        Assert.Empty(partition.DeadLetters);
        Assert.InRange(partition.Taken["response"], back, back + TimeSpan.FromSeconds(15));
    }

    [Fact]
    public async Task AChannelThatKeepsGoingAway_DoesNotKeepAResponseForEver()
    {
        // A minute away, a minute back without being able to tell, and so on: no state lasts, but the response's time ends.
        await using var partition = new Round69KafkaTests.ResponsePartition(
            refuses: (_, _) => true,
            refusal: elapsed => (int)elapsed.TotalMinutes % 2 == 0 ? ChannelIsDown() : Round69KafkaTests.CannotTellYet());
        partition.Append("response");

        await partition.RunUntilAsync(() => !partition.DeadLetters.IsEmpty);

        var end = 2 * KafkaMessageDispatcher.UnconfirmedResponseWait;
        Assert.InRange(partition.DeadLetters["response"].At, end, end + TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task AnOutage_IsNotLoggedAsAWarningForEveryResponseThatArrivesInIt()
    {
        await using var partition = new Round69KafkaTests.ResponsePartition(refuses: (_, elapsed) => elapsed < TimeSpan.FromSeconds(60), refusal: _ => ChannelIsDown());
        var ids = Enumerable.Range(0, 12).Select(number => $"response-{number}").ToArray();
        partition.Append(ids);

        await partition.RunUntilAsync(() => ids.All(partition.Taken.ContainsKey));

        Assert.Empty(partition.DeadLetters);
        Assert.Single(partition.Logger.Entries, entry => entry.Level >= LogLevel.Warning);
    }

    [Fact]
    public async Task AWorkerJobWhoseOwnPublishMeetsAnOutage_StillCounts()
    {
        // The job is the application's code: run again and again, it would repeat everything it does before that.
        var producer = new FakeKafkaProducerClient();
        var runs = 0;
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                return Task.FromException(ChannelIsDown());
            },
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 2 }),
            new FakeKafkaConsumerClient(),
            producer);

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(2, runs);
        Assert.Single(producer.Publishes);
    }

    // ---------- a header that a sender has made up ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseWithAForgedAttemptCount_IsDeadLetteredAfterOneRun_AndTheNextOneIsHandled(bool earlyAck)
    {
        // Whoever may answer writes the header. A count that wraps round to a negative number stays below every
        // limit, and the partition would never get past this response.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var runs = 0;
        var next = NewSignal();
        var options = FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 3 });
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher(
            (delivery, _) =>
            {
                if (delivery.Offset == 11)
                {
                    next.TrySetResult();
                    return Task.CompletedTask;
                }

                Interlocked.Increment(ref runs);
                return Task.FromException(new InvalidOperationException("boom"));
            },
            options,
            consumer,
            producer,
            role: KafkaSubscriberRole.ResponseIngress);
        using var stop = new CancellationTokenSource();

        var handling = HandleBothAsync();
        await KafkaTestData.WaitUntilAsync(() => next.Task.IsCompleted || Volatile.Read(ref runs) > 20, HangGuard);
        await stop.CancelAsync();
        await Task.WhenAny(handling).WaitAsync(HangGuard); // cancelled, if it was still at it

        Assert.Equal(1, runs);
        Assert.True(next.Task.IsCompleted);
        Assert.Equal("10", Header(Assert.Single(producer.Publishes), "sourceOffset"));

        async Task HandleBothAsync()
        {
            await dispatcher.HandleAsync(PutBack(offset: 10, TimeSpan.FromHours(-1), attempts: int.MaxValue), stop.Token);
            await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 11), stop.Token);
        }
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 3600)]
    [InlineData(true, 3600)]
    public async Task AResponse_IsHandledAtOnce_WhateverItsHeaderSaysAboutItsLastLook(bool earlyAck, double putBackInSeconds)
    {
        // A pause in front of the handler that a sender can ask for is a pause for everybody behind it: one such
        // response every three seconds would keep a partition waiting without end.
        var clock = new VirtualTimeProvider();
        var handled = NewSignal();
        var options = new KafkaSubscriberOptions();
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                handled.TrySetResult();
                return Task.CompletedTask;
            },
            options,
            new FakeKafkaConsumerClient(),
            new FakeKafkaProducerClient(),
            clock: clock,
            role: KafkaSubscriberRole.ResponseIngress);

        var handling = dispatcher.HandleAsync(PutBack(offset: 10, TimeSpan.FromSeconds(putBackInSeconds), attempts: 0, clock), CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => handled.Task.IsCompleted || clock.NextTimerDueAt is not null, HangGuard);
        var atOnce = handled.Task.IsCompleted;
        clock.Advance(TimeSpan.FromMinutes(1));
        await handling.WaitAsync(HangGuard);

        Assert.True(atOnce, "the handler waited for a time from the header");
    }

    // ---------- a copy that the brokers do not confirm ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACopyThatIsStillOnItsWay_IsNotWrittenASecondTime(bool earlyAck)
    {
        // The client keeps a record and goes on delivering it after nobody waits for it any more. Every copy
        // written meanwhile lands as well, once the topic takes writes again.
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var written = new TaskCompletionSource(); // whatever waits for it goes on before SetResult returns
        var attempts = 0;
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient
        {
            PublishDelay = token =>
            {
                Interlocked.Increment(ref attempts);
                return written.Task.WaitAsync(token);
            }
        };
        var options = new KafkaSubscriberOptions();
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher(
            (_, _) => Task.FromException(Round69KafkaTests.CannotTellYet()),
            options,
            consumer,
            producer,
            clock: clock,
            role: KafkaSubscriberRole.ResponseIngress);

        var handling = dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await AdvanceUntilAsync(clock, () => Volatile.Read(ref attempts) > 1 || clock.GetElapsedTime(began) > TimeSpan.FromMinutes(2));

        Assert.Equal(1, attempts);
        await Task.Run(written.SetResult); // confirmed before time goes on
        await AdvanceUntilAsync(clock, () => dispatcher is QueuedKafkaMessageDispatcher queued ? queued.RunningCount == 0 : handling.IsCompleted);
        await handling.WaitAsync(HangGuard);
        Assert.Equal((Topic, 0), (Assert.Single(producer.Publishes).Topic, producer.Publishes[0].Partition));
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset); // the copy takes over
    }

    [Fact]
    public async Task ACopyThatTheClientHasGivenUp_IsWrittenAgain()
    {
        // Not like a copy that the brokers refuse: a time-out says nothing about the next one.
        var clock = new VirtualTimeProvider();
        var attempts = 0;
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient
        {
            PublishDelay = async _ =>
            {
                if (Interlocked.Increment(ref attempts) == 1)
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), clock);
                    throw new KafkaException(new Error(ErrorCode.Local_MsgTimedOut));
                }
            }
        };
        await using var dispatcher = CreateDispatcher(
            (_, _) => Task.FromException(Round69KafkaTests.CannotTellYet()),
            new KafkaSubscriberOptions(),
            consumer,
            producer,
            clock: clock,
            role: KafkaSubscriberRole.ResponseIngress);

        var handling = dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await AdvanceUntilAsync(clock, () => handling.IsCompleted);
        await handling;

        Assert.Equal(2, attempts);
        Assert.Equal(Topic, Assert.Single(producer.Publishes).Topic);
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task ADeadLetterCopyThatIsStillOnItsWay_IsWaitedFor_BeforeAnotherOneIsWritten()
    {
        // The same for a message that has used up its attempts: its partition waits for the copy in any case.
        var consumer = new FakeKafkaConsumerClient();
        var logger = new CollectingLogger();
        var written = NewSignal();
        var attempts = 0;
        var producer = new FakeKafkaProducerClient
        {
            PublishDelay = _ =>
            {
                Interlocked.Increment(ref attempts);
                return written.Task;
            }
        };
        var options = KafkaTestData.NewOptions();
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"),
            new KafkaSubscriberOptions
            {
                MaxDeliveryAttempts = 1,
                PollTimeout = TimeSpan.FromMilliseconds(10),
                DetachHandlerAfter = TimeSpan.FromMilliseconds(10),
                MaxPollInterval = TimeSpan.FromSeconds(4) // a copy is waited for during a quarter of it
            },
            consumer,
            producer,
            options,
            logger);

        var handling = dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await logger.WaitForAsync("Failed to dead-letter Kafka message");
        written.SetResult(); // the first copy lands after all
        await handling.WaitAsync(HangGuard);

        Assert.Equal(1, attempts);
        Assert.Equal("10", Header(Assert.Single(producer.Publishes), "sourceOffset"));
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task TheLastCopyOfACommittedJob_IsWrittenAgain_WhenTheClientHasGivenItUp()
    {
        // Under early ACK nothing else is left of a job that has failed. The client gives a record up after
        // message.timeout.ms, which is shorter than many an outage of the brokers.
        var producer = new FakeKafkaProducerClient();
        var gaveUp = 0;
        producer.PublishDelay = _ => Interlocked.Increment(ref gaveUp) <= 2
            ? Task.FromException(new KafkaException(new Error(ErrorCode.Local_MsgTimedOut)))
            : Task.CompletedTask;
        var logger = new CollectingLogger();
        var reported = NewSignal();
        var options = new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        options.OnBackgroundFailure = _ =>
        {
            reported.TrySetResult();
            return ValueTask.CompletedTask;
        };
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"), options, new FakeKafkaConsumerClient(), producer, logger: logger);

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await reported.Task.WaitAsync(HangGuard);

        Assert.Equal("10", Header(Assert.Single(producer.Publishes), "sourceOffset"));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("lost", StringComparison.Ordinal));
    }

    // ---------- brokers that are away ----------

    [Fact]
    public void APublish_WaitsForTheBrokers_ForThirtySeconds_UnlessTheApplicationSaysOtherwise()
    {
        // The client's own default is five minutes, for every caller and whatever time it has itself.
        var options = KafkaTestData.NewOptions();
        Assert.Equal(30_000, KafkaProducerClientAdapter.BuildConfig(options).MessageTimeoutMs);

        options.ConfigureProducer = config => config.MessageTimeoutMs = 120_000;
        Assert.Equal(120_000, KafkaProducerClientAdapter.BuildConfig(options).MessageTimeoutMs);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ATopicThatDoesNotExist_IsReportedAsSuch_BeforeThePublishTimesOut(bool createTopics)
    {
        // How long the client looks for a topic, against how long it keeps the record.
        var options = KafkaTestData.NewOptions();
        options.CreateTopics = createTopics;
        options.OperationTimeout = TimeSpan.FromMinutes(5);

        var config = KafkaProducerClientAdapter.BuildConfig(options);

        Assert.InRange(config.TopicMetadataPropagationMaxMs ?? 30_000, 1, 25_000); // the client's default is 30 s
    }

    [Fact]
    public async Task AConsumerThatCannotReachItsBrokers_SaysSo_InTheApplicationsLog()
    {
        // The client goes on trying by itself, so a poll only ever returns "nothing yet": jobs pile up, and the last
        // line of the subscriber says that it has started.
        var log = new LogCollector();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.AddProvider(log));
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithKafkaTransport(options => options.BootstrapServers = "127.0.0.1:1"); // refuses every connection
        await using var provider = services.BuildServiceProvider();
        using var consumer = provider.GetRequiredService<IKafkaConsumerClientFactory>().Create(KafkaSubscriberRole.Worker);
        consumer.Subscribe(Topic);

        await KafkaTestData.WaitUntilAsync(
            () =>
            {
                Assert.Null(consumer.Consume(TimeSpan.FromMilliseconds(50)));
                return log.Entries.Any(entry => entry.Level == LogLevel.Warning && entry.Message.Contains("127.0.0.1:1", StringComparison.Ordinal));
            },
            HangGuard);
    }

    [Fact]
    public void AnErrorThatTheClientKeepsReporting_IsLoggedOncePerKind()
    {
        // It reports one for every attempt to connect, several a minute and broker.
        var logger = new Round69KafkaTests.LevelLogger();
        var factory = new KafkaConsumerClientFactory(KafkaTestData.NewOptions(), logger);

        for (var attempt = 0; attempt < 5; attempt++)
        {
            factory.OnConsumerError("client-a#consumer-1", KafkaSubscriberRole.Worker, new Error(ErrorCode.Local_AllBrokersDown, "1/1 brokers are down"));
            factory.OnConsumerError("client-a#consumer-1", KafkaSubscriberRole.Worker, new Error(ErrorCode.Local_Authentication, "SASL refused:\r\nforged line"));
        }

        Assert.Collection(
            logger.Entries,
            down => Assert.Contains("asyncresponse.transport.worker reported Local_AllBrokersDown: 1/1 brokers are down", down.Message, StringComparison.Ordinal),
            refused => Assert.Contains("SASL refused:\\u000d\\u000aforged line", refused.Message, StringComparison.Ordinal)); // a broker's text
        Assert.All(logger.Entries, entry => Assert.Equal(LogLevel.Warning, entry.Level));
    }

    // ---------- settings that skip or repeat messages ----------

    [Theory]
    [InlineData("auto.offset.reset", "latest")]
    [InlineData("auto.offset.reset", "Largest")]
    [InlineData("auto.offset.reset", "end")]
    [InlineData("auto.offset.reset", "error")]
    [InlineData("auto.offset.reset", null)] // cleared: the client's own default is latest
    [InlineData("group.id", "another-group")]
    [InlineData("group.id", null)]
    [InlineData("dotnet.consumer.consume.result.fields", "headers,timestamp")]
    [InlineData("dotnet.consumer.consume.result.fields", "topic")]
    [InlineData("dotnet.consumer.consume.result.fields", "none")]
    public async Task StartupRefuses_AConsumerSettingThatSkipsOrRepeatsMessages(string setting, string? value)
    {
        using var subscriber = CreateSubscriber(options => options.ConfigureConsumer = config => Set(config, setting, value));

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains(nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer), refused.Message, StringComparison.Ordinal);
        Assert.Contains(setting, refused.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("auto.offset.reset", "Earliest")]
    [InlineData("auto.offset.reset", "smallest")]
    [InlineData("auto.offset.reset", "beginning")]
    [InlineData("group.id", "asyncresponse-workers")]
    [InlineData("dotnet.consumer.consume.result.fields", "topic, headers")]
    [InlineData("dotnet.consumer.consume.result.fields", "all")]
    public async Task StartupAccepts_TheSameSettingsSpelledOut(string setting, string value)
    {
        using var subscriber = CreateSubscriber(options => options.ConfigureConsumer = config => Set(config, setting, value));

        await subscriber.StartAsync(CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task AMessageWithoutItsTopic_CannotBeCommitted_WhichIsWhyStartupRefusesThat()
    {
        // The real client over librdkafka's mock cluster: what the refusal above rests on.
        using var cluster = new Round68KafkaTests.MockCluster();
        cluster.CreateTopic(Topic, partitions: 1);
        var options = cluster.TransportOptions();
        options.ConfigureConsumer = config => config.ConsumeResultFields = "headers,timestamp";
        using var producer = new KafkaProducerClientAdapter(options);
        await producer.PublishAsync(Topic, key: null, "job"u8.ToArray(), [], CancellationToken.None).WaitAsync(HangGuard);
        using var consumer = new KafkaConsumerClientFactory(options).Create(KafkaSubscriberRole.Worker);
        consumer.Subscribe(Topic);

        KafkaIncomingMessage? message = null;
        await KafkaTestData.WaitUntilAsync(() => (message = consumer.Consume(TimeSpan.FromMilliseconds(100))) is not null, HangGuard);

        Assert.Throws<ArgumentException>(() => consumer.StoreOffset(message!.Topic, message.Partition, message.Offset));
    }

    // ---------- helpers ----------

    /// <summary>What a channel throws while its server is away: the driver's own error, marked by the channel.</summary>
    private static TimeoutException ChannelIsDown()
    {
        var refused = new TimeoutException("connection refused");
        ChannelOutage.Mark(refused);
        return refused;
    }

    /// <summary>A response as it comes back from the end of its partition, with a header of the test's choice.</summary>
    private static KafkaDelivery PutBack(long offset, TimeSpan putBackIn, int attempts, TimeProvider? clock = null)
    {
        var now = (clock ?? TimeProvider.System).GetUtcNow();
        return new KafkaDelivery(
            Topic,
            0,
            offset,
            "payload-json",
            "corr",
            [KafkaTransportHeader.Utf8("correlationId", "corr"), new KafkaPutBackHeader(now, now + putBackIn, attempts, Group).ToHeader()]);
    }

    private static string? Header(FakeKafkaProducerClient.PublishCall copy, string name) => FakeKafkaProducerClient.Header(copy.Headers, name);

    private static void Set(ConsumerConfig config, string setting, string? value)
    {
        if (value is not null)
            config.Set(setting, value);
        else if (setting == "group.id")
            config.GroupId = null;
        else
            config.AutoOffsetReset = null;
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Lets virtual time jump to the next timer whenever nothing else is left to do. On a pool thread: what waits for a
    /// timer goes on right there, so time cannot run ahead of it.
    /// </summary>
    internal static Task AdvanceUntilAsync(VirtualTimeProvider clock, Func<bool> reached)
        => Task.Run(async () =>
        {
            using var hangGuard = new CancellationTokenSource(HangGuard);
            while (!reached())
            {
                hangGuard.Token.ThrowIfCancellationRequested();
                if (clock.NextTimerDueAt is { } due)
                    clock.AdvanceTo(due);
                else
                    await Task.Delay(1); // the next timer is not armed yet
            }
        });

    private static KafkaSubscriberOptions FastRetries(KafkaSubscriberOptions options)
    {
        options.HandlerRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.HandlerRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        return options;
    }

    private static KafkaMessageDispatcher CreateDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        KafkaSubscriberOptions subscriberOptions,
        IKafkaConsumerClient consumer,
        IKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions? options = null,
        ILogger? logger = null,
        TimeProvider? clock = null,
        KafkaSubscriberRole role = KafkaSubscriberRole.Worker)
        => KafkaMessageDispatcher.Create(
            handler,
            consumer,
            producer,
            options ?? KafkaTestData.NewOptions(),
            subscriberOptions,
            logger ?? NullLogger.Instance,
            Topic,
            Group,
            role,
            clock: clock);

    private static KafkaWorkerSubscriber CreateSubscriber(Action<KafkaAsyncResponseTransportOptions> configure)
    {
        var options = KafkaTestData.NewOptions();
        options.CreateTopics = false;
        options.WorkerSubscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
        configure(options);
        return new KafkaWorkerSubscriber(
            Options.Create(options),
            new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()),
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            new NoIngress(),
            NullLogger<KafkaWorkerSubscriber>.Instance);
    }

    private sealed class NoIngress : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => Task.CompletedTask;
    }

    /// <summary>The application's log, whatever the category.</summary>
    private sealed class LogCollector : ILoggerProvider
    {
        private readonly Round69KafkaTests.LevelLogger _logger = new();

        public IReadOnlyList<(LogLevel Level, string Message)> Entries => _logger.Entries;

        public ILogger CreateLogger(string categoryName) => _logger;

        public void Dispose()
        {
        }
    }
}
