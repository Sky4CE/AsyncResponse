using Amazon.Runtime;
using Amazon.SQS;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.Redis;
using AsyncResponse.Transports.SqlServer;
using Azure.Messaging.ServiceBus;
using Confluent.Kafka;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Npgsql;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Transactions;
using Xunit;

namespace AsyncResponse.Conformance;

/// <summary>
/// The worker-transport behavioral contract: one shared suite of <c>Contract_*</c> facts run against
/// every transport, so the transports stop each having their own ad-hoc test list and start meeting
/// one enforced spec — the same move <see cref="ChannelConformanceSuite"/> made for channels.
/// <para>
/// Before this existed the per-transport suites disagreed on what they checked: some asserted domain
/// failures, some did not; one had late recovery, most did not; and <em>none</em> of them covered
/// dead-lettering, redelivery, shutdown drain, large payloads, or duplicate delivery. Those are the
/// behaviors an operator depends on and they were the least tested part of the library.
/// </para>
/// <para>
/// Transports genuinely differ — SQS and Pub/Sub have no library-side redelivery bound, and four
/// brokers dead-letter natively rather than through a destination the library creates. That is
/// modelled explicitly in <see cref="TransportCapabilities"/>: a fact needing an absent capability
/// skips with the reason named, rather than quietly not existing for that transport.
/// </para>
/// </summary>
public abstract class TransportConformanceSuite
{
    /// <summary>How often the eventually-loops re-check their condition.</summary>
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(50);

    /// <summary>The transport under test. Every fact builds its own host for it.</summary>
    protected abstract MatrixTransport Transport { get; }

    /// <summary>Backends the derived fixture resolved. Only the transport's own is required.</summary>
    protected abstract MatrixBackends Backends { get; }

    /// <summary>
    /// Per-transport latency budget. A polling database queue under a loaded fixture needs far longer
    /// than an in-process one; assertions never require exact timing, the budget only bounds waits.
    /// </summary>
    protected virtual TimeSpan Generous => TimeSpan.FromSeconds(30);

    private TransportCapabilities Capabilities => TransportCapabilities.For(Transport);

    /// <summary>
    /// The transport is paired with the in-memory channel and store throughout: the point here is the
    /// transport's own behavior, and the cross-provider interactions are the combination matrix's job.
    /// </summary>
    private MatrixCell Cell => new(MatrixChannel.InMemory, Transport, MatrixStore.InMemory);

    // ----- a. Worker job delivery -----

    [Fact]
    public async Task Contract_WorkerJob_ExecutesOnceWithRestoredCorrelationId()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var correlationId = harness.Names.NewCorrelationId("worker");

        await EnqueueAsync(harness, correlationId, token: 11);

        var observed = await ExpectAsync(probe.FirstCall.Task, harness, "the worker job");
        Assert.Equal(11, observed.Token);
        Assert.Equal(correlationId, observed.CorrelationId);
        Assert.Equal(Confidential.Marker, observed.Secret);

        // Not twice: one publish put one job on the queue, and one delivery went to one consumer. (An
        // unsettled job comes back much later; Contract_EveryFinishedJobIsSettled waits for that.)
        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.Equal(1, probe.CallCount);
    }

    [Fact]
    public async Task Contract_WorkerJob_RestoresApplicationAmbientContext()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var correlationId = harness.Names.NewCorrelationId("ctx");

        TransportTenantContext.Set("tenant-acme");
        try
        {
            await EnqueueAsync(harness, correlationId, token: 5);
        }
        finally
        {
            TransportTenantContext.Set(null);
        }

        var observed = await ExpectAsync(probe.FirstCall.Task, harness, "the worker job");

        // The propagator's value has to cross the wire in the envelope's context bag and be restored
        // before the handler runs — the transport carrying only the correlation id is a silent
        // multi-tenancy bug, not a missing feature.
        Assert.Equal("tenant-acme", observed.Tenant);
    }

    [Fact]
    public async Task Contract_WorkerJob_ResponsePublishedFromTheWorkerReachesAWaiter()
    {
        await using var harness = await CreateHarnessAsync();
        var correlationId = harness.Names.NewCorrelationId("reply");

        await using var waiter = await harness.Subscriber.CreateResponseWaiter<MatrixResult>(
            correlationId, timeout: Generous * 2);
        await EnqueueAsync(harness, correlationId, token: 7, respond: true);

        var result = await ExpectAsync(waiter.ResponseTask, harness, "the response from the worker");
        Assert.Equal(MatrixStatus.Completed, result.Status);
    }

    // ----- b. Concurrency and payload size -----

    [Fact]
    public async Task Contract_ConcurrentJobs_EachExecuteExactlyOnce()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        const int count = 25;

        for (var i = 0; i < count; i++)
            await EnqueueAsync(harness, harness.Names.NewCorrelationId($"c{i}"), token: i);

        await EventuallyAsync(() => probe.CallCount >= count, $"all {count} jobs execute", harness);

        // No duplicates and no losses: the tokens seen must be exactly 0..count-1.
        await Task.Delay(TimeSpan.FromSeconds(2));
        var tokens = probe.Calls.Select(call => call.Token).OrderBy(token => token).ToArray();
        Assert.Equal(Enumerable.Range(0, count), tokens);
    }

    [Fact]
    public async Task Contract_LargePayload_RoundTripsIntact()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();

        // Sized per transport (see TransportCapabilities.LargePayloadBytes) — the brokers' ceilings
        // differ by two orders of magnitude. Large enough everywhere to catch a transport that
        // truncates, or that base64-inflates a payload past a limit it was told it fits under.
        var payload = Confidential.Marker.PadRight(Capabilities.LargePayloadBytes, 'x');
        await EnqueueLargeAsync(harness, harness.Names.NewCorrelationId("large"), payload);

        var observed = await ExpectAsync(probe.FirstLargeCall.Task, harness, "the large-payload job");
        Assert.Equal(payload.Length, observed.Length);
        Assert.Equal(payload, observed);
    }

    [Fact]
    public async Task Contract_DelayedDeliveryAndReplyTargetCapabilities_MatchTheTransportImplementation()
    {
        // The capability table is a description of the library, not a wish (see
        // TransportCapabilities): both directions are asserted so a transport that gains or loses
        // IDelayedWorkerTransport cannot silently disagree with the facts that skip on it. The other
        // capabilities are asserted by the facts that use them.
        await using var harness = await CreateHarnessAsync(startSubscribers: false);
        var replyTargets = harness.Provider.GetService<IAsyncResponseReplyTargetProvider>();
        if (Capabilities.ReplyTarget)
            Assert.False(string.IsNullOrWhiteSpace(replyTargets?.GetReplyTarget().Address), $"{Transport} names no address a remote system could answer to.");
        else
            Assert.Null(replyTargets);

        var delayed = harness.Provider.GetRequiredService<IWorkerTransport>() as IDelayedWorkerTransport;

        if (Capabilities.NativeDelayedDelivery)
        {
            Assert.NotNull(delayed);
            Assert.True(
                delayed.MaxPublishDelay > TimeSpan.Zero,
                $"{Transport} advertises native delayed delivery but reports MaxPublishDelay {delayed.MaxPublishDelay}.");
        }
        else
        {
            Assert.True(
                delayed is null || delayed.MaxPublishDelay <= TimeSpan.Zero,
                $"{Transport} implements {nameof(IDelayedWorkerTransport)} but TransportCapabilities says it does not.");
        }
    }

    [Fact]
    public async Task Contract_DelayedJob_IsNotExecutedBeforeItsDueTime()
    {
        if (!Capabilities.NativeDelayedDelivery)
        {
            Assert.Skip(
                $"{Transport} has no native delayed delivery ({nameof(IDelayedWorkerTransport)}); " +
                "durable-flow timers wait in process there instead. See TransportCapabilities.");
        }

        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var delay = TimeSpan.FromSeconds(3);

        var enqueuedAt = DateTime.UtcNow;
        await EnqueueAsync(harness, harness.Names.NewCorrelationId("delayed"), token: 21, delay: delay);

        // The whole capability is "not before": the broker (or the store's claim gate) must hold
        // the job until its due time, and the executor's NotBeforeUtc guard re-publishes an early
        // delivery instead of running it. One second of grace — the engine's own NotBeforeTolerance
        // — absorbs whole-second broker rounding (SQS DelaySeconds is ceil'd, so it only ever
        // rounds later) AND the database-clock skew of the store-backed transports, whose due time
        // is gated by the database clock while elapsed here is measured on the host clock.
        var observed = await ExpectAsync(probe.FirstCall.Task, harness, "the delayed worker job");
        var elapsed = DateTime.UtcNow - enqueuedAt;
        Assert.Equal(21, observed.Token);
        Assert.True(
            elapsed >= delay - TimeSpan.FromSeconds(1),
            $"{Transport}: the delayed job executed after {elapsed}, before its {delay} delay elapsed.");

        // Exactly once, asserted the same way as the immediate contract — after the same settling
        // window: the re-publish chain must not leave a duplicate behind once the job finally
        // runs, and such a duplicate runs AFTER the first call, so a count taken the moment the
        // first call lands cannot see it.
        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.Equal(1, probe.CallCount);
    }

    // ----- c. Failure handling -----

    [Fact]
    public async Task Contract_TransientHandlerFailure_IsRedeliveredAndThenSucceeds()
    {
        await using var harness = await CreateHarnessAsync(
            new MatrixTransportTuning { MaxDeliveryAttempts = 5, RedeliveryDelay = TimeSpan.FromSeconds(1) });
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        probe.FailNextCalls(1);

        await EnqueueAsync(harness, harness.Names.NewCorrelationId("transient"), token: 42);

        // The second delivery must succeed: an at-least-once transport whose retry never happens
        // silently drops work whenever a handler hits a transient fault.
        await EventuallyAsync(() => probe.SuccessCount >= 1, "the redelivered job succeeds", harness);

        // At-least-once permits more than two deliveries, so assert the invariants rather than a
        // count: a redelivery happened, and every delivery carried the job that was enqueued.
        await EventuallyAsync(() => probe.CallCount >= 2, "the failed delivery is retried", harness);
        Assert.All(probe.Calls, call => Assert.Equal(42, call.Token));
    }

    [Fact]
    public async Task Contract_PoisonJob_StopsBeingRedeliveredOnceAttemptsAreExhausted()
    {
        if (!Capabilities.BoundedRedelivery)
        {
            Assert.Skip(
                $"{Transport} exposes no delivery bound at all — neither a subscriber cap nor a " +
                "dead-letter policy on the subscription it creates — so a poison job redelivers " +
                "indefinitely by design. See TransportCapabilities.");
        }

        // The bound actually in force, which is not always the one asked for: RabbitMQ can only
        // enforce 2 without an application-owned TTL-retry topology, and a Pub/Sub DeadLetterPolicy
        // refuses anything under 5. Asserting the requested number instead would read the deliveries
        // in between as a runaway poison message.
        var bound = Math.Clamp(
            3,
            Capabilities.MinDeliveryAttempts,
            Capabilities.MaxCountableDeliveryAttempts ?? int.MaxValue);

        await using var harness = await CreateHarnessAsync(
            new MatrixTransportTuning
            {
                MaxDeliveryAttempts = bound, DeadLetterEnabled = true, RedeliveryDelay = TimeSpan.FromSeconds(1)
            });
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        probe.FailNextCalls(int.MaxValue);
        var correlationId = harness.Names.NewCorrelationId("poison");
        using var counted = new DeadLetterCount();

        await EnqueueAsync(harness, correlationId, token: 99);

        await EventuallyAsync(() => probe.CallCount >= bound, "the job is retried up to the bound", harness);

        // The bound is what stops a poison message from looping forever and starving the queue. Let
        // it settle well past the last attempt, then assert it stopped rather than kept going.
        var settled = probe.CallCount;
        await Task.Delay(TimeSpan.FromSeconds(5));
        Assert.True(
            probe.CallCount == settled,
            $"the poison job kept being redelivered past its bound: {settled} → {probe.CallCount}.");

        // Stopping is NOT the whole contract: silently dropping or acking the poison job also
        // "stops". The exhausted job must be sitting in the transport's dead-letter destination —
        // the library-created one or the broker's native one, per the capability table.
        if (Capabilities.LibraryDeadLetter || Capabilities.BrokerDeadLetter)
        {
            var deadLettered = 0L;
            var deadline = DateTime.UtcNow + Generous;
            while (DateTime.UtcNow < deadline)
            {
                deadLettered = await CountDeadLetteredJobsAsync(harness);
                if (deadLettered >= 1)
                    break;

                await Task.Delay(PollInterval);
            }

            Assert.True(
                deadLettered >= 1,
                $"{Transport}: the exhausted poison job never appeared in the dead-letter destination — " +
                "it was dropped or acked instead of dead-lettered.");
        }

        // An operator hears of it without looking there: from the counter, wherever it is the library that gives a
        // message up, and from the log, which says which job it was.
        if (GivesUpItself)
        {
            await EventuallyAsync(() => counted.WorkerJobs >= 1, "the dead letter is counted", harness);
            Assert.Equal(1, counted.WorkerJobs);
        }

        Assert.Contains(
            harness.Diagnostics.Entries,
            line => line.Contains(nameof(ITransportWorkerService.HandleAsync), StringComparison.Ordinal)
                && (Transport is MatrixTransport.InMemory || line.Contains(correlationId, StringComparison.Ordinal)));
    }

    /// <summary>
    /// Whether the library decides that a message has had its last attempt, and moves it or hands it to the broker for that.
    /// SQS and Pub/Sub count and move by themselves. The in-memory transport drops the job, under an outcome of its own.
    /// </summary>
    private bool GivesUpItself => Transport is not (MatrixTransport.InMemory or MatrixTransport.Sqs or MatrixTransport.GooglePubSub);

    /// <summary>Counts the worker jobs that a transport of this process has reported as dead letters.</summary>
    private sealed class DeadLetterCount : IDisposable
    {
        private readonly MeterListener _listener = new();
        private long _workerJobs;

        public DeadLetterCount()
        {
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.transport.dead_lettered")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                foreach (var tag in tags)
                {
                    if (tag is { Key: "role", Value: "worker" })
                        Interlocked.Add(ref _workerJobs, value);
                }
            });
            _listener.Start();
        }

        public long WorkerJobs => Interlocked.Read(ref _workerJobs);

        public void Dispose() => _listener.Dispose();
    }

    // ----- d. Ack modes -----

    [Fact]
    public async Task Contract_EarlyAckMode_StillExecutesTheJob()
    {
        if (!Capabilities.EarlyAck)
        {
            // Rather than skip, pin the absence: the in-process queue exposes no AckMode, and a job
            // enqueued on it still executes. If an early-ACK mode is ever added here, this fails and
            // the capability table has to be updated with it.
            Assert.DoesNotContain(
                typeof(InMemoryWorkerTransportOptions).GetProperties(),
                property => property.Name.Contains("AckMode", StringComparison.Ordinal));

            await using var noAckMode = await CreateHarnessAsync();
            var probeWithoutAckMode = noAckMode.Provider.GetRequiredService<TransportProbe>();
            await EnqueueAsync(noAckMode, noAckMode.Names.NewCorrelationId("noackmode"), token: 13);
            Assert.Equal(13, (await ExpectAsync(probeWithoutAckMode.FirstCall.Task, noAckMode, "the job")).Token);
            return;
        }

        await using var harness = await CreateHarnessAsync(new MatrixTransportTuning { EarlyAck = true });
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var correlationId = harness.Names.NewCorrelationId("earlyack");

        await EnqueueAsync(harness, correlationId, token: 13);

        // Early ACK settles the message before the handler runs; the handler must still run, with the
        // context restored, on the background worker the mode hands off to.
        var observed = await ExpectAsync(probe.FirstCall.Task, harness, "the early-ACK job");
        Assert.Equal(13, observed.Token);
        Assert.Equal(correlationId, observed.CorrelationId);
    }

    [Fact]
    public async Task Contract_AJobThatEarlyAckLoses_IsNotQuotedInTheLog()
    {
        if (!Capabilities.EarlyAck)
            Assert.Skip($"{Transport} has no early-ACK mode.");

        // The harness looks for message bodies in everything that is logged. This goes the ways that no other fact
        // does: a job that fails for good after its message has been settled, and jobs that a stop leaves behind, in
        // their handlers and in the queue before them.
        const int poison = 81;
        await using var harness = await CreateHarnessAsync(new MatrixTransportTuning
        {
            EarlyAck = true,
            DrainTimeout = TimeSpan.FromSeconds(4),
            MaxDeliveryAttempts = Math.Clamp(2, Capabilities.MinDeliveryAttempts, Capabilities.MaxCountableDeliveryAttempts ?? int.MaxValue),
            DeadLetterEnabled = true,
            RedeliveryDelay = TimeSpan.FromSeconds(1)
        });
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        probe.Poison = poison;
        await EnqueueAsync(harness, harness.Names.NewCorrelationId("poison"), poison);
        await ExpectAsync(probe.FirstCall.Task, harness, "the job that fails");

        probe.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            for (var token = poison + 1; token <= poison + 8; token++)
                await EnqueueAsync(harness, harness.Names.NewCorrelationId($"left{token}"), token);
            await EventuallyAsync(
                () => probe.Calls.Where(call => call.Token != poison).DistinctBy(call => call.Token).Count() == 4,
                "each of the four background workers has a job",
                harness);
            await Task.Delay(TimeSpan.FromSeconds(1)); // for the others to get into the queue behind them
            await harness.DisposeAsync();
        }
        finally
        {
            probe.Gate.TrySetResult();
        }
    }

    // ----- e. Durability across a consumer outage -----

    [Fact]
    public async Task Contract_JobPublishedWhileNoConsumerIsRunning_IsDeliveredWhenOneReturns()
    {
        if (!Capabilities.DurableWhileConsumerIsDown)
        {
            // Pin the absence rather than skip. The in-process queue dies with its host, so a second
            // host sees nothing the first one enqueued — that is the property an application has to
            // know about before choosing this transport, and it deserves an assertion.
            var processLocal = new MatrixNames(Cell, Guid.NewGuid().ToString("N"));
            await using (var publisher = await CreateHarnessAsync(
                sharedNames: processLocal, startSubscribers: false, teardownNamespaces: false))
            {
                await EnqueueAsync(publisher, processLocal.NewCorrelationId("lost"), token: 77);
            }

            await using var successor = await CreateHarnessAsync(sharedNames: processLocal);
            var successorProbe = successor.Provider.GetRequiredService<TransportProbe>();
            await Task.Delay(TimeSpan.FromSeconds(2));
            Assert.Equal(0, successorProbe.CallCount);
            return;
        }

        // Two hosts over one queue: the first publishes with its own subscribers stopped, the second
        // starts fresh and must pick the work up. This is the consumer-restart path — a deploy, a
        // crash, a scale-to-zero — without needing to restart the broker container itself.
        var names = new MatrixNames(Cell);
        await using (var publisher = await CreateHarnessAsync(
            sharedNames: names, startSubscribers: false, teardownNamespaces: false))
        {
            // teardownNamespaces: false is the whole point — the publisher must not drop the schema,
            // stream, or keys holding the message the consumer below is supposed to find.
            await EnqueueAsync(publisher, names.NewCorrelationId("offline"), token: 77);
        }

        await using var consumer = await CreateHarnessAsync(sharedNames: names);
        var probe = consumer.Provider.GetRequiredService<TransportProbe>();

        var observed = await ExpectAsync(probe.FirstCall.Task, consumer, "the job published while offline");
        Assert.Equal(77, observed.Token);
    }

    // ----- f. Shutdown -----

    [Fact]
    public async Task Contract_ShutdownWhileIdle_CompletesWellInsideTheBudget()
    {
        // No `await using`: this fact times the disposal itself, so it disposes exactly once.
        var harness = await CreateHarnessAsync(
            new MatrixTransportTuning { HostShutdownTimeout = TimeSpan.FromSeconds(10) });

        // An idle transport must not sit out its whole drain budget on shutdown — that budget is the
        // ceiling for a host that is stuck, not the cost of every deploy.
        var started = DateTime.UtcNow;
        await harness.DisposeAsync();
        var elapsed = DateTime.UtcNow - started;

        Assert.True(
            elapsed < TimeSpan.FromSeconds(10),
            $"an idle {Transport} host took {elapsed.TotalSeconds:F1}s to stop, i.e. its whole budget.");
    }

    [Fact]
    public async Task Contract_ShutdownWithAnInFlightJob_DrainsItInsteadOfDroppingIt()
    {
        // Idle shutdown latency says nothing about accepted work: a transport that drops an
        // in-flight (or early-ACKed, where supported — the acutest at-most-once risk) job during
        // shutdown passes the idle fact. Hold a job mid-handler, start disposal while it is held,
        // then release it and require that shutdown DRAINED it to completion.
        await using var harness = await CreateHarnessAsync(new MatrixTransportTuning
        {
            HostShutdownTimeout = TimeSpan.FromSeconds(30),
            EarlyAck = Capabilities.EarlyAck
        });
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        probe.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await EnqueueAsync(harness, harness.Names.NewCorrelationId("drain"), token: 21);
        await ExpectAsync(probe.GateReached.Task, harness, "the in-flight job to reach its hold");

        var disposal = harness.DisposeAsync().AsTask();
        await Task.Delay(500);
        Assert.False(disposal.IsCompleted, "shutdown finished while a delivered job was still executing");

        probe.Gate.TrySetResult();
        await disposal.WaitAsync(TimeSpan.FromSeconds(60));

        Assert.Equal(1, probe.GatedCompletions);
    }

    [Fact]
    public async Task Contract_EveryFinishedJobIsSettled_SoAPeerNeverReceivesItAgain()
    {
        // No fact above shows that a job which finished was also settled. A broker hands an unsettled
        // delivery out again only once its lock or ack deadline has run out, or its owner has gone: 30
        // to 60 seconds on the defaults, long after a two-second look for duplicates. So here hosts
        // finish jobs and go away, and a peer then waits out that time on the same queue. The wait is
        // most of this fact's run time, so one serves all three ways a job can finish:
        //
        // 1. early ACK, settled before its handler starts;
        // 2. ack after the handler, in ordinary operation;
        // 3. ack after the handler, while the host stops. The drain fact above proves the handler
        //    FINISHED during shutdown, not that its settlement landed — and it runs early-ACK wherever
        //    the transport has the mode. So the stop path (settling on a channel or consumer that is
        //    closing underneath) never ran in the contract at all; round 43's RabbitMQ
        //    ACK-on-a-closed-channel and Pub/Sub SDK hand-back both lived there. The holder is stopped
        //    mid-handler, drains, and is gone. A lost settlement hands the job back, and the peer runs
        //    it a second time.
        int[] earlyAcked = [1, 2, 3, 4, 5];
        int[] handled = [11, 12, 13, 14, 15];
        const int drained = 23;
        const int peers = 24;
        var horizon = TimeSpan.FromSeconds(5);
        var tuning = new MatrixTransportTuning
        {
            HostShutdownTimeout = TimeSpan.FromSeconds(30),
            EarlyAck = false,
            UnsettledRedeliveryHorizon = horizon
        };
        var names = new MatrixNames(Cell, Guid.NewGuid().ToString("N"));

        // teardownNamespaces: false — the hosts after these consume from whatever they leave behind.
        if (Capabilities.EarlyAck)
        {
            await using var earlyAcker = await CreateHarnessAsync(tuning with { EarlyAck = true }, sharedNames: names, teardownNamespaces: false);
            await FinishAsync(earlyAcker, earlyAcked);
        }

        var holder = await CreateHarnessAsync(tuning, sharedNames: names, teardownNamespaces: false);
        var holderProbe = holder.Provider.GetRequiredService<TransportProbe>();

        // Read now: the holder's provider is disposed with it. The peer must lease the same pair.
        var holderServiceBusQueue = Transport == MatrixTransport.AzureServiceBus
            ? holder.Provider.GetRequiredService<IOptions<AzureServiceBusAsyncResponseOptions>>().Value.WorkerQueue
            : null;

        // The WORKER subscriber is stopped first, and deterministically: the harness stops hosted
        // services in reverse registration order, so the response ingress (registered after the
        // worker by every transport) stopped first, and on a broker whose ingress stop is slow the
        // held job was released — and settled — on a worker that was still fully running, so the
        // "settle on a closing channel or consumer" path this fact exists for never ran. Its stop
        // is signalled before StopAsync returns (the stopping token is cancelled synchronously).
        var worker = holder.Provider.GetServices<Microsoft.Extensions.Hosting.IHostedService>().Single(hosted =>
            hosted.GetType().Name.Contains("WorkerSubscriber", StringComparison.Ordinal)
            || hosted.GetType().Name == "InMemoryWorkerHost");
        using var workerStopBudget = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        Task? workerStop = null;
        try
        {
            await FinishAsync(holder, handled);

            holderProbe.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await EnqueueAsync(holder, names.NewCorrelationId("settle"), drained);
            await ExpectAsync(holderProbe.GateReached.Task, holder, "the in-flight job to reach its hold");

            workerStop = worker.StopAsync(workerStopBudget.Token);
            await Task.Delay(500);
            Assert.False(workerStop.IsCompleted, "the worker subscriber stopped while a delivered job was still executing");

            holderProbe.Gate.TrySetResult();
            await workerStop.WaitAsync(TimeSpan.FromSeconds(60));
            Assert.Equal(1, holderProbe.GatedCompletions);
        }
        finally
        {
            // Never leave a gated subscriber alive in the collection process, even when an assertion
            // above failed: release its handler, and stop the whole holder (a second stop of the
            // worker is a no-op).
            holderProbe.Gate?.TrySetResult();
            try
            {
                if (workerStop is not null)
                    await workerStop.WaitAsync(TimeSpan.FromSeconds(60));
                await holder.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(60));
            }
            catch (Exception) when (workerStop is null || !workerStop.IsCompletedSuccessfully)
            {
                // Best-effort cleanup after a failure; the original assertion is the one to report.
            }
        }

        var holderStoppedAt = System.Diagnostics.Stopwatch.GetTimestamp();

        // Only now the peer: beside a holder that is running it would take jobs that the holder is to finish.
        await using var peer = await CreateHarnessAsync(tuning, sharedNames: names);
        var peerProbe = peer.Provider.GetRequiredService<TransportProbe>();

        // The liveness proof below reads only the peer's own queue: on Service Bus that is the
        // holder's queue only while the pool holds a single pair.
        if (holderServiceBusQueue is not null)
        {
            Assert.Equal(
                holderServiceBusQueue,
                peer.Provider.GetRequiredService<IOptions<AzureServiceBusAsyncResponseOptions>>().Value.WorkerQueue);
        }

        // Prove the peer consumes the shared queue, or "it received nothing" would prove nothing.
        await EnqueueAsync(peer, names.NewCorrelationId("peer"), peers);
        await EventuallyAsync(() => peerProbe.Calls.Any(call => call.Token == peers), "the peer consumes the shared queue", peer);

        // Then wait out the window in which an unsettled delivery would reappear (at least 2 s
        // more). Monotonic: a wall-clock step or a stall between two reads made the delay negative.
        var remaining = UnsettledRedeliveryWindow(horizon) - System.Diagnostics.Stopwatch.GetElapsedTime(holderStoppedAt);
        await Task.Delay(remaining > TimeSpan.FromSeconds(2) ? remaining : TimeSpan.FromSeconds(2));

        // What the early-ACK host left unsettled may have come to the holder already.
        var again = holderProbe.Calls.Where(call => earlyAcked.Contains(call.Token))
            .Concat(peerProbe.Calls.Where(call => call.Token != peers))
            .Select(call => call.Token)
            .Order()
            .ToArray();
        Assert.True(
            again.Length == 0,
            $"{Transport}: finished jobs were delivered to another host: {string.Join(", ", again)}. Settled early were " +
            $"{string.Join(", ", earlyAcked)}, after the handler {string.Join(", ", handled)}, by the stop {drained}.");
    }

    /// <summary>
    /// Runs one job per token to success and leaves the host idle for a moment, so that settling them is
    /// ordinary operation and not the work of the stop that follows.
    /// </summary>
    private async Task FinishAsync(MatrixHarness harness, int[] tokens)
    {
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        foreach (var token in tokens)
            await EnqueueAsync(harness, harness.Names.NewCorrelationId($"job{token}"), token);

        await EventuallyAsync(() => probe.SuccessCount >= tokens.Length, $"the jobs {string.Join(", ", tokens)} succeed", harness);
        await Task.Delay(TimeSpan.FromSeconds(1));
    }

    /// <summary>
    /// How long after the holder stopped a delivery it took but never settled could still reach a
    /// peer on the same queue — what the settlement fact has to wait out before "nothing came back"
    /// means anything.
    /// </summary>
    private TimeSpan UnsettledRedeliveryWindow(TimeSpan horizon) => Transport switch
    {
        // Nothing outlives the in-process host, so no peer can ever see the holder's job: the fact
        // pins that absence (see DurableWhileConsumerIsDown) rather than skipping.
        MatrixTransport.InMemory => TimeSpan.Zero,

        // Handed back at once — requeued when the channel closes, re-read from the committed offset
        // (auto.offset.reset=earliest) when the peer joins the group — so it would reach the peer
        // ahead of the peer's own liveness job on the same queue or single partition.
        MatrixTransport.RabbitMq or MatrixTransport.Kafka => TimeSpan.Zero,

        // Fixed by infrastructure the harness cannot tune: the Service Bus emulator's PT1M lock
        // duration, and the 60-second ack deadline of the harness's Pub/Sub subscriptions (the
        // streaming client extends its lease until the stop, not past it).
        MatrixTransport.AzureServiceBus or MatrixTransport.GooglePubSub => TimeSpan.FromSeconds(70),

        // Tuned through MatrixTransportTuning.UnsettledRedeliveryHorizon — twice over, because Redis
        // reclaims an entry idle for the horizon on a scan that itself runs every horizon.
        _ => horizon * 2 + TimeSpan.FromSeconds(5)
    };

    /// <summary>
    /// Counts poison jobs in this transport's dead-letter destination, reading the effective
    /// entity names from the harness's own resolved options so the count inspects exactly what
    /// the transport wrote. Library dead-letter destinations are rows/streams/topics the library
    /// created; broker ones are the native DLQ sub-queue/redrive target/dead-letter topic.
    /// </summary>
    private async Task<long> CountDeadLetteredJobsAsync(MatrixHarness harness)
    {
        switch (Transport)
        {
            case MatrixTransport.PostgreSql:
            {
                var options = harness.Provider.GetRequiredService<IOptions<PostgreSqlAsyncResponseTransportOptions>>().Value;
                await using var dataSource = NpgsqlDataSource.Create(Backends.Require(Backends.PostgreSql, "postgresql"));
                await using var command = dataSource.CreateCommand(
                    $"SELECT count(*) FROM \"{options.SchemaName}\".\"{options.MessageTable}\" WHERE queue = @queue;");
                command.Parameters.AddWithValue("queue", options.DeadLetterQueue);
                return (long)(await command.ExecuteScalarAsync() ?? 0L);
            }

            case MatrixTransport.SqlServer:
            {
                var options = harness.Provider.GetRequiredService<IOptions<SqlServerAsyncResponseTransportOptions>>().Value;
                await using var connection = new SqlConnection(Backends.Require(Backends.SqlServer, "sqlserver"));
                await connection.OpenAsync();
                await using var command = connection.CreateCommand();
                command.CommandText = $"SELECT COUNT(*) FROM [{options.SchemaName}].[{options.MessageTable}] WHERE queue = @queue;";
                command.Parameters.AddWithValue("@queue", options.DeadLetterQueue);
                return Convert.ToInt64(await command.ExecuteScalarAsync());
            }

            case MatrixTransport.MongoDb:
            {
                var options = harness.Provider.GetRequiredService<IOptions<MongoDbAsyncResponseTransportOptions>>().Value;
                var database = new MongoClient(Backends.Require(Backends.MongoDb, "mongodb")).GetDatabase(options.DatabaseName);
                return await database.GetCollection<BsonDocument>(options.MessageCollection)
                    .CountDocumentsAsync(Builders<BsonDocument>.Filter.Eq("queue", options.DeadLetterQueue));
            }

            case MatrixTransport.Redis:
            {
                var options = harness.Provider.GetRequiredService<IOptions<RedisAsyncResponseTransportOptions>>().Value;
                await using var multiplexer = await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(
                    Backends.Require(Backends.Redis, "redis"));
                return await multiplexer.GetDatabase().StreamLengthAsync($"{options.KeyPrefix}:transport:deadletter");
            }

            case MatrixTransport.Nats:
            {
                var options = harness.Provider.GetRequiredService<IOptions<NatsAsyncResponseTransportOptions>>().Value;
                var schema = new NatsTransportSubjectSchema(options);
                await using var connection = new NatsConnection(new NatsOpts { Url = Backends.Require(Backends.Nats, "nats") });
                var stream = await new NatsJSContext(connection).GetStreamAsync(schema.DeadLetterStream);
                return (long)stream.Info.State.Messages;
            }

            case MatrixTransport.Kafka:
            {
                var options = harness.Provider.GetRequiredService<IOptions<KafkaAsyncResponseTransportOptions>>().Value;
                var topic = new KafkaTransportTopicSchema(options).WorkerTopic + options.DeadLetterTopicSuffix;
                using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
                {
                    BootstrapServers = Backends.Require(Backends.Kafka, "kafka"),
                    GroupId = $"dlq-count-{Guid.NewGuid():N}",
                    AutoOffsetReset = AutoOffsetReset.Earliest,
                    EnablePartitionEof = true
                }).Build();
                consumer.Subscribe(topic);
                var count = 0L;
                var idleUntil = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (DateTime.UtcNow < idleUntil)
                {
                    var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                    if (result is null)
                        continue;
                    if (result.IsPartitionEOF)
                        break;
                    count++;
                }

                consumer.Close();
                return count;
            }

            case MatrixTransport.RabbitMq:
            {
                var options = harness.Provider.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>().Value;
                var factory = new global::RabbitMQ.Client.ConnectionFactory { Uri = new Uri(Backends.Require(Backends.RabbitMq, "rabbitmq")) };
                await using var connection = await factory.CreateConnectionAsync();
                await using var channel = await connection.CreateChannelAsync();
                var declared = await channel.QueueDeclarePassiveAsync(options.DeadLetterQueue!);
                return declared.MessageCount;
            }

            case MatrixTransport.Sqs:
            {
                var options = harness.Provider.GetRequiredService<IOptions<AsyncResponse.Transports.SQS.SqsAsyncResponseOptions>>().Value;
                using var client = new AmazonSQSClient(
                    new BasicAWSCredentials("test", "test"),
                    new AmazonSQSConfig { ServiceURL = Backends.Require(Backends.LocalStack, "localstack"), AuthenticationRegion = "us-east-1" });
                var queueUrl = (await client.GetQueueUrlAsync($"{options.WorkerQueue}{options.DeadLetterQueueSuffix}")).QueueUrl;
                var attributes = await client.GetQueueAttributesAsync(queueUrl, ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"]);
                return attributes.ApproximateNumberOfMessages + attributes.ApproximateNumberOfMessagesNotVisible;
            }

            case MatrixTransport.AzureServiceBus:
            {
                var options = harness.Provider.GetRequiredService<IOptions<AzureServiceBusAsyncResponseOptions>>().Value;
                await using var client = new ServiceBusClient(Backends.Require(Backends.AzureServiceBus, "servicebus"));
                await using var receiver = client.CreateReceiver(
                    options.WorkerQueue,
                    new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter, ReceiveMode = ServiceBusReceiveMode.PeekLock });
                var messages = await receiver.PeekMessagesAsync(50);
                return messages.Count;
            }

            case MatrixTransport.GooglePubSub:
            {
                var options = harness.Provider.GetRequiredService<IOptions<GooglePubSubAsyncResponseOptions>>().Value;
                var subscriber = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
                var subscription = SubscriptionName.FromProjectSubscription(
                    options.ProjectId!, $"{harness.Names.PubSubBase}-dead-sub");
                var response = await subscriber.PullAsync(subscription, maxMessages: 25);
                return response.ReceivedMessages.Count;
            }

            default:
                return 0;
        }
    }

    // ----- Dead letters that go back -----

    /// <summary>
    /// docs/dead-letters.md prints a statement that puts dead letters back, and an operator runs it while a run or a wait stands
    /// still. So it is run here as it is printed. The dead letters of both roles lie in one place, and a response that comes among
    /// the jobs is acknowledged and gone: each has to find its own way back.
    /// </summary>
    [Fact]
    public async Task Contract_DeadLetters_GoBackWhereTheyCameFrom_ByTheDocumentedStatement()
    {
        if (Transport == MatrixTransport.InMemory)
            Assert.Skip($"{Transport} keeps no dead letters.");
        if (Transport is not (MatrixTransport.PostgreSql or MatrixTransport.SqlServer or MatrixTransport.MongoDb or MatrixTransport.Redis))
            Assert.Skip($"{Transport}: docs/dead-letters.md names a tool of the broker for this, not a statement for the server.");

        // A single attempt each: a statement that left the count as it was would have the next one refused.
        var channelIsAway = true;
        await using var harness = await CreateHarnessAsync(
            new MatrixTransportTuning { MaxDeliveryAttempts = 1, DeadLetterEnabled = true },
            configureRegistration: builder =>
            {
                builder.Services.Wrap<IAsyncResponseIngress>(ingress => new RefusingIngress(ingress, () => Volatile.Read(ref channelIsAway)));
                builder.Services
                    .PostConfigure<PostgreSqlAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.MaxDeliveryAttempts = 1)
                    .PostConfigure<SqlServerAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.MaxDeliveryAttempts = 1)
                    .PostConfigure<MongoDbAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.MaxDeliveryAttempts = 1)
                    .PostConfigure<RedisAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.MaxDeliveryAttempts = 1);
            });
        await using var remote = await RemoteSystem.ConnectAsync(harness, Backends);
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var asked = harness.Names.NewCorrelationId("asked");
        var worked = harness.Names.NewCorrelationId("worked");
        await using var waiter = await harness.Subscriber.CreateResponseWaiter<MatrixResult>(asked, timeout: Generous * 6);

        probe.FailNextCalls(1);
        await EnqueueAsync(harness, worked, token: 8);
        await remote.AnswerAsync(asked, MatrixStatus.Completed, "put back");
        await UntilDeadLettersAsync(harness, 2);
        Assert.False(waiter.ResponseTask.IsCompleted);

        Volatile.Write(ref channelIsAway, false);
        await PutBackAsDocumentedAsync(harness);

        Assert.Equal("put back", (await ExpectAsync(waiter.ResponseTask, harness, "the response that was put back")).Message);
        await EventuallyAsync(() => probe.SuccessCount == 1, "the job that was put back succeeds", harness);
        Assert.Equal(2, probe.CallCount);
        Assert.All(probe.Calls, call => Assert.Equal((8, worked), (call.Token, call.CorrelationId)));
        await UntilDeadLettersAsync(harness, 0);
    }

    private async Task UntilDeadLettersAsync(MatrixHarness harness, long expected)
    {
        var found = -1L;
        for (var deadline = DateTime.UtcNow + Generous * 2; DateTime.UtcNow < deadline; await Task.Delay(PollInterval))
        {
            found = await CountDeadLetteredJobsAsync(harness);
            if (found == expected)
                return;
        }

        Assert.Fail($"{Transport}: {found} dead letters instead of {expected}. Subscriber diagnostics: {harness.Diagnostics.Summary()}.");
    }

    /// <summary>Puts one of two dead letters back by its id, and then the rest without one, the two ways that the page describes.</summary>
    private async Task PutBackAsDocumentedAsync(MatrixHarness harness)
    {
        switch (Transport)
        {
            case MatrixTransport.PostgreSql:
            {
                var options = harness.Provider.GetRequiredService<IOptions<PostgreSqlAsyncResponseTransportOptions>>().Value;
                var table = $"\"{options.SchemaName}\".\"{options.MessageTable}\"";
                var statement = Documented("PostgreSQL", "sql").Replace("public.asyncresponse_transport_messages", table, StringComparison.Ordinal);
                await using var dataSource = NpgsqlDataSource.Create(Backends.Require(Backends.PostgreSql, "postgresql"));
                await using var find = dataSource.CreateCommand($"SELECT id::text FROM {table} WHERE queue = 'deadletter' LIMIT 1;");
                var id = (string)(await find.ExecuteScalarAsync())!;
                await using var one = dataSource.CreateCommand(statement.Replace("<id>", id, StringComparison.Ordinal));
                Assert.Equal(1, await one.ExecuteNonQueryAsync());
                await using var rest = dataSource.CreateCommand(WithoutTheIdLine(statement));
                Assert.Equal(1, await rest.ExecuteNonQueryAsync());
                break;
            }

            case MatrixTransport.SqlServer:
            {
                var options = harness.Provider.GetRequiredService<IOptions<SqlServerAsyncResponseTransportOptions>>().Value;
                var table = $"[{options.SchemaName}].[{options.MessageTable}]";
                var statement = Documented("SQL Server", "sql").Replace("dbo.asyncresponse_transport_messages", table, StringComparison.Ordinal);
                await using var connection = new SqlConnection(Backends.Require(Backends.SqlServer, "sqlserver"));
                await connection.OpenAsync();
                await using var command = connection.CreateCommand();
                command.CommandText = $"SELECT TOP (1) CONVERT(nvarchar(36), id) FROM {table} WHERE queue = N'deadletter';";
                var id = (string)(await command.ExecuteScalarAsync())!;
                command.CommandText = statement.Replace("<id>", id, StringComparison.Ordinal);
                Assert.Equal(1, await command.ExecuteNonQueryAsync());
                command.CommandText = WithoutTheIdLine(statement);
                Assert.Equal(1, await command.ExecuteNonQueryAsync());
                break;
            }

            case MatrixTransport.MongoDb:
            {
                var options = harness.Provider.GetRequiredService<IOptions<MongoDbAsyncResponseTransportOptions>>().Value;
                var messages = new MongoClient(Backends.Require(Backends.MongoDb, "mongodb")).GetDatabase(options.DatabaseName)
                    .GetCollection<BsonDocument>(options.MessageCollection);
                var statement = Documented("MongoDB", "js");
                var dead = await messages.Find(Builders<BsonDocument>.Filter.Eq("queue", "deadletter")).FirstAsync();
                var id = dead["_id"].AsBsonBinaryData.ToGuid(GuidRepresentation.Standard).ToString();
                Assert.Equal(1, await RunUpdateManyAsync(messages, statement.Replace("<id>", id, StringComparison.Ordinal)));
                Assert.Equal(1, await RunUpdateManyAsync(messages, statement.Replace(", _id: UUID(\"<id>\")", "", StringComparison.Ordinal)));
                break;
            }

            case MatrixTransport.Redis:
            {
                var options = harness.Provider.GetRequiredService<IOptions<RedisAsyncResponseTransportOptions>>().Value;
                var script = Documented("Redis Streams", "lua");
                await using var multiplexer = await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(Backends.Require(Backends.Redis, "redis"));
                var redis = multiplexer.GetDatabase();
                var deadLetters = $"{options.KeyPrefix}:transport:deadletter";
                foreach (var entry in await redis.StreamRangeAsync(deadLetters))
                {
                    // Not into another stream, also not by mistake.
                    await Assert.ThrowsAsync<StackExchange.Redis.RedisServerException>(
                        () => redis.ScriptEvaluateAsync(script, [deadLetters, $"{options.KeyPrefix}:transport:other"], [entry.Id]));
                    Assert.Equal(1L, (long)await redis.ScriptEvaluateAsync(script, [deadLetters, entry["sourceStream"].ToString()], [entry.Id]));
                }

                break;
            }

            default:
                throw new InvalidOperationException($"docs/dead-letters.md has no statement for {Transport}.");
        }

        static string WithoutTheIdLine(string statement)
            => string.Join('\n', statement.Split('\n').Where(static line => !line.Contains("<id>", StringComparison.Ordinal)));
    }

    /// <summary>Runs an <c>updateMany</c> that is written for mongosh. The driver reads the notation of its arguments.</summary>
    private static async Task<long> RunUpdateManyAsync(IMongoCollection<BsonDocument> messages, string statement)
    {
        const string call = "db.asyncresponse_transport_messages.updateMany(";
        statement = System.Text.RegularExpressions.Regex.Replace(statement, "//[^\n]*", "").Trim();
        Assert.True(statement.StartsWith(call, StringComparison.Ordinal) && statement.EndsWith(')'), $"This is no updateMany: {statement}");

        var arguments = global::MongoDB.Bson.Serialization.BsonSerializer.Deserialize<BsonArray>($"[{statement[call.Length..^1]}]");
        BsonDocument[] stages = [.. arguments[1].AsBsonArray.Select(static stage => stage.AsBsonDocument)];
        return (await messages.UpdateManyAsync(arguments[0].AsBsonDocument, Builders<BsonDocument>.Update.Pipeline(stages))).ModifiedCount;
    }

    /// <summary>The first block of <paramref name="language"/> that docs/dead-letters.md prints in <paramref name="section"/>.</summary>
    private static string Documented(string section, string language)
    {
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (root is not null && !File.Exists(Path.Combine(root.FullName, "AsyncResponse.slnx")))
            root = root.Parent;
        Assert.True(root is not null, $"No repository above {AppContext.BaseDirectory}.");

        var page = File.ReadAllText(Path.Combine(root.FullName, "docs", "dead-letters.md")).ReplaceLineEndings("\n");
        var start = page.IndexOf($"\n### {section}\n", StringComparison.Ordinal);
        Assert.True(start >= 0, $"docs/dead-letters.md has no section '{section}'.");
        var block = System.Text.RegularExpressions.Regex.Match(
            page[start..], $"```{language}\n(.*?)\n```", System.Text.RegularExpressions.RegexOptions.Singleline);
        Assert.True(block.Success, $"docs/dead-letters.md prints no {language} for '{section}'.");
        return block.Groups[1].Value;
    }

    // ----- g. The publisher's transaction -----
    //
    // An application that publishes a job next to its own database writes does both in one
    // TransactionScope and expects one outcome. Whether it gets that depends on the transport, and the
    // job itself must be outside the transaction on every one of them.

    [Fact]
    public async Task Contract_ARolledBackTransaction_TakesItsJobWithIt_WhereTheTransportCanJoin()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();

        // Disposed without Complete: rolled back.
        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("rolledback"), token: 41);

        if (!Capabilities.JoinsCallersTransaction)
        {
            // Pinned rather than skipped: an application has to know, before it publishes next to its
            // own writes, that these transports do not take the job back.
            Assert.Equal(41, (await ExpectAsync(probe.FirstCall.Task, harness, "the job of the rolled-back transaction")).Token);
            return;
        }

        // A later job runs, so the queue is being consumed, and the rolled-back one is not in it.
        await EnqueueAsync(harness, harness.Names.NewCorrelationId("after"), token: 42);
        await EventuallyAsync(() => probe.Calls.Any(call => call.Token == 42), "the job published after the rollback executes", harness);
        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.Equal([42], probe.Calls.Select(call => call.Token));
    }

    [Fact]
    public async Task Contract_ACommittedTransaction_LeavesExactlyOneJob()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("committed"), token: 43);
            scope.Complete();
        }

        Assert.Equal(43, (await ExpectAsync(probe.FirstCall.Task, harness, "the job of the committed transaction")).Token);
        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.Equal(1, probe.CallCount);
    }

    [Fact]
    public async Task Contract_AJobNeverRunsInsideItsPublishersTransaction()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("ambient"), token: 44);

            // Where the job is out at once it runs while the transaction is still open. Work that joined
            // it would vanish with a rollback, although the job had reported success.
            if (!Capabilities.JoinsCallersTransaction)
                await ExpectAsync(probe.FirstCall.Task, harness, "the job published inside an open transaction");
            scope.Complete();
        }

        var observed = await ExpectAsync(probe.FirstCall.Task, harness, "the job of the committed transaction");
        Assert.Equal(44, observed.Token);
        Assert.False(observed.InTransaction, $"{Transport}: the job ran inside its publisher's transaction.");
    }

    // ----- h. A holder that is gone -----

    [Fact]
    public async Task Contract_AJobWhoseHolderIsGone_ReachesAPeer()
    {
        if (BackendLine.WhyNot(Transport) is { } reason)
            Assert.Skip($"{Transport}: {reason}");

        // The other half of the fact about finished jobs. One that a process has taken and never settles,
        // because it died, is nobody's until the hold on it has ended; then somebody else has to get it.
        var names = new MatrixNames(Cell, Guid.NewGuid().ToString("N"));
        var tuning = new MatrixTransportTuning { UnsettledRedeliveryHorizon = TimeSpan.FromSeconds(5) };
        await using var line = BackendLine.To(Transport, Backends);
        await using var holder = await line.ConnectAsync(backends => CreateHarnessAsync(tuning, sharedNames: names, backends: backends));
        var holderProbe = holder.Provider.GetRequiredService<TransportProbe>();
        holderProbe.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await EnqueueAsync(holder, names.NewCorrelationId("orphan"), token: 61);
            await ExpectAsync(holderProbe.GateReached.Task, holder, "the job, at its first holder,");

            await using var peer = await CreateHarnessAsync(tuning, sharedNames: names, teardownNamespaces: false);
            var peerProbe = peer.Provider.GetRequiredService<TransportProbe>();
            line.Cut();
            // The emulators hold a job for a minute.
            await EventuallyAsync(() => peerProbe.Calls.Any(call => call.Token == 61), "a peer gets the job whose holder is gone", peer, Generous * 4);
        }
        finally
        {
            // With its network back the holder can stop as any host does. Its own run of the job ends now,
            // after the peer's, and has nothing left to settle.
            line.Restore();
            holderProbe.Gate.TrySetResult();
        }
    }

    // ----- i. Flows that wait -----
    //
    // A durable flow waits for an answer inside the job that runs it, and that job stays unsettled for as
    // long: it is what wakes the run up again when its process dies. So the jobs behind it must not have to
    // wait with it, and the broker must not give it to somebody else meanwhile.

    [Fact]
    public async Task Contract_AFlowThatWaits_LetsOtherJobsRun_AndGoesOnWhenNoneIsRunning()
    {
        await using var harness = await CreateHarnessAsync(withLifetime: true);
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var flowId = await harness.Flows.StartAsync<AskingFlow, AskingInput>(new AskingInput());
        var question = await ExpectAsync(probe.QuestionOf(flowId), harness, "the question of the flow");

        if (Capabilities.BehindAWaitingFlow == JobsBehindAWaitingFlow.WaitInItsPartition)
        {
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("behind"), token: 51);
            await harness.Publisher.SetResponse(new MatrixResult { Status = MatrixStatus.Completed }, question);
            await EventuallyAsync(() => probe.Has("job 51 ended"), "the job behind the flow runs once the flow has ended", harness);
            Assert.Equal(["the flow went on", "job 51 ended"], probe.Journal);
            return;
        }

        // The answer is still to come, and may be days away.
        await EnqueueAsync(harness, harness.Names.NewCorrelationId("beside"), token: 51);
        await EventuallyAsync(() => probe.Has("job 51 ended"), "a job runs while the flow before it waits for its answer", harness);

        // Now it comes while the next job runs.
        probe.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("during"), token: 52);
            await ExpectAsync(probe.GateReached.Task, harness, "the job that is running when the answer comes");
            await harness.Publisher.SetResponse(new MatrixResult { Status = MatrixStatus.Completed }, question);
            await EventuallyAsync(
                harness, flowId, state => state.Steps?.GetValueOrDefault("ask") is { Completed: true }, "the answer is stored, whatever else is running");

            // A flow that does not wait for its turn goes on right after that. One that does gives no sign, so
            // the job only stays for a moment that would be long enough for the other kind.
            await Task.Delay(TimeSpan.FromMilliseconds(250));
        }
        finally
        {
            probe.Gate.TrySetResult();
        }

        await EventuallyAsync(harness, flowId, state => state.Status == FlowRunStatus.Succeeded, "the flow goes on");

        // An application may count on its jobs not running beside each other where the transport runs one at a time.
        if (Capabilities.BehindAWaitingFlow == JobsBehindAWaitingFlow.TakeItsPlace)
            Assert.Equal(["job 51 ended", "job 52 ended", "the flow went on"], probe.Journal);
    }

    [Fact]
    public async Task Contract_AStepMayWaitForAJobOfItsOwnQueue()
    {
        await using var harness = await CreateHarnessAsync(withLifetime: true);
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var behindTheFlow = Capabilities.BehindAWaitingFlow == JobsBehindAWaitingFlow.WaitInItsPartition;
        var flowId = await harness.Flows.StartAsync<AskingFlow, AskingInput>(new AskingInput
        {
            AnsweredByAJob = true,
            // Without a limit that matters where the answer can come at all.
            TimeoutSeconds = behindTheFlow ? 3 : AskingInput.NoLimit
        });
        await EventuallyAsync(harness, flowId, state => state.Status == FlowRunStatus.Succeeded, "the flow gets its answer from a job of the same queue");

        if (!behindTheFlow)
        {
            Assert.Equal(["the answering job ran", "the flow went on"], probe.Journal);
            return;
        }

        // The job is in the partition that the flow holds, so it runs only after the flow has given up. With
        // more partitions it may be in another one, but nothing promises that.
        await EventuallyAsync(() => probe.Has("the answering job ran"), "the answering job runs once the flow has ended", harness);
        Assert.Equal(["the flow went on without an answer", "the answering job ran"], probe.Journal);
    }

    [Fact]
    public async Task Contract_AFlowThatWaitsLongerThanAnyHold_IsNotGivenToAPeer()
    {
        if (Capabilities.Hold is DeliveryHold.TheHostItself or DeliveryHold.TheAssignmentOfItsPartition)
        {
            Assert.Skip(
                $"{Transport}: " + (Capabilities.Hold is DeliveryHold.TheHostItself
                    ? "there is no peer to give a job to."
                    : "a peer that joins may be given the partition, and with it the job of the flow that waits there."));
        }

        // Renewed at a third of it, so a machine that stands still for a few seconds loses no hold.
        var horizon = TimeSpan.FromSeconds(10);
        var tuning = new MatrixTransportTuning { UnsettledRedeliveryHorizon = horizon };
        var names = new MatrixNames(Cell, Guid.NewGuid().ToString("N"));
        await using var harness = await CreateHarnessAsync(tuning, sharedNames: names, withLifetime: true);
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var flowId = await harness.Flows.StartAsync<AskingFlow, AskingInput>(new AskingInput());
        var question = await ExpectAsync(probe.QuestionOf(flowId), harness, "the question of the flow");
        var waitingSince = System.Diagnostics.Stopwatch.GetTimestamp();

        // Keeps the holder busy, or the job of the flow could come back to it instead of the peer, unnoticed.
        probe.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("meanwhile"), token: 71);
            await ExpectAsync(probe.GateReached.Task, harness, "a job, while the flow before it waits,");

            // The start job carries the ledger. So a peer that is given it runs the flow too, from the
            // beginning, in the store of its own that it has here.
            await using var peer = await CreateHarnessAsync(tuning, sharedNames: names, teardownNamespaces: false, withLifetime: true);
            var peerProbe = peer.Provider.GetRequiredService<TransportProbe>();
            var remaining = UnsettledRedeliveryWindow(horizon) - System.Diagnostics.Stopwatch.GetElapsedTime(waitingSince);
            if (remaining > TimeSpan.Zero)
                await Task.Delay(remaining);
            Assert.False(
                peerProbe.QuestionOf(flowId).IsCompleted,
                $"{Transport}: a peer was given the job of a flow that is still waiting on its host. The hold on it was not renewed. " +
                $"Subscriber diagnostics: {harness.Diagnostics.Summary()}.");
            Assert.Empty(peerProbe.Calls); // nor the one that is running
        }
        finally
        {
            probe.Gate.TrySetResult();
        }

        await EventuallyAsync(() => probe.Has("job 71 ended"), "the job ends", harness);
        await harness.Publisher.SetResponse(new MatrixResult { Status = MatrixStatus.Completed }, question);
        await EventuallyAsync(harness, flowId, state => state.Status == FlowRunStatus.Succeeded, "the flow goes on after its long wait");
        Assert.Equal(["job 71 ended", "the flow went on"], probe.Journal);
    }

    // ----- j. The response queue -----
    //
    // Answers of remote systems come in over a queue of their own, and one is settled only once its waiter
    // has taken it. A waiter can take its time over that.

    [Fact]
    public async Task Contract_ABusyWaiter_DoesNotHoldUpTheAnswersOfOthers()
    {
        SkipWithoutAResponseQueue();
        await using var harness = await CreateHarnessAsync(new MatrixTransportTuning { Partitions = 2 });
        await using var remote = await RemoteSystem.ConnectAsync(harness, Backends);
        var busy = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var busyId = harness.Names.NewCorrelationId("busy");
        await using var busyWaiter = await harness.Subscriber.CreateResponseWaiter<MatrixResult>(
            busyId,
            async _ =>
            {
                busy.TrySetResult(true);
                await release.Task;
                return true;
            },
            Generous * 4);
        var others = new List<(string Id, IAsyncResponseWaiter<MatrixResult> Waiter)>();
        try
        {
            for (var index = 0; index < 5; index++)
            {
                var id = harness.Names.NewCorrelationId($"other{index}");
                others.Add((id, await harness.Subscriber.CreateResponseWaiter<MatrixResult>(id, timeout: Generous * 4)));
            }

            await remote.AnswerAsync(busyId, MatrixStatus.Completed);
            await ExpectAsync(busy.Task, harness, "the answer whose waiter is busy with it");

            // Kafka goes on with other partitions only, so there the others have one of their own.
            foreach (var (id, _) in others)
                await remote.AnswerAsync(id, MatrixStatus.Completed, partition: 1);
            foreach (var (id, waiter) in others)
                await ExpectAsync(waiter.ResponseTask, harness, $"the answer for {id}, while the waiter of an earlier one is busy,");
            Assert.False(busyWaiter.ResponseTask.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
            foreach (var (_, waiter) in others)
                await waiter.DisposeAsync();
        }

        await ExpectAsync(busyWaiter.ResponseTask, harness, "the answer of the busy waiter, once it has taken it,");
    }

    [Fact]
    public async Task Contract_TheAnswersOfOneWait_KeepTheirOrder()
    {
        SkipWithoutAResponseQueue();
        if (!Capabilities.OrderedResponses)
            Assert.Skip($"{Transport}: the queue itself promises no order.");

        await using var harness = await CreateHarnessAsync(
            configureRegistration: builder => builder.Services.Wrap<IAsyncResponseIngress>(ingress => new UnevenIngress(ingress)));
        await using var remote = await RemoteSystem.ConnectAsync(harness, Backends);
        var correlationId = harness.Names.NewCorrelationId("progress");
        var allSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new ConcurrentQueue<string?>();
        await using var waiter = await harness.Subscriber.CreateResponseWaiter<MatrixResult>(
            correlationId,
            async answer =>
            {
                // The first one takes until all the others are on their way, so there is somebody to overtake.
                if (received.IsEmpty)
                    await allSent.Task;
                received.Enqueue(answer.Message);
                return answer.Status == MatrixStatus.Completed;
            },
            Generous * 4);

        string[] sent = [.. Enumerable.Range(1, 20).Select(step => $"step {step}"), "done"];
        try
        {
            foreach (var message in sent)
            {
                await remote.AnswerAsync(correlationId, message == "done" ? MatrixStatus.Completed : MatrixStatus.Running, message);
                await Task.Delay(TimeSpan.FromMilliseconds(5)); // the database queues order by a time in milliseconds
            }
        }
        finally
        {
            allSent.TrySetResult();
        }

        await ExpectAsync(waiter.ResponseTask, harness, "the last answer");
        Assert.Equal(sent, received);
    }

    [Fact]
    public async Task Contract_AnAnswerThatBelongsToNobody_IsNotQuotedInTheLog_AndDoesNotHoldUpTheNext()
    {
        SkipWithoutAResponseQueue();
        await using var harness = await CreateHarnessAsync();
        await using var remote = await RemoteSystem.ConnectAsync(harness, Backends);
        var correlationId = harness.Names.NewCorrelationId("next");
        await using var waiter = await harness.Subscriber.CreateResponseWaiter<MatrixResult>(correlationId, timeout: Generous * 4);
        var logged = harness.Diagnostics.Entries.Count;

        await remote.SendAsync($$"""{"Account":"{{Confidential.Marker}}","Status":2}""");
        await remote.SendAsync($"{Confidential.Marker} is no JSON");
        await remote.AnswerAsync(correlationId, MatrixStatus.Completed);

        await ExpectAsync(waiter.ResponseTask, harness, "the answer behind two that name no wait");
        await EventuallyAsync(() => harness.Diagnostics.Entries.Count >= logged + 2, "the log says of both that they could not be delivered", harness);
    }

    private void SkipWithoutAResponseQueue()
    {
        if (!Capabilities.ReplyTarget)
            Assert.Skip($"{Transport} has no response queue: the application hands the answers it receives to the ingress itself.");
    }

    // ----- k. A run that sleeps through a deploy -----

    [Fact]
    public async Task Contract_ASleepingRun_OutlivesItsHost_AndThenAwaitsItsChild()
    {
        // Longer than TimerInProcessThreshold, so the run gives its worker up where the transport can deliver
        // a wake-up later, and waits inside its job where it cannot. Also long enough for the next host to be
        // there before the time is up, which makes it wait out the rest.
        var survives = Capabilities.DurableWhileConsumerIsDown;
        var nap = TimeSpan.FromSeconds(survives ? 6 : 2);
        var names = new MatrixNames(Cell with { Store = MatrixStore.Sqlite }, Guid.NewGuid().ToString("N"));
        var probe = new TransportProbe(); // of both hosts: they live in this process

        var host = await StartHostAsync(isLast: !survives);
        try
        {
            var flowId = await host.Flows.StartAsync<NappingFlow, NapInput>(new NapInput { Seconds = nap.TotalSeconds });
            await EventuallyAsync(host, flowId, state => state.Steps?.ContainsKey("nap") is true, "the run falls asleep");
            if (survives)
            {
                await host.DisposeAsync();
                host = await StartHostAsync(isLast: true);
            }

            await Task.Delay(nap);
            await EventuallyAsync(host, flowId, state => state.Status == FlowRunStatus.Succeeded, "the run wakes up, awaits its child and ends");
        }
        finally
        {
            await host.DisposeAsync();
        }

        Assert.Equal(["before the nap", "the child ran", "after the child"], probe.Journal);
        var slept = probe.Between("before the nap", "the child ran");
        Assert.True(slept >= nap - TimeSpan.FromSeconds(1), $"{Transport}: the run slept {slept.TotalSeconds:0.0} s of {nap.TotalSeconds:0} s.");

        // The ledger is a file, so the next host finds the run. What a stopping host hands back may be the next
        // one's only once the hold on it has lapsed.
        Task<MatrixHarness> StartHostAsync(bool isLast)
            => CreateHarnessAsync(
                new MatrixTransportTuning { UnsettledRedeliveryHorizon = TimeSpan.FromSeconds(5) },
                sharedNames: names,
                teardownNamespaces: isLast,
                store: MatrixStore.Sqlite,
                withLifetime: true,
                configureFlows: options => options.TimerInProcessThreshold = TimeSpan.FromSeconds(1),
                probe: probe);
    }

    // ----- l. What a host says of itself -----

    [Fact]
    public async Task Contract_EverySubscriberOfAStartedHost_ReportsThatItReceives()
    {
        await using var harness = await CreateHarnessAsync();
        var states = harness.Provider.GetRequiredService<SubscriberStates>();

        // The harness has seen a job arrive by now, but the response queue is as empty as it was: an answer without a message
        // has to count as well, or an idle host would look like one that its broker refuses.
        var deadline = DateTime.UtcNow + Generous;
        while (!AllReceive())
        {
            Assert.True(DateTime.UtcNow < deadline, $"{Transport}: {Report()}. Subscriber diagnostics: {harness.Diagnostics.Summary()}.");
            await Task.Delay(PollInterval);
        }

        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.True(AllReceive(), $"{Transport} while idle: {Report()}. Subscriber diagnostics: {harness.Diagnostics.Summary()}.");

        // The in-process queue has no broker that could refuse it, and no responses come over it.
        bool AllReceive()
            => (Transport is MatrixTransport.InMemory || states.All.Select(state => state.Role).Order(StringComparer.Ordinal).SequenceEqual(["response", "worker"]))
                && states.All.All(state => state.Condition is SubscriberCondition.Receiving);

        string Report()
            => $"{states.All.Length} subscribers: {string.Join(", ", states.All.Select(state => $"{state.Role} of '{state.Source}' {state.Condition} for {state.InThisConditionFor}"))}";
    }

    [Fact]
    public async Task Contract_TheExecutionOfAJob_LeadsBackToTheTraceThatEnqueuedIt()
    {
        await using var harness = await CreateHarnessAsync();
        var probe = harness.Provider.GetRequiredService<TransportProbe>();
        var executions = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == AsyncResponseDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = span =>
            {
                if (span.OperationName == "asyncresponse.worker.execute")
                    executions.Enqueue(span);
            }
        };
        ActivitySource.AddActivityListener(listener);

        ActivityTraceId request;
        using (var activity = new Activity("request").SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            request = activity.TraceId;
            await EnqueueAsync(harness, harness.Names.NewCorrelationId("trace"), token: 31);
        }

        await ExpectAsync(probe.FirstCall.Task, harness, "the job");

        // In-process the job stays in that trace. Across a broker it has one of its own, and a link.
        await EventuallyAsync(
            () => executions.Any(span => span.TraceId == request || span.Links.Any(link => link.Context.TraceId == request)),
            "the span of the job's execution leads back to the request",
            harness);
    }

    // ----- Harness -----

    private async Task<MatrixHarness> CreateHarnessAsync(
        MatrixTransportTuning? tuning = null,
        MatrixNames? sharedNames = null,
        bool startSubscribers = true,
        bool teardownNamespaces = true,
        MatrixBackends? backends = null,
        MatrixStore store = MatrixStore.InMemory,
        bool withLifetime = false,
        Action<DurableFlowOptions>? configureFlows = null,
        TransportProbe? probe = null,
        Action<AsyncResponseRegistrationBuilder>? configureRegistration = null)
        => await MatrixHarness.CreateAsync(
            Cell with { Store = store },
            backends ?? Backends,
            services =>
            {
                services.AddSingleton(probe ?? new TransportProbe());
                services.AddSingleton<ITransportWorkerService, TransportWorkerService>();
            },
            // Every fact in a suite runs the same cell, so without a per-host discriminator they would
            // all address one queue — and a fact that deliberately parks a poison message would then
            // deliver it to whichever fact ran next.
            sharedNames: sharedNames ?? new MatrixNames(Cell, Guid.NewGuid().ToString("N")),
            // The harness always registers a durable-flow store, and startup refuses early ACK
            // alongside one unless the trade-off is accepted explicitly — flow wake-ups ride the
            // worker queue, so an early ACK can strand a run. The early-ACK fact is about the ack
            // mode, not that guard (which AsyncResponseStartupValidator's own tests cover), so it
            // accepts it here.
            configureDurableFlows: options =>
            {
                options.AllowEarlyAckWorkerSubscriber = tuning?.EarlyAck ?? false;
                configureFlows?.Invoke(options);
            },
            tuning: tuning,
            startSubscribers: startSubscribers,
            teardownNamespaces: teardownNamespaces,
            withLifetime: withLifetime,
            configureRegistration: builder =>
            {
                builder
                    .WithContextPropagator<TransportTenantPropagator>()
                    .WithDurableFlow<AskingFlow, AskingInput>()
                    .WithDurableFlow<NappingFlow, NapInput>()
                    .WithDurableFlow<RestedFlow, NapInput>();
                configureRegistration?.Invoke(builder);
            });

    private static async Task EnqueueAsync(
        MatrixHarness harness, string correlationId, int token, bool respond = false, TimeSpan? delay = null)
    {
        AsyncResponseContext.SetCorrelationId(correlationId);
        try
        {
            var builder = harness.Provider.GetRequiredService<IAsyncResponseBuilder>();
            if (delay is { } notBefore)
                await builder.EnqueueWorkerAsync<ITransportWorkerService>(service => service.HandleAsync(token, respond, Confidential.Marker), notBefore);
            else
                await builder.EnqueueWorkerAsync<ITransportWorkerService>(service => service.HandleAsync(token, respond, Confidential.Marker));
        }
        finally
        {
            AsyncResponseContext.ClearCorrelationId();
        }
    }

    private static async Task EnqueueLargeAsync(MatrixHarness harness, string correlationId, string payload)
    {
        AsyncResponseContext.SetCorrelationId(correlationId);
        try
        {
            await harness.Provider.GetRequiredService<IAsyncResponseBuilder>()
                .EnqueueWorkerAsync<ITransportWorkerService>(service => service.HandleLargeAsync(payload));
        }
        finally
        {
            AsyncResponseContext.ClearCorrelationId();
        }
    }

    private async Task EventuallyAsync(Func<bool> condition, string description, MatrixHarness? harness = null, TimeSpan? within = null)
    {
        var limit = within ?? Generous * 2;
        var deadline = DateTime.UtcNow + limit;
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
                return;

            await Task.Delay(PollInterval);
        }

        Assert.Fail(
            $"Timed out after {limit} waiting until {description} ({Transport}). " +
            $"Subscriber diagnostics: {harness?.Diagnostics.Summary() ?? "not captured"}.");
    }

    /// <summary>Waits until the ledger of a run says what <paramref name="condition"/> asks for.</summary>
    private async Task EventuallyAsync(MatrixHarness harness, string flowId, Func<FlowState, bool> condition, string description)
    {
        var deadline = DateTime.UtcNow + Generous * 2;
        FlowState? last = null;
        while (DateTime.UtcNow < deadline)
        {
            last = await harness.Flows.GetStateAsync(flowId);
            if (last is not null && condition(last))
                return;

            await Task.Delay(PollInterval);
        }

        Assert.Fail(
            $"Timed out after {Generous * 2} waiting until {description} ({Transport}). The run is {last?.Status.ToString() ?? "unknown"}" +
            $"{(last?.LastMessage is { } message ? $" ({message})" : string.Empty)}. Subscriber diagnostics: {harness.Diagnostics.Summary()}.");
    }

    /// <summary>
    /// Awaits a delivery, reporting what the transport logged when it never arrives. Every transport
    /// subscriber catches its own failures and retries with backoff, so "nothing arrived" and "the
    /// subscriber could not start" look identical without this.
    /// </summary>
    private async Task<T> ExpectAsync<T>(Task<T> delivery, MatrixHarness harness, string what)
    {
        try
        {
            return await delivery.WaitAsync(Generous);
        }
        catch (TimeoutException)
        {
            Assert.Fail(
                $"{Transport}: {what} did not arrive within {Generous}. " +
                $"Subscriber diagnostics: {harness.Diagnostics.Summary()}.");
            throw;
        }
    }
}

/// <summary>What one worker invocation observed. Compared against what the publisher set.</summary>
public sealed record TransportCall(int Token, string? CorrelationId, string? Tenant, string Secret, bool InTransaction = false);

/// <summary>
/// Records worker invocations and can be told to fail the next N of them. For the facts about flows it also
/// keeps a journal of what flows and jobs did, in order.
/// </summary>
public sealed class TransportProbe
{
    private readonly ConcurrentQueue<TransportCall> _calls = new();
    private readonly ConcurrentQueue<(string What, long At)> _journal = new();
    private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _questions = new(StringComparer.Ordinal);
    private int _failuresRemaining;
    private int _successCount;

    public TaskCompletionSource<TransportCall> FirstCall { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TaskCompletionSource<string> FirstLargeCall { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public IReadOnlyList<TransportCall> Calls => [.. _calls];

    public int CallCount => _calls.Count;

    public int SuccessCount => Volatile.Read(ref _successCount);

    /// <summary>
    /// When set, every invocation signals <see cref="GateReached"/> and then holds until the gate
    /// completes — the shutdown-drain contract's way of keeping a delivered job in flight while
    /// disposal runs. <see cref="GatedCompletions"/> counts holds that ran to completion.
    /// </summary>
    public TaskCompletionSource? Gate { get; set; }

    public TaskCompletionSource<bool> GateReached { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _gatedCompletions;

    public int GatedCompletions => Volatile.Read(ref _gatedCompletions);

    internal async Task HoldAtGateAsync()
    {
        if (Gate is not { } gate)
            return;

        GateReached.TrySetResult(true);
        await gate.Task;
        Interlocked.Increment(ref _gatedCompletions);
    }

    /// <summary>Makes the next <paramref name="count"/> invocations throw, to drive redelivery.</summary>
    public void FailNextCalls(int count) => Volatile.Write(ref _failuresRemaining, count);

    /// <summary>The token of a job that fails every time.</summary>
    public int? Poison { get; set; }

    internal void Record(TransportCall call)
    {
        _calls.Enqueue(call);
        FirstCall.TrySetResult(call);

        // Decrement-and-test rather than a lock: concurrent subscribers may both be in here, and the
        // only thing that matters is that exactly `count` invocations throw.
        if (call.Token == Poison || Interlocked.Decrement(ref _failuresRemaining) >= 0)
            throw new InvalidOperationException("transport conformance: deliberate handler failure");

        Interlocked.Increment(ref _successCount);
    }

    internal void RecordLarge(string payload) => FirstLargeCall.TrySetResult(payload);

    /// <summary>What happened, in order.</summary>
    public IReadOnlyList<string> Journal => [.. _journal.Select(entry => entry.What)];

    /// <summary>Whether <paramref name="what"/> has happened.</summary>
    public bool Has(string what) => _journal.Any(entry => entry.What == what);

    /// <summary>How long after <paramref name="first"/> <paramref name="second"/> happened, by a clock that cannot be set.</summary>
    public TimeSpan Between(string first, string second)
        => System.Diagnostics.Stopwatch.GetElapsedTime(_journal.First(entry => entry.What == first).At, _journal.First(entry => entry.What == second).At);

    /// <summary>Completes with the correlation id once the flow has asked its question.</summary>
    public Task<string> QuestionOf(string flowId) => Question(flowId).Task;

    internal void Note(string what) => _journal.Enqueue((what, System.Diagnostics.Stopwatch.GetTimestamp()));

    internal void Asked(string flowId, string correlationId) => Question(flowId).TrySetResult(correlationId);

    private TaskCompletionSource<string> Question(string flowId)
        => _questions.GetOrAdd(flowId, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));
}

/// <summary>The service whose methods the suite offloads onto the transport.</summary>
public interface ITransportWorkerService
{
    /// <summary>Records the invocation, optionally answering over the response channel.</summary>
    Task HandleAsync(int token, bool respond, string secret);

    /// <summary>Records a large argument, for the payload-size contract.</summary>
    Task HandleLargeAsync(string payload);

    /// <summary>Answers the question of a flow that waits for this job.</summary>
    Task AnswerAsync(string correlationId);
}

/// <inheritdoc />
public sealed class TransportWorkerService(TransportProbe probe, IAsyncResponsePublisher publisher)
    : ITransportWorkerService
{
    /// <inheritdoc />
    public async Task HandleAsync(int token, bool respond, string secret)
    {
        var correlationId = AsyncResponseContext.CorrelationId;

        // Record before responding: the response is what unblocks the waiter, so publishing first
        // would let a fact observe completion before the call was visible to the probe.
        probe.Record(new TransportCall(token, correlationId, TransportTenantContext.Current, secret, InTransaction()));
        await probe.HoldAtGateAsync();
        probe.Note($"job {token} ended");

        // A missing correlation id is itself a contract failure, recorded above; throwing here would
        // instead surface as a redelivery. Only the respond path needs a non-null id.
        if (respond && correlationId is not null)
            await publisher.SetResponse(new MatrixResult { Status = MatrixStatus.Completed }, correlationId);
    }

    /// <inheritdoc />
    public Task HandleLargeAsync(string payload)
    {
        probe.RecordLarge(payload);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task AnswerAsync(string correlationId)
    {
        probe.Note("the answering job ran");
        return publisher.SetResponse(new MatrixResult { Status = MatrixStatus.Completed }, correlationId);
    }

    private static bool InTransaction()
    {
        try
        {
            return Transaction.Current is not null;
        }
        catch (InvalidOperationException)
        {
            // The scope was completed meanwhile, but it is still the publisher's that is current here.
            return true;
        }
    }
}

/// <summary>Ambient application state the propagator carries across the transport hop.</summary>
public static class TransportTenantContext
{
    private static readonly AsyncLocal<string?> Value = new();

    public static string? Current => Value.Value;

    public static void Set(string? tenant) => Value.Value = tenant;
}

/// <summary>
/// Carries <see cref="TransportTenantContext"/> into the worker envelope and back out on the far
/// side — the application-context contract every transport has to honour.
/// </summary>
public sealed class TransportTenantPropagator : IAsyncResponseContextPropagator
{
    private const string Key = "conformance-tenant";

    /// <inheritdoc />
    public void Capture(IDictionary<string, string> carrier)
    {
        if (TransportTenantContext.Current is { Length: > 0 } tenant)
            carrier[Key] = tenant;
    }

    /// <inheritdoc />
    public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
    {
        var previous = TransportTenantContext.Current;
        TransportTenantContext.Set(carrier.TryGetValue(Key, out var tenant) ? tenant : null);
        return new Restoration(previous);
    }

    /// <summary>Puts the ambient value back when the worker's scope ends, as the contract requires.</summary>
    private sealed class Restoration(string? previous) : IDisposable
    {
        public void Dispose() => TransportTenantContext.Set(previous);
    }
}

/// <summary>
/// The ingress, but slower with every other answer. The answers of one wait then only keep their order when the
/// transport hands over one after the other.
/// </summary>
internal sealed class UnevenIngress(IAsyncResponseIngress inner) : IAsyncResponseIngress
{
    private int _answers;

    /// <inheritdoc />
    public async Task HandleResponseMessageAsync(string messageJson, string? correlationId)
    {
        if (Interlocked.Increment(ref _answers) % 2 != 0)
            await Task.Delay(TimeSpan.FromMilliseconds(20));
        await inner.HandleResponseMessageAsync(messageJson, correlationId);
    }

    /// <inheritdoc />
    public Task HandleWorkerMessageAsync(string messageJson) => inner.HandleWorkerMessageAsync(messageJson);

    /// <inheritdoc />
    public bool IsOverInboundBudget(string messageJson) => inner.IsOverInboundBudget(messageJson);
}

/// <summary>The ingress of a host whose channel takes no response for as long as <paramref name="refuses"/> says so.</summary>
internal sealed class RefusingIngress(IAsyncResponseIngress inner, Func<bool> refuses) : IAsyncResponseIngress
{
    /// <inheritdoc />
    public Task HandleResponseMessageAsync(string messageJson, string? correlationId)
        => refuses()
            ? throw new InvalidOperationException("transport conformance: the channel is away")
            : inner.HandleResponseMessageAsync(messageJson, correlationId);

    /// <inheritdoc />
    public Task HandleWorkerMessageAsync(string messageJson) => inner.HandleWorkerMessageAsync(messageJson);

    /// <inheritdoc />
    public bool IsOverInboundBudget(string messageJson) => inner.IsOverInboundBudget(messageJson);
}

/// <summary>What an <see cref="AskingFlow"/> does with its question.</summary>
public sealed class AskingInput
{
    /// <summary>Far longer than any fact takes.</summary>
    public const int NoLimit = 3600;

    /// <summary>Whether a job of the flow's own queue answers. Otherwise the test does.</summary>
    public bool AnsweredByAJob { get; set; }

    /// <summary>How long the flow waits for its answer.</summary>
    public int TimeoutSeconds { get; set; } = NoLimit;

    /// <summary>What must not get into a log.</summary>
    public string Secret { get; set; } = Confidential.Marker;
}

/// <summary>Asks a question, waits for the answer, and goes on.</summary>
public sealed class AskingFlow(TransportProbe probe, IAsyncResponseBuilder jobs) : IDurableFlow<AskingInput>
{
    /// <inheritdoc />
    public async Task ExecuteAsync(IDurableFlowContext flow, AskingInput input)
    {
        try
        {
            await flow.AwaitStepAsync<MatrixResult>(
                "ask",
                async correlationId =>
                {
                    if (input.AnsweredByAJob)
                        await jobs.EnqueueWorkerAsync<ITransportWorkerService>(service => service.AnswerAsync(correlationId));
                    probe.Asked(flow.FlowId, correlationId);
                },
                timeout: TimeSpan.FromSeconds(input.TimeoutSeconds));
        }
        catch (TimeoutException)
        {
            probe.Note("the flow went on without an answer");
            return;
        }

        probe.Note("the flow went on");
    }
}

/// <summary>How long a <see cref="NappingFlow"/> sleeps.</summary>
public sealed class NapInput
{
    /// <summary>The nap, in seconds.</summary>
    public double Seconds { get; set; }

    /// <summary>What must not get into a log.</summary>
    public string Secret { get; set; } = Confidential.Marker;
}

/// <summary>Sleeps, and then has a child do something.</summary>
public sealed class NappingFlow(TransportProbe probe) : IDurableFlow<NapInput>
{
    /// <inheritdoc />
    public async Task ExecuteAsync(IDurableFlowContext flow, NapInput input)
    {
        await flow.StepAsync("before", () => NoteAsync("before the nap"));
        await flow.DelayAsync("nap", TimeSpan.FromSeconds(input.Seconds));
        await flow.AwaitChildFlowAsync<RestedFlow, NapInput>("child", input);
        await flow.StepAsync("after", () => NoteAsync("after the child"));
    }

    private Task NoteAsync(string what)
    {
        probe.Note(what);
        return Task.CompletedTask;
    }
}

/// <summary>The child of a <see cref="NappingFlow"/>.</summary>
public sealed class RestedFlow(TransportProbe probe) : IDurableFlow<NapInput>
{
    /// <inheritdoc />
    public Task ExecuteAsync(IDurableFlowContext flow, NapInput input)
        => flow.StepAsync("work", () =>
        {
            probe.Note("the child ran");
            return Task.CompletedTask;
        });
}

/// <summary>
/// The way from one host to its transport's server, through a relay of its own. Cut, the host is gone for the
/// server as it is after a crash: its connections are reset, and nothing it sends arrives any more.
/// </summary>
internal sealed class BackendLine : IAsyncDisposable
{
    /// <summary>
    /// The name under which the relay stands in for the server. The servers go by it too: it is what the
    /// certificate of the Redis container is for, and the namespace of the Service Bus emulator.
    /// </summary>
    private const string Here = "localhost";

    private const string PubSubVariable = "PUBSUB_EMULATOR_HOST";

    private readonly FaultProxy _relay;
    private readonly MatrixBackends _backends;
    private readonly bool _isPubSub;
    private string? _emulator;

    private BackendLine(FaultProxy relay, MatrixBackends backends, bool isPubSub = false)
    {
        _relay = relay;
        _backends = backends;
        _isPubSub = isPubSub;
    }

    /// <summary>Why a host of this transport cannot be cut off, or null when it can.</summary>
    public static string? WhyNot(MatrixTransport transport) => transport switch
    {
        MatrixTransport.InMemory => "no job outlives its host.",
        MatrixTransport.Kafka => "its client goes to the address that the broker announces, past any relay. KafkaRebalanceIntegrationTests shows who gets what a consumer leaves unsettled.",
        _ => null
    };

    /// <summary>
    /// Resets the host's connections and refuses new ones. Every other host has to have its clients by now: the Pub/Sub
    /// client finds its way by a variable of the whole process, and one that this host builds anew after the cut would go
    /// round the relay and take the job again.
    /// </summary>
    public void Cut()
    {
        if (_isPubSub)
        {
            _emulator = Environment.GetEnvironmentVariable(PubSubVariable);
            Environment.SetEnvironmentVariable(PubSubVariable, $"{Here}:{_relay.Port}");
        }

        _relay.Cut();
    }

    /// <summary>The host can reach its server again.</summary>
    public void Restore()
    {
        if (_emulator is not null)
            Environment.SetEnvironmentVariable(PubSubVariable, _emulator);
        _emulator = null;
        _relay.Restore();
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => _relay.DisposeAsync();

    /// <summary>Puts a relay in front of the server of <paramref name="transport"/>.</summary>
    public static BackendLine To(MatrixTransport transport, MatrixBackends backends)
    {
        switch (transport)
        {
            case MatrixTransport.Redis:
            {
                var redis = StackExchange.Redis.ConfigurationOptions.Parse(backends.Require(backends.Redis, "redis"));
                var (host, port) = redis.EndPoints[0] switch
                {
                    System.Net.DnsEndPoint dns => (dns.Host, dns.Port),
                    System.Net.IPEndPoint ip => (ip.Address.ToString(), ip.Port),
                    var other => throw new InvalidOperationException($"No relay can stand in front of the Redis endpoint {other}.")
                };
                var relay = new FaultProxy(host, port);
                redis.EndPoints.Clear();
                redis.EndPoints.Add(Here, relay.Port);
                return new BackendLine(relay, backends with { Redis = redis.ToString(includePassword: true) });
            }

            case MatrixTransport.Nats:
                return new BackendLine(ToUri(backends.Require(backends.Nats, "nats"), out var nats), backends with { Nats = nats });

            case MatrixTransport.RabbitMq:
                return new BackendLine(ToUri(backends.Require(backends.RabbitMq, "rabbitmq"), out var rabbitMq), backends with { RabbitMq = rabbitMq });

            case MatrixTransport.Sqs:
                return new BackendLine(ToUri(backends.Require(backends.LocalStack, "localstack"), out var localStack), backends with { LocalStack = localStack });

            case MatrixTransport.PostgreSql:
            {
                var postgreSql = new NpgsqlConnectionStringBuilder(backends.Require(backends.PostgreSql, "postgresql"));
                var relay = new FaultProxy(postgreSql.Host!, postgreSql.Port);
                (postgreSql.Host, postgreSql.Port) = (Here, relay.Port);
                return new BackendLine(relay, backends with { PostgreSql = postgreSql.ConnectionString });
            }

            case MatrixTransport.SqlServer:
            {
                var sqlServer = new SqlConnectionStringBuilder(backends.Require(backends.SqlServer, "sqlserver"));
                var address = sqlServer.DataSource.Split(',');
                var relay = new FaultProxy(address[0], int.Parse(address[1], System.Globalization.CultureInfo.InvariantCulture));
                sqlServer.DataSource = $"{Here},{relay.Port}";
                // Otherwise the client itself keeps the host away from a server that is back, for up to a
                // minute: the pool refuses to open connections, and a command waits between its reconnects.
                sqlServer.PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock;
                sqlServer.ConnectRetryCount = 0;
                return new BackendLine(relay, backends with { SqlServer = sqlServer.ConnectionString });
            }

            case MatrixTransport.MongoDb:
            {
                var mongoDb = new MongoUrlBuilder(backends.Require(backends.MongoDb, "mongodb"));
                var relay = new FaultProxy(mongoDb.Server.Host, mongoDb.Server.Port);
                mongoDb.Server = new MongoServerAddress(Here, relay.Port);
                mongoDb.DirectConnection = true;
                return new BackendLine(relay, backends with { MongoDb = mongoDb.ToString() });
            }

            case MatrixTransport.AzureServiceBus:
            {
                var connectionString = backends.Require(backends.AzureServiceBus, "servicebus");
                var address = ServiceBusConnectionStringProperties.Parse(connectionString).Endpoint;
                var relay = new FaultProxy(address.Host, address.Port);
                return new BackendLine(relay, backends with
                {
                    AzureServiceBus = connectionString.Replace($"{address.Host}:{address.Port}", $"{Here}:{relay.Port}", StringComparison.OrdinalIgnoreCase)
                });
            }

            case MatrixTransport.GooglePubSub:
            {
                var address = (Environment.GetEnvironmentVariable(PubSubVariable)
                    ?? throw new InvalidOperationException($"{PubSubVariable} is not set, so there is no Pub/Sub emulator to put a relay in front of.")).Split(':');
                var relay = new FaultProxy(address[0], int.Parse(address[1], System.Globalization.CultureInfo.InvariantCulture));
                return new BackendLine(relay, backends, isPubSub: true);
            }

            default:
                throw new ArgumentOutOfRangeException(nameof(transport), transport, WhyNot(transport));
        }

        static FaultProxy ToUri(string address, out string throughTheRelay)
        {
            var uri = new UriBuilder(address);
            var relay = new FaultProxy(uri.Host, uri.Port);
            (uri.Host, uri.Port) = (Here, relay.Port);
            throughTheRelay = uri.Uri.ToString();
            return relay;
        }
    }

    /// <summary>
    /// Builds the host at this end of the line. The Pub/Sub client finds its emulator only through a variable
    /// of the whole process, so that names the relay for as long as the host takes to build its clients.
    /// </summary>
    public async Task<MatrixHarness> ConnectAsync(Func<MatrixBackends, Task<MatrixHarness>> build)
    {
        if (!_isPubSub)
            return await build(_backends);

        var emulator = Environment.GetEnvironmentVariable(PubSubVariable);
        Environment.SetEnvironmentVariable(PubSubVariable, $"{Here}:{_relay.Port}");
        try
        {
            return await build(_backends);
        }
        finally
        {
            Environment.SetEnvironmentVariable(PubSubVariable, emulator);
        }
    }
}

/// <summary>
/// A remote system that answers over the transport's response queue: with the broker's own client, to the
/// address that the transport advertises. The id travels in the body, where every transport looks for it by
/// default. (Into a database queue nobody writes without the library, so there its store does.)
/// </summary>
internal sealed class RemoteSystem : IAsyncDisposable
{
    private static readonly TimeSpan ReadyWithin = TimeSpan.FromSeconds(30);

    private readonly List<IAsyncDisposable> _clients = [];
    private Func<string, int, Task> _send = static (_, _) => throw new InvalidOperationException("Not connected.");
    private bool _hasSent;

    private RemoteSystem()
    {
    }

    /// <summary>Connects to the response queue of <paramref name="harness"/>.</summary>
    public static async Task<RemoteSystem> ConnectAsync(MatrixHarness harness, MatrixBackends backends)
    {
        var remote = new RemoteSystem();
        try
        {
            remote._send = await remote.OpenAsync(harness.Cell.Transport, harness.Provider, backends);
            return remote;
        }
        catch
        {
            await remote.DisposeAsync();
            throw;
        }
    }

    /// <summary>Sends one answer and returns once the broker has it.</summary>
    /// <param name="correlationId">Whom it is for.</param>
    /// <param name="status">The answer.</param>
    /// <param name="message">Its text.</param>
    /// <param name="partition">Where it goes on Kafka, whose transport works on one message per partition.</param>
    public Task AnswerAsync(string correlationId, MatrixStatus status, string? message = null, int partition = 0)
        => SendAsync(
            System.Text.Json.JsonSerializer.Serialize(new { CorrelationId = correlationId, Status = status, Message = message, Secret = Confidential.Marker }),
            partition);

    /// <summary>Sends whatever this is and returns once the broker has it.</summary>
    public async Task SendAsync(string body, int partition = 0)
    {
        var deadline = DateTime.UtcNow + ReadyWithin;
        while (true)
        {
            try
            {
                await _send(body, partition);
                _hasSent = true;
                return;
            }
            catch (Exception) when (!_hasSent && DateTime.UtcNow < deadline)
            {
                // The response subscriber creates its queue in the background, and the harness waits only for
                // the worker one.
                await Task.Delay(TimeSpan.FromMilliseconds(200));
            }
        }
    }

    private async Task<Func<string, int, Task>> OpenAsync(MatrixTransport transport, IServiceProvider services, MatrixBackends backends)
    {
        var target = services.GetRequiredService<IAsyncResponseReplyTargetProvider>().GetReplyTarget();
        var address = target.Address!;
        switch (transport)
        {
            case MatrixTransport.PostgreSql:
            {
                var store = services.GetRequiredService<PostgreSqlTransportStore>();
                return (body, _) => store.PublishAsync(Guid.NewGuid(), address, body, headers: null, CancellationToken.None);
            }

            case MatrixTransport.SqlServer:
            {
                var store = services.GetRequiredService<SqlServerTransportStore>();
                return (body, _) => store.PublishAsync(Guid.NewGuid(), address, body, headers: null, CancellationToken.None);
            }

            case MatrixTransport.MongoDb:
            {
                var store = services.GetRequiredService<MongoDbTransportStore>();
                return (body, _) => store.PublishAsync(Guid.NewGuid(), address, body, headers: null, CancellationToken.None);
            }

            case MatrixTransport.Redis:
            {
                var redis = Keep(await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(backends.Require(backends.Redis, "redis"))).GetDatabase();
                return (body, _) => redis.StreamAddAsync(address, target.Properties["payloadField"], body);
            }

            case MatrixTransport.Nats:
            {
                var jetStream = new NatsJSContext(Keep(new NatsConnection(new NatsOpts { Url = backends.Require(backends.Nats, "nats") })));
                return async (body, _) => (await jetStream.PublishAsync(address, body)).EnsureSuccess();
            }

            case MatrixTransport.Kafka:
            {
                var producer = new ProducerBuilder<Null, string>(new ProducerConfig
                {
                    BootstrapServers = backends.Require(backends.Kafka, "kafka"),
                    Acks = Acks.All,
                    AllowAutoCreateTopics = false // or the broker would, with one partition, before the transport does
                }).Build();
                Keep(new Closing(producer.Dispose));
                return (body, partition) => producer.ProduceAsync(new TopicPartition(address, partition), new Message<Null, string> { Value = body });
            }

            case MatrixTransport.RabbitMq:
            {
                var factory = new global::RabbitMQ.Client.ConnectionFactory { Uri = new Uri(backends.Require(backends.RabbitMq, "rabbitmq")) };
                var connection = Keep(await factory.CreateConnectionAsync());
                return async (body, _) =>
                {
                    // A channel for each: a publish to an exchange that is not there yet closes its channel.
                    await using var channel = await connection.CreateChannelAsync(new global::RabbitMQ.Client.CreateChannelOptions(
                        publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
                    await channel.BasicPublishAsync(
                        target.Properties["exchange"], target.Properties["routingKey"], mandatory: true,
                        new global::RabbitMQ.Client.BasicProperties { Persistent = true }, System.Text.Encoding.UTF8.GetBytes(body));
                };
            }

            case MatrixTransport.Sqs:
            {
                var client = new AmazonSQSClient(
                    new BasicAWSCredentials("test", "test"),
                    new AmazonSQSConfig { ServiceURL = backends.Require(backends.LocalStack, "localstack"), AuthenticationRegion = "us-east-1" });
                Keep(new Closing(client.Dispose));
                var queue = (await client.GetQueueUrlAsync(address)).QueueUrl;
                return (body, _) => client.SendMessageAsync(queue, body);
            }

            case MatrixTransport.AzureServiceBus:
            {
                var sender = Keep(new ServiceBusClient(backends.Require(backends.AzureServiceBus, "servicebus"))).CreateSender(address);
                return (body, _) => sender.SendMessageAsync(new ServiceBusMessage(body));
            }

            case MatrixTransport.GooglePubSub:
            {
                var client = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
                return (body, _) => client.PublishAsync(address, [new PubsubMessage { Data = Google.Protobuf.ByteString.CopyFromUtf8(body) }]);
            }

            default:
                throw new ArgumentOutOfRangeException(nameof(transport), transport, "This transport has no response queue.");
        }
    }

    private T Keep<T>(T client) where T : IAsyncDisposable
    {
        _clients.Add(client);
        return client;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        foreach (var client in _clients)
            await client.DisposeAsync();
    }

    private sealed class Closing(Action close) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            close();
            return ValueTask.CompletedTask;
        }
    }
}
