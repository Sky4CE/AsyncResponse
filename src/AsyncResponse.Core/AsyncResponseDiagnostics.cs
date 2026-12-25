using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;

namespace AsyncResponse;

/// <summary>
/// Provides diagnostic identifiers and sources for the AsyncResponse library.
/// </summary>
public static class AsyncResponseDiagnostics
{
    /// <summary>
    /// The name of the OpenTelemetry <see cref="ActivitySource"/> used by AsyncResponse.
    /// Consumers can subscribe to this name to capture distributed traces.
    /// </summary>
    public const string ActivitySourceName = "AsyncResponse";

    /// <summary>
    /// The shared OpenTelemetry <see cref="ActivitySource"/> instance for the AsyncResponse library.
    /// </summary>
    internal static readonly ActivitySource ActivitySource = new(ActivitySourceName);

    /// <summary>
    /// The name of the <see cref="System.Diagnostics.Metrics.Meter"/> used by AsyncResponse.
    /// Consumers subscribe to this name (e.g. via OpenTelemetry) to collect the library's metrics.
    /// </summary>
    public const string MeterName = "AsyncResponse";

    /// <summary>The shared <see cref="System.Diagnostics.Metrics.Meter"/> for the AsyncResponse library.</summary>
    internal static readonly Meter Meter = new(MeterName);

    // The core SLO instrument: every time a response or exception is published with no live waiter,
    // the recovery path is entered. Tags break it down by kind (response/exception), route
    // (resume/failure/unclassified), whether a recovery callback was called, and whether it failed — so an
    // operator can graph "how often does recovery fire", the resume-vs-fail split that this library exists
    // to provide, and whether recovery itself works.
    private static readonly Counter<long> LostSubscriberDispatches =
        Meter.CreateCounter<long>("asyncresponse.lost_subscriber.dispatches", unit: "{dispatch}",
            description: "Responses/exceptions published with no live subscriber (the recovery path was entered).");

    private static readonly Counter<long> WaiterTimeoutsCounter =
        Meter.CreateCounter<long>("asyncresponse.waiter.timeouts", unit: "{timeout}",
            description: "Waiters that faulted because no response arrived before the timeout.");

    private static readonly Counter<long> WorkerJobsCounter =
        Meter.CreateCounter<long>("asyncresponse.worker.jobs", unit: "{job}",
            description: "Worker jobs processed, tagged by outcome (executed/failed/rejected/dropped/redelayed).");

    private static readonly Counter<long> TypeResolutionFailures =
        Meter.CreateCounter<long>("asyncresponse.type_resolution.unresolved", unit: "{failure}",
            description: "Persisted service/payload type names that could not be resolved (kind = service|payload; the callback may silently fail to route), plus registered type resolvers that threw (kind = resolver, one per throw).");

    private static readonly Counter<long> UnroutableResponsesCounter =
        Meter.CreateCounter<long>("asyncresponse.ingress.unroutable_responses", unit: "{message}",
            description: "Inbound response messages acknowledged without routing because their correlation id is missing or outside the portable contract (deliberate poison guard — redelivery could never route them).");

    private static readonly Counter<long> OversizedInboundCounter =
        Meter.CreateCounter<long>("asyncresponse.ingress.oversized_messages", unit: "{message}",
            description: "Inbound messages acknowledged without processing because they exceed AsyncResponseOptions.MaxInboundMessageChars, tagged by route.");

    private static readonly Counter<long> FlowStatePrunedRows =
        Meter.CreateCounter<long>("asyncresponse.flow_state.pruned_rows", unit: "{row}",
            description: "Expired durable-flow ledger rows deleted by the relational stores' opportunistic prune, tagged by provider.");

    private static readonly Counter<long> FlowStatePruneFailures =
        Meter.CreateCounter<long>("asyncresponse.flow_state.prune_failures", unit: "{failure}",
            description: "Opportunistic durable-flow prunes that failed (the flow creation they rode on still succeeded; the next PruneInterval retries), tagged by provider.");

    private static readonly Counter<long> FlowStatePruneBudgetExhausted =
        Meter.CreateCounter<long>("asyncresponse.flow_state.prune_budget_exhausted", unit: "{prune}",
            description: "Opportunistic durable-flow prunes that stopped at PruneBudget with expired rows still remaining — the expired backlog is outgrowing the prune, tagged by provider.");

    // The cost model of the full-ledger checkpoint, measured where it is paid: every create and
    // checkpoint serializes the WHOLE ledger, so a run's cumulative serialization grows with the
    // square of its retained steps. The histogram's sum is that cumulative cost and its count
    // the number of writes; operators set LedgerSizeWarningBytes, MaxRetainedSteps and
    // MaxStateBytes from the distribution their own workload produces, not from a guess.
    private static readonly Histogram<long> FlowStateCheckpointSize =
        Meter.CreateHistogram<long>("asyncresponse.flow_state.checkpoint.size", unit: "By",
            description: "Serialized size (UTF-8 bytes) of each durable-flow ledger a store serialized for a write — a create or a checkpoint, whether or not the write then won its revision check — tagged by provider. Every write serializes the whole ledger: the sum is the cumulative serialization cost, the count the number of writes.",
            tags: null,
            // The buckets OpenTelemetry takes by itself end at 10,000, where the ledgers worth looking at begin. These reach
            // the default warning (512 KiB) and the largest limit a store has (16 MiB, a MongoDB document).
            advice: new InstrumentAdvice<long> { HistogramBucketBoundaries = [1024, 4096, 16384, 65536, 262144, 524288, 1048576, 4194304, 16777216] });

    private static readonly Counter<long> OverloadedWaitsCounter =
        Meter.CreateCounter<long>("asyncresponse.channel.overloaded_waits", unit: "{wait}",
            description: "Waits faulted as indeterminate because responses for their correlation id arrived faster than the wait could process them and the bounded per-wait buffer was full (fire-and-forget channels), tagged by channel.");

    private static readonly Counter<long> InMemoryOverflowRejections =
        Meter.CreateCounter<long>("asyncresponse.worker.inmemory_overflow_rejections", unit: "{job}",
            description: "Follow-up jobs the in-memory worker transport refused because its queue was full and the in-job overflow was at InJobOverflowCapacity; the publishing job failed and is redelivered.");

    private static readonly Counter<long> InMemoryDelayedRejections =
        Meter.CreateCounter<long>("asyncresponse.worker.inmemory_delayed_rejections", unit: "{job}",
            description: "Delayed jobs published from inside a running job that the in-memory worker transport refused because DelayedJobCapacity jobs were already scheduled; the publishing job failed and is redelivered.");

    private static readonly Counter<long> FlowOwnJobRedeliveries =
        Meter.CreateCounter<long>("asyncresponse.flow.own_job_redeliveries", unit: "{delivery}",
            description: "Durable-flow wake-ups that found the execution lease held for their OWN job: the broker redelivered a job whose handler is still running, i.e. a broker in-flight ceiling lapsed under it, or whose process has died. Never acknowledged as duplicates; tagged by resolution (redelayed: re-published as the same job, due after the lease, then acknowledged; waiting: its holder is alive, and it is kept with the transport).");

    private static readonly Counter<long> DeadLetteredCounter =
        Meter.CreateCounter<long>("asyncresponse.transport.dead_lettered", unit: "{message}",
            description: "Messages a transport of this library has given up on and moved to its dead letters (or handed to the broker for them), tagged by transport and role (worker/response). For a durable flow that is the wake-up of a run which nothing else continues.");

    // Every subscriber that runs in this process, for the two gauges about them. Kept from its start to its end.
    private static readonly List<SubscriberState> _subscribers = [];
    private static int _subscriberGaugesRegistered;

    // Every live in-memory transport in the process, for the overflow-depth gauge: the meter is
    // static and a process may host several transports (test harnesses, host-per-tenant workers),
    // so the gauge sums them and drops the ones that have been collected. Weak references keep a
    // disposed host's transport from being pinned for the process lifetime by its own telemetry.
    private static readonly List<WeakReference<InMemoryWorkerTransport>> _inMemoryTransports = [];
    private static int _inMemoryOverflowGaugeRegistered;

    private static int _watchdogGaugesRegistered;
    private static AsyncResponseWatchdogState? _watchdogState;

    // Every measurement below is recorded through Emit/Record, never on the instrument directly. A
    // MeterListener's measurement callback runs on the recording thread, inside Counter.Add, and
    // whatever it throws comes out of the Add — into code that has just DECIDED something. A worker
    // job that ran would be reported failed (and redelivered, running its side effects again), and
    // a non-terminal checkpoint that was routed would "fail" its dispatch (escalated through
    // SetException to the failure callback, consuming the registration that the terminal response
    // needs). A measurement is the one part of those paths that is optional, so a metrics pipeline
    // that fails costs the measurement and nothing else. Guarded here, once, rather than at each
    // call site.
    private static void Emit(Counter<long> counter, long value)
    {
        try
        {
            counter.Add(value);
        }
        catch
        {
            // The metrics pipeline is what is failing; there is nowhere left to report to.
        }
    }

    private static void Emit(Counter<long> counter, long value, KeyValuePair<string, object?> tag)
    {
        try
        {
            counter.Add(value, tag);
        }
        catch
        {
            // See Emit(Counter<long>, long).
        }
    }

    private static void Emit(Counter<long> counter, long value, in TagList tags)
    {
        try
        {
            counter.Add(value, tags);
        }
        catch
        {
            // See Emit(Counter<long>, long).
        }
    }

    /// <summary>
    /// Records <paramref name="value"/> on a histogram — this class's own, or one a provider
    /// package created on <see cref="Meter"/> — swallowing anything a metrics listener throws: the
    /// same guarantee the counters above give (see the note on <c>Emit</c>).
    /// </summary>
    internal static void Record<T>(Histogram<T> histogram, T value, KeyValuePair<string, object?> tag)
        where T : struct
    {
        try
        {
            histogram.Record(value, tag);
        }
        catch
        {
            // See Emit(Counter<long>, long).
        }
    }

    /// <summary>Records one follow-up publish the in-memory transport rejected at its in-job overflow capacity.</summary>
    internal static void RecordInMemoryOverflowRejection()
    {
        if (InMemoryOverflowRejections.Enabled)
            Emit(InMemoryOverflowRejections, 1);
    }

    /// <summary>
    /// Records one durable-flow wake-up recognised as the lease holder's own job redelivered
    /// (<paramref name="resolution"/>: <c>redelayed</c> or <c>waiting</c>).
    /// </summary>
    internal static void RecordFlowOwnJobRedelivery(string resolution)
    {
        if (FlowOwnJobRedeliveries.Enabled)
            Emit(FlowOwnJobRedeliveries, 1, new KeyValuePair<string, object?>("resolution", resolution));
    }

    /// <summary>Records one in-job delayed publish the in-memory transport rejected at its delayed-job capacity.</summary>
    internal static void RecordInMemoryDelayedRejection()
    {
        if (InMemoryDelayedRejections.Enabled)
            Emit(InMemoryDelayedRejections, 1);
    }

    /// <summary>Records one message that a transport has moved to its dead letters.</summary>
    /// <param name="transport">The transport as in its other instruments: <c>nats</c>, <c>rabbitmq</c>.</param>
    /// <param name="role"><c>worker</c> or <c>response</c>.</param>
    internal static void RecordDeadLettered(string transport, string role)
    {
        if (DeadLetteredCounter.Enabled)
            Emit(DeadLetteredCounter, 1, new TagList { { "transport", transport }, { "role", role } });
    }

    /// <summary>
    /// Counts <paramref name="state"/> in the gauges <c>asyncresponse.subscriber.connected</c> and
    /// <c>asyncresponse.worker.waiting_flows</c>, until <see cref="Untrack"/>.
    /// </summary>
    internal static void Track(SubscriberState state)
    {
        lock (_subscribers)
            _subscribers.Add(state);

        if (Interlocked.Exchange(ref _subscriberGaugesRegistered, 1) != 0)
            return;

        Meter.CreateObservableGauge("asyncresponse.subscriber.connected", MeasureConnected, unit: "{subscriber}",
            description: "1 while the subscriber's broker answers it, 0 while it does not (it goes on trying, or has given up), tagged by transport and role. A subscriber that asks for nothing is left out: before the application has started, while it stops, and after a failed attempt for as long as every place is taken by work. With several hosts in one process the lowest value counts.");
        Meter.CreateObservableGauge("asyncresponse.worker.waiting_flows", MeasureWaitingFlows, unit: "{flow}",
            description: "Durable flows that wait in this process for an answer, a timer or their turn, each with its message in hand, tagged by transport. Compare it with the subscriber's MaxWaitingJobs.");
    }

    /// <summary>Takes <paramref name="state"/> out of the gauges.</summary>
    internal static void Untrack(SubscriberState state)
    {
        lock (_subscribers)
            _subscribers.Remove(state);
    }

    private static List<Measurement<int>> MeasureConnected()
    {
        SubscriberState[] all;
        lock (_subscribers)
            all = [.. _subscribers];

        var measured = new List<Measurement<int>>();
        foreach (var same in all.Where(static s => s.Condition is not SubscriberCondition.Paused).GroupBy(static s => (s.Transport, s.Role)))
        {
            measured.Add(new Measurement<int>(
                same.All(static s => s.Condition is SubscriberCondition.Receiving) ? 1 : 0,
                new KeyValuePair<string, object?>("transport", same.Key.Transport),
                new KeyValuePair<string, object?>("role", same.Key.Role)));
        }

        return measured;
    }

    private static List<Measurement<int>> MeasureWaitingFlows()
    {
        SubscriberState[] all;
        lock (_subscribers)
            all = [.. _subscribers];

        var measured = new List<Measurement<int>>();
        foreach (var same in all.Where(static s => s.CountWaitingFlows is not null).GroupBy(static s => s.Transport))
            measured.Add(new Measurement<int>(same.Sum(static s => s.CountWaitingFlows!()), new KeyValuePair<string, object?>("transport", same.Key)));
        return measured;
    }

    /// <summary>
    /// Registers a transport with the <c>asyncresponse.worker.inmemory_overflow_depth</c> and
    /// <c>asyncresponse.worker.inmemory_delayed_jobs</c> gauges (created once, process-wide, on
    /// first use).
    /// </summary>
    internal static void TrackInMemoryOverflow(InMemoryWorkerTransport transport)
    {
        lock (_inMemoryTransports)
        {
            _inMemoryTransports.RemoveAll(static reference => !reference.TryGetTarget(out _));
            _inMemoryTransports.Add(new WeakReference<InMemoryWorkerTransport>(transport));
        }

        if (Interlocked.Exchange(ref _inMemoryOverflowGaugeRegistered, 1) != 0)
            return;

        Meter.CreateObservableGauge("asyncresponse.worker.inmemory_overflow_depth",
            static () => SumOverInMemoryTransports(static transport => transport.OverflowDepth), unit: "{job}",
            description: "Follow-up jobs the in-memory worker transport currently holds past QueueCapacity (summed over the process's transports); bounded by InJobOverflowCapacity.");
        Meter.CreateObservableGauge("asyncresponse.worker.inmemory_delayed_jobs",
            static () => SumOverInMemoryTransports(static transport => transport.DelayedJobsHeld), unit: "{job}",
            description: "Delayed jobs the in-memory worker transport currently holds — waiting on their due time, or fired and waiting for queue room (summed over the process's transports); bounded by DelayedJobCapacity.");
    }

    private static long SumOverInMemoryTransports(Func<InMemoryWorkerTransport, int> measure)
    {
        long total = 0;
        lock (_inMemoryTransports)
        {
            _inMemoryTransports.RemoveAll(static reference => !reference.TryGetTarget(out _));
            foreach (var reference in _inMemoryTransports)
            {
                if (reference.TryGetTarget(out var transport))
                    total += measure(transport);
            }
        }

        return total;
    }

    /// <summary>
    /// Starts a span under the ambient one, or returns <c>null</c> when nobody listens or samples it.
    /// <paramref name="detachParent"/> keeps the parent's ids and drops the reference to it, for a span
    /// whose parent has ended and must not be kept in memory by it (see <see cref="StartDetached"/>).
    /// </summary>
    internal static Activity? StartActivity(
        string name,
        ActivityKind kind = ActivityKind.Internal,
        string? correlationId = null,
        bool detachParent = false,
        ActivityLink[]? links = null)
    {
        if (!ActivitySource.HasListeners())
            return null;

        var ambient = Activity.Current;
        Activity? activity;
        try
        {
            // The hierarchical id format has no context to take over, so there the parent stays attached.
            activity = detachParent && ambient is { IdFormat: ActivityIdFormat.W3C }
                ? StartDetached(name, kind, ambient, links)
                : ActivitySource.StartActivity(name, kind, parentContext: default, tags: null, links);
        }
        catch
        {
            // An ActivityListener's sampling and started callbacks run inside StartActivity. One
            // that throws costs the span, not the operation it would have described.
            //
            // A sampling callback runs before the span exists. A STARTED callback runs after the
            // span became the ambient one: left as it is, it would stay the parent of every span
            // the operation starts and never be exported itself, so it is ended here.
            var orphan = Activity.Current;
            if (orphan is not null && !ReferenceEquals(orphan, ambient))
            {
                try
                {
                    orphan.Dispose();
                }
                catch
                {
                    // Its stopped callback is failing too.
                }

                // Whatever the stop got to before it threw, the operation runs under the span it
                // started under. (A detached span leaves none behind. Its parent is put back if it
                // is still running; one that has ended cannot be made current again.)
                if (Activity.Current is null || ReferenceEquals(Activity.Current, orphan))
                    Activity.Current = ambient;
            }

            return null;
        }

        if (correlationId is not null)
            SetCorrelationId(activity, correlationId);

        return activity;
    }

    /// <summary>
    /// Starts a span as the child of <paramref name="parent"/> by trace id and span id alone. An
    /// <see cref="Activity"/> holds its parent object, and that one its own parent: a chain of jobs, each
    /// started under the span that enqueued it, keeps all their spans in memory for as long as it goes on.
    /// </summary>
    private static Activity? StartDetached(string name, ActivityKind kind, Activity parent, ActivityLink[]? links)
    {
        // Created before anything ambient is touched: when nobody samples it, the parent stays the
        // current span and its trace id goes on reaching the job's log lines.
        var activity = ActivitySource.CreateActivity(name, kind, parent.Context, tags: null, links);
        if (activity is null)
            return null;

        // Baggage is found through the parent object, so it has to be carried over. From last to first,
        // because each item is put in front of those already there.
        var baggage = parent.Baggage as IReadOnlyList<KeyValuePair<string, string?>> ?? [.. parent.Baggage];
        for (var index = baggage.Count - 1; index >= 0; index--)
            activity.AddBaggage(baggage[index].Key, baggage[index].Value);

        // A span also remembers the one that was current when it started, to put it back at its end.
        Activity.Current = null;
        return activity.Start();
    }

    /// <summary>
    /// Starts the span of a job's execution, with a link to the span that enqueued the job. A link and no parent: the job may
    /// start a flow, which goes on for weeks after the request has ended.
    /// </summary>
    internal static Activity? StartJobActivity(WorkerJobEnvelope job, bool detachParent)
        => StartActivity("asyncresponse.worker.execute", ActivityKind.Consumer, job.CorrelationId, detachParent, LinkToPublisher(job));

    /// <summary>
    /// <c>null</c> when nobody listens or <paramref name="job"/> names no span. The members come off the worker stream, so
    /// what is no valid pair of ids is no link. Nor is there one within the same trace, where the in-memory transport runs
    /// its jobs.
    /// </summary>
    private static ActivityLink[]? LinkToPublisher(WorkerJobEnvelope job)
        => job.TraceParent is { } traceParent
            && ActivitySource.HasListeners()
            && ActivityContext.TryParse(traceParent, PortableTraceState(job.TraceState), isRemote: true, out var publisher)
            && Activity.Current?.TraceId != publisher.TraceId
                ? [new ActivityLink(publisher)]
                : null;

    /// <summary>Notes on <paramref name="job"/> which span enqueues it. Nothing without one, or with one in the hierarchical id format.</summary>
    internal static void StampPublisher(WorkerJobEnvelope job)
    {
        if (Activity.Current is not { IdFormat: ActivityIdFormat.W3C } publisher)
            return;

        job.TraceParent = publisher.Id;
        job.TraceState = PortableTraceState(publisher.TraceStateString);
    }

    /// <summary>
    /// <paramref name="traceState"/> if everybody has to accept it: at most 512 characters of printable ASCII, which is what
    /// the W3C recommendation asks for. It allows to drop the rest, and the link is complete without it.
    /// </summary>
    private static string? PortableTraceState(string? traceState)
        => traceState is { Length: > 0 and <= 512 } && !traceState.AsSpan().ContainsAnyExceptInRange(' ', '~') ? traceState : null;

    /// <summary>
    /// Ends an operation's span when the scope that started it exits, through
    /// <see cref="StopActivity"/>: <c>var activity = StartActivity(...);</c> followed by
    /// <c>using var spanStop = StopOnExit(activity);</c>. Never
    /// <c>using var activity = StartActivity(...)</c>: a raw <see cref="Activity.Dispose()"/> runs
    /// every ActivityListener's stopped callback inline, and one that throws would escape after the
    /// operation has finished. A worker job that ran, a response that was published or a recovery
    /// callback that was invoked would then be reported as failed, and the transport would
    /// redeliver work that has already happened.
    /// </summary>
    internal static ActivityStopScope StopOnExit(Activity? activity) => new(activity);

    /// <summary>The <c>using</c> handle <see cref="StopOnExit"/> returns.</summary>
    internal readonly struct ActivityStopScope(Activity? activity) : IDisposable
    {
        public void Dispose() => StopActivity(activity);
    }

    /// <summary>
    /// Ends a span without letting telemetry change the outcome: an ActivityListener's stopped
    /// callback runs inside the stop, and one that throws costs the span's export, not the
    /// operation or the cleanup that ends it. Operation spans end here through
    /// <see cref="StopOnExit"/>. A span that outlives the call that started it (a waiter's
    /// <c>asyncresponse.wait</c>, ended in its one-shot cleanup) is passed here directly: that
    /// cleanup is kept, and a fault in it would be rethrown by every later dispose of the waiter.
    /// </summary>
    internal static void StopActivity(Activity? activity)
    {
        if (activity is null)
            return;

        try
        {
            activity.Dispose();
        }
        catch
        {
            // The stopped callback runs before the stop restores the parent span; left as it is,
            // the ended span would stay the ambient parent of whatever this flow starts next.
            if (ReferenceEquals(Activity.Current, activity))
                Activity.Current = activity.Parent;
        }
    }

    /// <summary>
    /// Tags the correlation id. On the consuming side it is stream-written text tagged before any
    /// validation (the response ingress tags the id as extracted, ahead of its routability check;
    /// the worker ingress tags the envelope's id, which only the executor checks later), so it is
    /// bounded and escaped like the worker names below: never megabytes of raw text or its line
    /// breaks copied into a trace backend. A portable id without backslashes is tagged unchanged,
    /// without allocating.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void SetCorrelationId(Activity? activity, string? correlationId)
    {
        if (activity is null || string.IsNullOrWhiteSpace(correlationId))
            return;

        activity.SetTag("asyncresponse.correlation_id", DiagnosticText.EscapedExcerpt(correlationId, AsyncResponseChannelOptions.MaxCorrelationIdLength));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void SetPayloadType(Activity? activity, Type? payloadType)
    {
        if (activity is null || payloadType is null)
            return;

        activity.SetTag("asyncresponse.payload_type", payloadType.FullName ?? payloadType.Name);
    }

    /// <summary>
    /// Tags the reply target. Its members come off the worker stream (and ride ambiently into
    /// every enqueue a job makes), checked only for blankness: bounded and escaped like the
    /// worker names below. An ordinary name is tagged unchanged.
    /// </summary>
    internal static void SetReplyTarget(Activity? activity, AsyncResponseReplyTarget? replyTarget)
    {
        if (activity is null || replyTarget is null)
            return;

        activity.SetTag("asyncresponse.reply_target.name", replyTarget.Name is { } name
            ? DiagnosticText.EscapedExcerpt(name, MaxTaggedReplyTargetMemberLength)
            : null);
        activity.SetTag("asyncresponse.reply_target.transport", replyTarget.Transport is { } transport
            ? DiagnosticText.EscapedExcerpt(transport, MaxTaggedReplyTargetMemberLength)
            : null);
    }

    /// <summary>Longest reply-target member tagged whole.</summary>
    private const int MaxTaggedReplyTargetMemberLength = 256;

    /// <summary>
    /// Tags the worker target. On the consuming side these names come off the worker stream,
    /// written by whoever can publish to it, and are tagged before authorization: bounded and
    /// escaped like every other quoted persisted name, never megabytes of raw text or its line
    /// breaks copied into a trace backend. An ordinary name is tagged unchanged.
    /// </summary>
    internal static void SetWorker(Activity? activity, ReflectionCallDto? call)
    {
        if (activity is null || call is null)
            return;

        activity.SetTag("asyncresponse.worker.service", call.ServiceInterfaceFullName is { } service
            ? AsyncResponseTypeResolution.DescribeForDiagnostics(service)
            : null);
        activity.SetTag("asyncresponse.worker.method", call.MethodName is { } method
            ? DiagnosticText.EscapedExcerpt(method, MaxTaggedMethodNameLength)
            : null);
    }

    /// <summary>Longest method name tagged whole — the excerpt budget the callback resolver quotes method names with.</summary>
    private const int MaxTaggedMethodNameLength = 256;

    internal static void SetLostSubscriberRoute(Activity? activity, RecoveryAction? action, bool mixed = false)
        => activity?.SetTag("asyncresponse.lost_subscriber_route", LostSubscriberRouteName(action, mixed));

    private static string LostSubscriberRouteName(RecoveryAction? action, bool mixed) => mixed
        ? "mixed"
        : action switch
        {
            RecoveryAction.Resume => "resume",
            RecoveryAction.Fail => "failure",
            RecoveryAction.KeepWaiting => "keep_waiting",
            _ => "unclassified"
        };

    /// <summary>
    /// Marks a span as failed with <paramref name="exception"/>. Not with one that only says that a flow's wake-up has
    /// come while the flow is still running on that very job: the transport keeps such a job, and nothing has failed.
    /// </summary>
    internal static void SetError(Activity? activity, Exception exception)
    {
        if (activity is null || exception is DurableFlowLeaseContendedException { IsHeldByOwnJob: true })
            return;

        var typeName = exception.GetType().FullName ?? exception.GetType().Name;
        activity.SetTag("error.type", typeName);
        activity.SetStatus(ActivityStatusCode.Error, JsonSafety.DescriptionForLog(exception) ?? SafeDescription(exception, typeName));
    }

    /// <summary>
    /// The exception's message, or its type name when the <see cref="Exception.Message"/> override
    /// throws: every provider calls <see cref="SetError(Activity?, Exception)"/> from a
    /// catch-and-rethrow, where a throwing getter would replace the exception being reported.
    /// </summary>
    internal static string SafeDescription(Exception exception, string typeName)
    {
        try
        {
            return exception.Message ?? typeName;
        }
        catch (Exception)
        {
            return typeName;
        }
    }

    /// <summary>
    /// The exception's stack trace, or <c>null</c> when the <see cref="Exception.StackTrace"/>
    /// override throws. Read by every channel that publishes a failure: the trace is optional
    /// diagnostics, and a throwing getter must not stop the failure itself from reaching the waiter.
    /// </summary>
    internal static string? SafeStackTrace(Exception exception)
    {
        try
        {
            return exception.StackTrace;
        }
        catch (Exception)
        {
            return null;
        }
    }

    internal static void SetError(Activity? activity, string errorType, string? description = null)
    {
        activity?.SetTag("error.type", errorType);
        activity?.SetStatus(ActivityStatusCode.Error, description);
    }

    /// <summary>
    /// Records one lost-subscriber dispatch (the recovery path was entered for a publish).
    /// <paramref name="failed"/>: a callback was called and failed, so the publish throws.
    /// </summary>
    internal static void RecordLostSubscriber(string kind, RecoveryAction? action, bool callbackInvoked, bool mixed = false, bool failed = false)
    {
        if (!LostSubscriberDispatches.Enabled)
            return;

        Emit(LostSubscriberDispatches, 1, new TagList
        {
            { "kind", kind },
            { "route", LostSubscriberRouteName(action, mixed) },
            { "invoked", callbackInvoked },
            { "failed", failed }
        });
    }

    /// <summary>
    /// Records one wait faulted as indeterminate because its bounded buffer overflowed: the channel
    /// is fire-and-forget, the publisher was never backpressured, and admitting the next response
    /// would have meant buffering without bound. Every occurrence is a saturated consumer worth
    /// alerting on.
    /// </summary>
    internal static void RecordWaiterOverload(string channel)
    {
        if (OverloadedWaitsCounter.Enabled)
            Emit(OverloadedWaitsCounter, 1, new KeyValuePair<string, object?>("channel", channel));
    }

    /// <summary>Records one waiter timeout on the given channel kind.</summary>
    internal static void RecordWaiterTimeout(string channel)
    {
        if (WaiterTimeoutsCounter.Enabled)
            Emit(WaiterTimeoutsCounter, 1, new KeyValuePair<string, object?>("channel", channel));
    }

    /// <summary>
    /// Records one worker-job outcome: <c>executed</c>, <c>failed</c> (one per attempt),
    /// <c>rejected</c> (refused without dispatching), <c>dropped</c> (the in-memory transport's
    /// terminal give-up; broker transports dead-letter instead), or <c>redelayed</c> (a delayed
    /// job delivered early and re-published for the remainder — one per hop).
    /// </summary>
    internal static void RecordWorkerOutcome(string outcome)
    {
        if (WorkerJobsCounter.Enabled)
            Emit(WorkerJobsCounter, 1, new KeyValuePair<string, object?>("outcome", outcome));
    }

    /// <summary>
    /// Records that a persisted type name (kind = "service" or "payload") could not be resolved, so
    /// operators can correlate a silently-failing recovery callback with a missing/ALC-loaded type
    /// — or (kind = "resolver") that a registered type resolver threw, counted per throw whether or
    /// not a later resolver then answered.
    /// </summary>
    internal static void RecordTypeResolutionFailure(string kind)
    {
        if (TypeResolutionFailures.Enabled)
            Emit(TypeResolutionFailures, 1, new KeyValuePair<string, object?>("kind", kind));
    }

    /// <summary>
    /// Records an inbound response acknowledged without routing because its correlation id is missing
    /// or outside the portable contract (<see cref="CorrelationIdGuard"/>) — every occurrence is a
    /// producer-side contract violation worth alerting on.
    /// </summary>
    internal static void RecordUnroutableResponse()
    {
        if (UnroutableResponsesCounter.Enabled)
            Emit(UnroutableResponsesCounter, 1);
    }

    /// <summary>
    /// Records an inbound message dropped for exceeding the configured size budget, tagged by the
    /// route it arrived on ("response" or "worker"). Producer-side contract violations, and the
    /// only visible trace of a message deliberately not processed — alert on them.
    /// </summary>
    internal static void RecordOversizedInboundMessage(string route)
    {
        if (OversizedInboundCounter.Enabled)
            Emit(OversizedInboundCounter, 1, new KeyValuePair<string, object?>("route", route));
    }

    /// <summary>Records the rows one opportunistic durable-flow prune deleted (zero is not recorded).</summary>
    internal static void RecordFlowStatePruned(string provider, long rows)
    {
        if (rows > 0 && FlowStatePrunedRows.Enabled)
            Emit(FlowStatePrunedRows, rows, new KeyValuePair<string, object?>("provider", provider));
    }

    /// <summary>
    /// Whether anything is listening to <c>asyncresponse.flow_state.checkpoint.size</c>. Asked
    /// before measuring: a store with no <c>MaxStateBytes</c> has no other reason to count the
    /// serialized ledger's bytes.
    /// </summary>
    internal static bool FlowStateCheckpointsMeasured => FlowStateCheckpointSize.Enabled;

    /// <summary>Records the serialized size of one ledger a store serialized for a create or a checkpoint.</summary>
    internal static void RecordFlowStateCheckpoint(string provider, long bytes)
    {
        if (FlowStateCheckpointSize.Enabled)
            Record(FlowStateCheckpointSize, bytes, new KeyValuePair<string, object?>("provider", provider));
    }

    /// <summary>Records one failed opportunistic durable-flow prune (the create it rode on succeeded).</summary>
    internal static void RecordFlowStatePruneFailure(string provider)
    {
        if (FlowStatePruneFailures.Enabled)
            Emit(FlowStatePruneFailures, 1, new KeyValuePair<string, object?>("provider", provider));
    }

    /// <summary>Records one prune that hit its budget with a full last batch — expired rows remain.</summary>
    internal static void RecordFlowStatePruneBudgetExhausted(string provider)
    {
        if (FlowStatePruneBudgetExhausted.Enabled)
            Emit(FlowStatePruneBudgetExhausted, 1, new KeyValuePair<string, object?>("provider", provider));
    }

    /// <summary>
    /// Registers the recovery gauges. They report what the last scan that succeeded has found, and beside it
    /// whether the last scan failed. Without a scan they report nothing: a zero that no scan has found would
    /// read as "no stuck flows" and end an alarm.
    /// <para>
    /// Registered once process-wide; the watchdog is a singleton, and the guard keeps repeated test
    /// constructions from stacking duplicate gauges on the shared meter.
    /// </para>
    /// </summary>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    internal static void EnsureWatchdogGauges(AsyncResponseWatchdogState state)
    {
        // The NEWEST scanning watchdog's state wins: the gauges are registered once process-wide
        // on the static meter, so capturing the first state instance in the gauge callbacks would
        // pin a disposed host's last snapshot forever in any process that builds more than one
        // host (test harnesses, WebApplicationFactory, host-per-tenant workers). The callbacks
        // read this holder instead, which every watchdog that begins scanning re-publishes and
        // ReleaseWatchdogGauges conditionally clears on stop.
        Volatile.Write(ref _watchdogState, state);

        if (Interlocked.Exchange(ref _watchdogGaugesRegistered, 1) != 0)
            return;

        CreateGauge("asyncresponse.recovery.scan_failed", "{scan}",
            "1 when the last watchdog scan failed — the other recovery gauges then keep what the last successful one found.",
            static state => state.Latest is { } latest ? (latest.Report is null ? 1 : 0) : null);
        CreateGauge("asyncresponse.recovery.outstanding", "{entry}",
            "Outstanding recovery registrations at the last successful watchdog scan.",
            static state => state.LastReport?.TotalEntries);
        CreateGauge("asyncresponse.recovery.active_waiters", "{entry}",
            "Recovery registrations with a live waiter at the last successful watchdog scan.",
            static state => state.LastReport?.EntriesWithActiveWaiter);
        CreateGauge("asyncresponse.recovery.stale", "{entry}",
            "Stale recovery registrations (no live waiter, past the threshold) at the last successful watchdog scan.",
            static state => state.LastReport?.StaleEntries.Count);
        CreateGauge("asyncresponse.recovery.scan_truncated", "{scan}",
            "1 when the last successful watchdog scan stopped at the MaxScanEntries buffer cap — outstanding/stale then describe the buffered subset only.",
            static state => state.LastReport is { } report ? (report.Truncated ? 1 : 0) : null);
        CreateGauge("asyncresponse.recovery.unprobeable", "{entry}",
            "Recovery registrations whose waiter liveness could not be probed at the last successful watchdog scan — staleness is unknown for these.",
            static state => state.LastReport?.UnprobeableEntries);
        CreateGauge("asyncresponse.recovery.unreadable", "{entry}",
            "Stored recovery registrations the last successful watchdog scan found but this build cannot read — responses for them cannot be recovered.",
            static state => state.LastReport?.UnreadableEntries);

        static void CreateGauge(string name, string unit, string description, Func<AsyncResponseWatchdogState, int?> read)
            => Meter.CreateObservableGauge<long>(name, () => Observe(read), unit, description);

        static IEnumerable<Measurement<long>> Observe(Func<AsyncResponseWatchdogState, int?> read)
            => Volatile.Read(ref _watchdogState) is { } state && read(state) is { } value ? [new Measurement<long>(value)] : [];
    }

    /// <summary>
    /// Clears the gauge holder when a stopping watchdog still owns it. Identity-conditional: a
    /// host stopping after a successor took over must not clear the successor's state, and once
    /// the last host stops the still-registered gauges must report nothing instead of pinning the
    /// disposed host's final snapshot (and its stale-entry list) for process lifetime.
    /// </summary>
    internal static void ReleaseWatchdogGauges(AsyncResponseWatchdogState state)
        => Interlocked.CompareExchange(ref _watchdogState, null, state);
}
