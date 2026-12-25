# Observability

[← Back to README](../README.md)

AsyncResponse emits **traces** (`System.Diagnostics.Activity`) and **metrics**
(`System.Diagnostics.Metrics`) from one `ActivitySource` and one `Meter`, both named
`"AsyncResponse"`. The library takes no OpenTelemetry dependency; your host connects them to
OpenTelemetry, Datadog, or any other listener. Two [health checks](#health-checks) say whether this host
does its work.

## Tracing

Subscribe to `AsyncResponseDiagnostics.ActivitySourceName` (`"AsyncResponse"`):

```csharp
using AsyncResponse;
using OpenTelemetry.Trace;

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddSource(AsyncResponseDiagnostics.ActivitySourceName)
        .AddAspNetCoreInstrumentation()
        .AddHttpClientInstrumentation());
```

| Span | What it represents |
|---|---|
| `asyncresponse.wait` | active waiter lifetime, including timeout/fault status |
| `asyncresponse.set_response`, `asyncresponse.set_exception` | publishing a response or exception through the configured channel |
| `asyncresponse.ingress.response`, `asyncresponse.ingress.worker` | transport-neutral response and worker message ingress |
| `asyncresponse.ingress.raw_response` | raw response ingress — broker JSON published into the channel before payload typing |
| `asyncresponse.enqueue_worker`, `asyncresponse.worker.publish`, `asyncresponse.worker.execute` | worker enqueue, transport publish, and execution ([linked](#across-a-broker) to the enqueue) |
| `asyncresponse.redis.receive` | Redis Streams subscriber message handling |
| `asyncresponse.azure_service_bus.receive` | Azure Service Bus subscriber message handling |
| `asyncresponse.pubsub.receive` | Google Pub/Sub subscriber message handling |
| `asyncresponse.rabbitmq.receive` | RabbitMQ subscriber message handling |
| `asyncresponse.kafka.receive` | Kafka consumer message handling |
| `asyncresponse.sqs.receive` | AWS SQS subscriber message handling |
| `asyncresponse.nats.receive` | NATS JetStream subscriber message handling |
| `asyncresponse.postgresql.receive` | PostgreSQL transport subscriber message handling |
| `asyncresponse.sqlserver.receive` | SQL Server transport subscriber message handling |
| `asyncresponse.mongodb.receive` | MongoDB transport subscriber message handling |
| `asyncresponse.lost_subscriber.dispatch` | recovery callback routing when no waiter is alive, tagged `asyncresponse.lost_subscriber.kind` (`response`\|`exception`) and `asyncresponse.lost_subscriber_route` |
| `asyncresponse.watchdog.scan` | one recovery watchdog scan, tagged with its counts (`asyncresponse.watchdog.total_entries`, `stale_entries`, `unprobeable_entries`, `unreadable_entries`, …) |
| `asyncresponse.flow.execute` | one durable-flow run execution, tagged `asyncresponse.flow_id` and `asyncresponse.flow_type` (see [durable-flows.md](durable-flows.md)) |

Every transport, the in-memory one included, emits an `asyncresponse.worker.publish` producer
span on publish; every broker and database transport also emits its consumer receive span on
consume (both ACK modes). A receive span carries the standard messaging attributes
(`messaging.system`, `messaging.destination.name`, and `messaging.message.id` where the broker
exposes one), the transport (`asyncresponse.transport`), role and ACK mode
(`asyncresponse.<transport>.role` / `.ack_mode`), and the correlation id. Transports that count
delivery attempts tag them too: PostgreSQL, SQL Server and MongoDB use
`messaging.message.delivery_attempt`; Redis and Kafka use `asyncresponse.redis.delivery_attempt` and
`asyncresponse.kafka.delivery_attempt`; SQS uses `messaging.aws_sqs.receive_count` and NATS
`messaging.nats.num_delivered`.

Common tags include `asyncresponse.correlation_id`, `asyncresponse.channel`,
`asyncresponse.transport`, `asyncresponse.payload_type`, `asyncresponse.subscribers`,
`asyncresponse.worker.service` / `.method`, `asyncresponse.reply_target.name` / `.transport`, and
`error.type` on failures. Values read off a stream or store before validation (the correlation id,
reply target, worker service and method) are bounded and escaped — control characters, line and
paragraph separators, bidi controls and backslashes become `\uXXXX`, overlong values are cut with an
ellipsis — so an ordinary value is tagged unchanged but a hostile one cannot flood the trace backend.
On `asyncresponse.lost_subscriber.dispatch`, `asyncresponse.payload_type` is the materialized type,
else the registration's persisted type name, and is unset for a raw payload with no registration.

### Across a broker

**Jobs are linked.** What a broker or a database hands out runs in a trace of its own, beginning with the
receive span. Its `asyncresponse.worker.execute` span has a **link** to the span that enqueued the job, whose
`traceparent` and `tracestate` travel in the job's envelope. It is a link and not the parent because the job
may start a flow that runs for weeks. A job that is put off or published anew keeps the link to whoever enqueued
it first. On the in-memory transport the job belongs to the trace of the enqueue itself.

**Responses are not.** `asyncresponse.wait` belongs to the trace of the code that waits,
`asyncresponse.set_response` and `asyncresponse.ingress.response` to the trace of whoever publishes or delivers
the response. Search for their common tag, `asyncresponse.correlation_id`.

If a job, a recovery callback or what a flow does is to be part of the request's own trace, let an
`IAsyncResponseContextPropagator` carry it. The library restores it before each of them (for a flow, before every
execution, however long the flow lasts), and they run under the span that it starts:

```csharp
public sealed class TracePropagator : IAsyncResponseContextPropagator
{
    private static readonly ActivitySource Source = new("MyApp.Jobs"); // tracing.AddSource("MyApp.Jobs")

    public void Capture(IDictionary<string, string> carrier)
    {
        if (Activity.Current is { IdFormat: ActivityIdFormat.W3C, Id: { } id })
            carrier["traceparent"] = id;
    }

    public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
    {
        carrier.TryGetValue("traceparent", out var request);
        return (IDisposable?)Source.StartActivity("continued", ActivityKind.Consumer, request) ?? Nothing.Instance;
    }

    private sealed class Nothing : IDisposable
    {
        public static readonly Nothing Instance = new();
        public void Dispose() { }
    }
}
```

Register it with `.WithContextPropagator<TracePropagator>()`.

## Metrics

Subscribe to `AsyncResponseDiagnostics.MeterName` (`"AsyncResponse"`):

```csharp
using AsyncResponse;
using OpenTelemetry.Metrics;

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics
        .AddMeter(AsyncResponseDiagnostics.MeterName)   // "AsyncResponse"
        .AddAspNetCoreInstrumentation());
```

### Instruments

| Instrument | Type (unit) | Tags | What it tells you |
|---|---|---|---|
| `asyncresponse.lost_subscriber.dispatches` | counter (`{dispatch}`) | `kind` = `response`\|`exception`, `route` = `resume`\|`failure`\|`keep_waiting`\|`mixed`\|`unclassified`, `invoked` = bool, `failed` = bool | The core "how often does recovery fire" SLO: every response or exception published with nobody listening, by route and whether a callback was called. `failed` is true when a callback failed in a way that may pass: the publish threw and is repeated, and each attempt counts, so one delivery whose resume callback keeps failing counts four times. A fan-out counts once, also when only some of its callbacks failed. A publish that ends before anything is dispatched, because the registrations cannot be read or it is not certain that nobody waits, is not counted; it is delivered again. `unclassified` is a response without a verdict: nobody is registered for it any more (a late duplicate; `invoked` is false), or it cannot be read as its registered type. `mixed` means shared-correlation registrations took different routes in one dispatch; each registration's own span carries its true route. On the database channels, `unclassified` with `invoked` = false also counts a response stored for a wait without a callback whose subscriber row had lapsed. |
| `asyncresponse.waiter.timeouts` | counter (`{timeout}`) | `channel` = `inmemory`\|`redis`\|`nats`\|`postgresql`\|`sqlserver`\|`mongodb` | Waiters that hit their timeout before a terminal response. |
| `asyncresponse.channel.overloaded_waits` | counter (`{wait}`) | `channel` = `redis`\|`nats` | Waits faulted as indeterminate because responses for their correlation id arrived faster than the wait could process them and the bounded per-wait buffer was full — 1,024 on Redis; on NATS the subscription buffer (the connection's `SubPendingChannelCapacity`, 16,384 by default) dropped a message. The database channels keep their backlog server-side. Alert on any sustained rate: speed up the completion predicate, publish fewer progress messages, or move the wait to a database channel. |
| `asyncresponse.channel.sweep.duration` | histogram (`s`) | `channel` = `postgresql`\|`sqlserver`\|`mongodb` | One full dispatch sweep of a database response channel across every locally subscribed correlation id. Recorded only for sweeps that visited a waiter and had no failed correlation id (a failed sweep measures the outage, not the sweep). A sweep longer than half of `DeliveryConfirmationTimeout` also logs a warning (at most once a minute): cross-process responses then risk being claimed for recovery before the sweep reaches their waiter — reduce waiters per process, raise `DeliveryConfirmationTimeout`, or check database latency. The instrument advises buckets from 5 ms to 10 s. |
| `asyncresponse.worker.jobs` | counter (`{job}`) | `outcome` = `executed`\|`failed`\|`rejected`\|`redelayed`\|`dropped` | Worker job outcomes. `failed` counts individual attempts. `rejected` is an envelope refused without dispatch: an unusable correlation id or an unparseable body (both acknowledged), or a schema version this build does not support (whether or not its shape still parses here) or a target the callback authorizer refuses (both thrown, so the transport redelivers — a newer or differently configured replica can run it — then dead-letters). `redelayed` is a delayed job delivered early: re-published for the remainder, or, when it comes again after that, acknowledged (one per delivery, not an execution). `dropped` is the in-memory transport's terminal outcome: a job that failed `MaxDeliveryAttempts` times, or one that had not started when the host's stop had to end (broker transports dead-letter the first and keep the second). A delivery that was handed back is not counted, nor does it mark a span as failed: the host is stopping, or the job wakes up a flow that is still running on this very job (counted by `asyncresponse.flow.own_job_redeliveries`). Alert on `rejected`: each is a producer-side contract violation, a producer ahead of this build, or a target outside the allowlist. |
| `asyncresponse.subscriber.connected` | observable gauge (`{subscriber}`) | `transport` = `inmemory`\|`redis`\|`nats`\|`postgresql`\|`sqlserver`\|`mongodb`\|`rabbitmq`\|`kafka`\|`aws_sqs`\|`azure_service_bus`\|`google_pubsub`, `role` = `worker`\|`response` | `1` while the broker or database answers the subscriber, `0` while it does not, whether the subscriber goes on trying or has given up. A subscriber that asks for nothing reports nothing: a worker subscriber before the application has started, any while it stops, and one that has failed while long work has taken all its places since. With several hosts in one process the lowest value counts. |
| `asyncresponse.worker.waiting_flows` | observable gauge (`{flow}`) | `transport` | Durable flows that wait in this process for an answer, a timer or their turn, each with its message in hand. Above `WorkerSubscriber.MaxWaitingJobs` the jobs behind them run one at a time while waiting flows keep every other place, and each further flow that waits holds them up for a second: add replicas, or raise the option. |
| `asyncresponse.transport.dead_lettered` | counter (`{message}`) | `transport`, `role` = `worker`\|`response` | Messages the transport has given up on: moved to its dead letters, handed to the broker for them, or failed on the last delivery that the broker is known to allow. For a durable flow that message is what would have woken it up, and nothing else does. What the broker moves on its own is not counted: a message whose last delivery ended with the process, and everything on Google Pub/Sub. So watch the depth of the dead-letter queue as well. |
| `asyncresponse.worker.inmemory_overflow_depth` | observable gauge (`{job}`) | — | Follow-up jobs the in-memory worker transport holds past `QueueCapacity` (summed over the process's transports), bounded by `InJobOverflowCapacity`. Staying near the bound means a handler fans out faster than the workers drain. |
| `asyncresponse.worker.inmemory_overflow_rejections` | counter (`{job}`) | — | Follow-up publishes the in-memory transport refused at `InJobOverflowCapacity`; the publishing job failed and is retried by the in-process retry ladder. Alert on any sustained rate: raise the capacities or add workers. |
| `asyncresponse.worker.inmemory_delayed_jobs` | observable gauge (`{job}`) | — | Delayed jobs the in-memory worker transport holds — waiting on their due time, or fired and waiting for queue room (summed over the process's transports), bounded by `DelayedJobCapacity`. Staying near the bound means more flows sleep at once than the capacity was sized for. |
| `asyncresponse.worker.inmemory_delayed_rejections` | counter (`{job}`) | — | Delayed publishes made from inside a running job (a flow parking on a timer) that the in-memory transport refused at `DelayedJobCapacity`; the publishing job failed and is retried by the in-process retry ladder. Alert on any sustained rate: raise `DelayedJobCapacity`. |
| `asyncresponse.flow.own_job_redeliveries` | counter (`{delivery}`) | `resolution` = `redelayed`\|`waiting` | Durable-flow wake-ups that found the execution lease held for their **own** job: a broker in-flight ceiling lapsed under a running handler. Never acknowledged as duplicates — `redelayed`: re-published as the same job past the holder's lease, on a transport that can delay; that is done at the first look, so a wake-up whose process has just died counts as well (on an SQS FIFO queue, and on Pub/Sub with a `DeadLetterPolicy`: published anew at the second delivery; one that a later copy has replaced already is only acknowledged); `waiting`: the holder is alive, and the job was handed back to the transport (`DurableFlowLeaseContendedException`); on Kafka, where a rebalance is enough to cause it, and on RabbitMQ, where the wake-up of a flow that waits long is replaced by a copy, it is one per look at the running flow and needs no action. Elsewhere shorten the park (`DurableFlowOptions.MaxInProcessParkDuration`) or raise the broker ceiling (see [durable-flows.md](durable-flows.md#what-happens-when-things-die)). |
| `asyncresponse.ingress.unroutable_responses` | counter (`{message}`) | — | Inbound responses acknowledged without routing because their correlation id is missing or outside the portable contract (see [security.md](security.md#explicit-correlation-id)) — redelivery could never route them. Alert on any non-zero rate: each is a producer-side contract violation. |
| `asyncresponse.ingress.oversized_messages` | counter (`{message}`) | `route` = `response`\|`worker` | Inbound messages acknowledged without processing because they exceed `AsyncResponseOptions.MaxInboundMessageChars`. The waiter of a response is told, if the message has the correlation id in a header. Alert on any non-zero rate: the message is gone, and either a producer sends more than the deployment allows or the cap is too low. |
| `asyncresponse.recovery.scan_failed` | observable gauge (`{scan}`) | — | `1` while the last watchdog scan failed: the store, or a part of it, was out of reach. The other `asyncresponse.recovery.*` gauges then keep what the last successful scan found, and the recovery health check reports **Degraded**. The scan is repeated after a minute, then after 2, 4, 8 … minutes, up to `Watchdog.Interval`. Until one succeeds nobody looks for stuck flows, so alert on it when it lasts. |
| `asyncresponse.recovery.outstanding` | observable gauge (`{entry}`) | — | Persisted recovery registrations at the last successful watchdog scan. |
| `asyncresponse.recovery.active_waiters` | observable gauge (`{entry}`) | — | Registrations that still have a live waiter. |
| `asyncresponse.recovery.stale` | observable gauge (`{entry}`) | — | Registrations that are old and have no live waiter — probably stuck flows. |
| `asyncresponse.recovery.unprobeable` | observable gauge (`{entry}`) | — | Registrations whose waiter liveness could not be probed (a probe outage, or no `IActiveSubscriberProbe` registered); their staleness is unknown and never flagged. Non-zero degrades the recovery health check. |
| `asyncresponse.recovery.unreadable` | observable gauge (`{entry}`) | — | Stored registrations the last scan found but this build cannot read (malformed, incomplete identity, or a newer schema version). A response for their correlation id is refused and redelivered, readable siblings included. Non-zero degrades the health check; expect it briefly during a rolling upgrade that raised the schema version — otherwise it needs an operator (the store logs a warning for each). |
| `asyncresponse.recovery.scan_truncated` | observable gauge (`{scan}`) | — | `1` when the last scan stopped at `Watchdog.MaxScanEntries`: `outstanding`/`stale` describe the buffered subset only and the health check reports **Degraded**. Alert on it — a capped scan cannot attest staleness. |
| `asyncresponse.type_resolution.unresolved` | counter (`{failure}`) | `kind` = `service`\|`payload`\|`resolver` | Persisted callback/payload type names that could not be resolved (see [security.md](security.md#type-resolution-for-plugins--assemblyloadcontext)). `resolver` counts a registered resolver that threw — once per throw, even when a later resolver then answered — so a broken resolver is visible apart from a name nothing knows. |
| `asyncresponse.flow_state.pruned_rows` | counter (`{row}`) | `provider` | Expired durable-flow ledger rows deleted by the relational stores' opportunistic prune (PostgreSQL, SQL Server, MySQL, SQLite, Oracle, EF Core). |
| `asyncresponse.flow_state.prune_failures` | counter (`{failure}`) | `provider` | Opportunistic prunes that failed; the flow creation they rode on still succeeded and the next `PruneInterval` retries. Alert on a sustained rate: expired rows are accumulating. |
| `asyncresponse.flow_state.prune_budget_exhausted` | counter (`{prune}`) | `provider` | Prunes that stopped at `PruneBudget` with expired rows left. Either the backlog is outgrowing the prune: raise `PruneBudget` or shorten `PruneInterval`. Or, on SQL Server, another session has locked their page or the whole table for all that time; the warning in the log says which. |
| `asyncresponse.flow_state.checkpoint.size` | histogram (`By`) | `provider` | UTF-8 size of every durable-flow ledger a store serialized for a write (on Cosmos DB of the document that carries it; a create or a checkpoint, whether or not it then won its revision check), recorded by every bundled store (`provider` = `InMemory` for the in-memory one) once per serialization — a retried write records again. Not recorded: `ValidateCreate`'s preflight, or a ledger refused by `MaxStateBytes`. Every write serializes the **whole** ledger, so the **sum** is the cumulative serialization cost (it grows with the square of a run's retained steps) and the **count** the number of writes. Use the distribution to set `LedgerSizeWarningBytes`, `MaxRetainedSteps` and `MaxStateBytes`; see [supported ledger budgets](durable-flows.md#supported-ledger-budgets). Measured only while something listens. |

**Alert first on these:**

- `asyncresponse.subscriber.connected` is `0` for five minutes. That replica takes no jobs or no responses, and
  otherwise looks like an idle one: its subscriber goes on trying for as long as the process lives. Its log lines
  name the reason, and turn from Warning into Error after three minutes.
- `asyncresponse.transport.dead_lettered` goes up, or the depth of a dead-letter queue that the broker fills.
- `asyncresponse.worker.waiting_flows` stays above `MaxWaitingJobs`.
- `asyncresponse.recovery.stale` is not zero.
- `asyncresponse.recovery.scan_failed` is `1` for ten minutes.

Alert on the lost-subscriber counter **where `failed` is true**: recovery itself does not work, usually
because something the callbacks need is down, and a response stays in its queue only for as long as its
transport's attempts last. The Error line of the failed publish names the cause.

Alert on it **where `invoked` is true** as well: a non-zero `route=failure` or
`route=unclassified` rate there means flows are dying mid-wait and being failed on recovery. With
`invoked = false` no callback ran, and that is mostly harmless: a redelivered response, or progress
that arrives after completion, finds neither a waiter nor a registration and counts as `unclassified`
(a late exception as `failure`). What does need a look there — a registration without a failure
callback, or a callback that cannot be invoked — is a log line of the dispatcher.
`route=keep_waiting` is benign by itself (checkpoints arriving while nobody listens), but a
registration that keeps waiting and never resumes is a stuck flow — pair it with the watchdog. A
rising `asyncresponse.recovery.stale` gauge is the signal of flows whose waiter is gone and whose answer never
came. It does not see a run whose wake-up was dead-lettered.

The recovery gauges come from the watchdog's scans and from nothing else. Until the first scan of a
process has finished (`Watchdog.StartupDelay`, 5 minutes by default, plus the jitter) and after its
watchdog has stopped, they report **nothing** rather than zero. Let an alert on `stale` look back over
that gap, for example with `last_over_time` in Prometheus; otherwise each deploy resolves it.

## Health checks

```csharp
builder.Services.AddHealthChecks()
    .AddAsyncResponseRecoveryCheck()
    .AddAsyncResponseSubscriberCheck(tags: ["live"]);

app.MapHealthChecks("/readyz");
app.MapHealthChecks("/livez", new HealthCheckOptions { Predicate = check => check.Tags.Contains("live") });
```

| Check | `Degraded` | `Unhealthy` |
|---|---|---|
| `AddAsyncResponseRecoveryCheck()` | Flows are probably stuck, or nobody can tell ([recovery.md](recovery.md#the-recovery-watchdog--health-check)). | never |
| `AddAsyncResponseSubscriberCheck()` | A subscriber of this host has not received for longer than `maxSilence` (one minute), or more flows wait in it than its `MaxWaitingJobs`. | A subscriber has given up, and only a restart of the process helps: NATS.Net does that with a connection whose login is refused twice in a row. |

A subscriber that asks for nothing, because long work has taken all its places, is not reported. If its broker goes away
meanwhile, that shows once a place is free.

Neither asks a server: they read what the watchdog and the subscribers have reported. ASP.NET Core answers
`Degraded` with 200 and `Unhealthy` with 503, so with the subscriber check on the **liveness** endpoint the
orchestrator restarts the process exactly when that helps. Leave its `failureStatus` at `Degraded` there. With
`Unhealthy`, an outage of the broker would restart every replica, again and again.

Descriptions and data are for operators: they name queues, correlation ids and the messages of exceptions. On a route
that others can reach, return the status alone, as ASP.NET Core does unless you set a `ResponseWriter`.

## Logs

A worker job that fails is a Warning of the ingress, which names its service and method, its correlation id and, for
a durable flow, the flow id. A failed attempt of a flow has a line of its own in front of that, with the step, the
number of the attempt and the exception.

The transport's line comes last, and **its level is the one to alert on**: a Warning when the message comes again and its
last attempt will be an Error, and else an Error. So each failed attempt is an Error where the transport knows of no last
one:

- with `MaxDeliveryAttempts = 0`, the default on RabbitMQ;
- on Google Pub/Sub, which does not tell a subscriber how many attempts there are;
- on SQS, while the queue has no redrive policy or the subscriber may not read it (`sqs:GetQueueAttributes`);
- on Azure Service Bus from the tenth delivery on, and on RabbitMQ from the 21st: the queue may have a limit of its own,
  and these are the usual ones.

## A telemetry failure never decides an outcome

Metrics and spans are recorded on the library's decision paths (after a worker job ran, after a lost
response was routed), and a listener's callback runs on the recording thread. A `MeterListener`
measurement callback, or an `ActivityListener` sampling, started or **stopped** callback, that throws
costs **that measurement or span** and nothing else: every measurement goes through a guarded
recorder, and every span starts and ends through guarded helpers. A span's stopped callback runs
when the span ends — after the work it describes is done — so an unguarded end turned a worker job
that ran, a response that was published, or a recovery callback that was invoked into a failed
delivery the transport redelivered, and the work ran again. Every operation span (publish, receive,
ingress, worker execution, recovery dispatch, flow execution, watchdog scan) and the waiter's
`asyncresponse.wait` span now end without letting that callback's exception escape, and the ambient
span is restored to the one the operation started under.

The same holds for log lines on those paths — the worker executor, the ingress, the recovery
dispatcher, and `IDurableFlows.StartAsync`, which returns the id of
the run it published even when the logging provider throws (Microsoft.Extensions.Logging rethrows a
provider's failure).

One thing remains the host's to keep healthy: observable gauges, which are read on the listener's
own thread.

> **Not emitted:** broker/store-native queue depth and size (Redis key count, JetStream stream
> backlog, Service Bus queue length, Pub/Sub subscription depth, database table row counts) — read
> those from your broker or database metrics. AsyncResponse measures only what happens inside the
> library.
