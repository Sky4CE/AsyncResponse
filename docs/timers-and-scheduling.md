# Durable timers, delayed jobs, and cron-scheduled flows

"Sleep for three days inside a flow" and "start this flow every night at 06:00" are first-class
operations. A sleep survives crashes, redeploys, and redeliveries on every flow store and worker transport that outlives
the process, a schedule needs no leader among its replicas, and both run instantly in tests on the
[AsyncResponse.Testing virtual clock](testing.md).

**On this page**

- [Durable timers inside flows](#durable-timers-inside-flows)
- [How a sleeping flow costs nothing](#how-a-sleeping-flow-costs-nothing)
- [Delayed worker jobs](#delayed-worker-jobs)
- [Native delayed delivery by transport](#native-delayed-delivery-by-transport)
- [Cron-scheduled flows](#cron-scheduled-flows)
- [Cron syntax](#cron-syntax)
- [Semantics worth knowing](#semantics-worth-knowing)

## Durable timers inside flows

`DelayAsync` sleeps for a duration; `DelayUntilAsync` sleeps to an absolute UTC instant. Both are
checkpointed steps: the due time is persisted the first time the step is reached, replays wait out
the **remainder** (never restart the delay), and a completed timer is skipped like any memoized
step. A non-positive delay, or an instant in the past, completes immediately.

```csharp
public async Task ExecuteAsync(IDurableFlowContext flow, OrderInput input)
{
    await flow.StepAsync("reserve-stock", () => _inventory.ReserveAsync(input.OrderId));

    // Give the customer three days to pay. The run holds NO worker, lease, or memory meanwhile.
    await flow.DelayAsync("payment-window", TimeSpan.FromDays(3));

    var payment = await flow.StepAsync("check-payment", () => _payments.CheckAsync(input.OrderId));
    if (!payment.Received)
        await flow.StepAsync("cancel", () => _inventory.ReleaseAsync(input.OrderId));
}
```

A timer's cancellation token (like every step's) stops *this execution*, not the timer: the due
time stays checkpointed and the next delivery resumes the remainder.

Inside the trigger of an awaited step a timer may take `TimerInProcessThreshold` at most (10 seconds by
default), whatever the transport; a longer one throws. See
[the rules](durable-flows.md#the-rules-there-are-only-three).

## How a sleeping flow costs nothing

On a transport with native delayed delivery (`IDelayedWorkerTransport`) the run **suspends** — the
same mechanism as awaiting a child flow. The executor persists the due time, enqueues a *delayed
wake-up job*, and ends the current delivery. At the due time the broker delivers the wake-up, any
replica re-executes the flow, completed steps skip, and the timer step completes. While the flow
sleeps no worker is occupied, no lease is renewed, and nothing is held in process — a crash during
the sleep is a non-event, because the wake-up lives on the broker.

- **Short remainders stay in process.** A remainder at or under
  `DurableFlowOptions.TimerInProcessThreshold` (default 10 seconds; zero always suspends) waits
  under the execution lease — a broker round-trip for a two-second sleep costs more than it frees.
- **Capped per-hop delays chunk transparently.** Wake-ups carry their absolute due time
  (`WorkerJobEnvelope.NotBeforeUtc`), and the shared worker-job executor re-publishes any job
  delivered early for the remainder. A 3-day sleep on SQS (15-minute cap) is ~288 automatic hops,
  none of which run flow code. When the broker loses the acknowledgement of a hop, the message comes back
  beside its successor. A replica that has published a later one drops it, so there are never more of a job
  for long than there are replicas.

### Timers that wait in process

On transports **without** native delayed delivery (Kafka, RabbitMQ, Google Pub/Sub, Redis Streams,
NATS, and an SQS FIFO queue), timers wait in process under the execution lease — the same footprint
and crash story as an awaited step: broker redelivery of the executing job resumes the remainder. The
subscriber goes on with its next job meanwhile (not on Kafka, where a waiting flow holds its partition).
Once the timer is due, the flow goes on in its turn: when the job that is running then has ended, or waits
itself ([transport semantics](transport-semantics.md#identical-everywhere)).

Such a wait holds its broker delivery unsettled, and some brokers cap how long one delivery may stay
in flight however alive its handler is. Past the ceiling the broker hands the **same job** to
another consumer while the first handler is still sleeping. And some drop a message at a certain age, in hand
or not. Nothing would continue the run then if its process died:

| Broker | In-flight ceiling, or the end of the message |
|---|---|
| Kafka | The worker topic's `retention.ms` (7 days unless you set it): a record of that age is deleted, read or not. Mirror it in `WorkerTopicRetention`. |
| NATS | None. On a worker stream with a `max_age` the message is gone at that age. |
| Google Pub/Sub | `MaxTotalAckExtension` (default 60 minutes). The message is gone at the end of the subscription's retention (7 days unless you set it). A client cannot see that, so a day is assumed. |
| RabbitMQ | `consumer_timeout` (default 30 minutes) — mirror your broker's value in [`BrokerConsumerTimeout`](configuration.md#rabbitmq-options). The clock starts when the broker *sends* a delivery, so prefetched deliveries age while they wait: the transport advertises half of `BrokerConsumerTimeout` and leaves the other half for the jobs in front; all of it with `WorkerSubscriber.PrefetchCount = 1`, and less, down to one minute, with `MaxWaitingJobs = 0` (a startup warning flags a share below that floor). |
| SQS | 12 hours (the visibility-timeout maximum) with `VisibilityRenewalInterval` set. With only `VisibilityTimeout` set, that timeout. With neither, 12 hours is advertised but the queue's own visibility timeout applies — set `VisibilityTimeout` to advertise the real value. |
| Azure Service Bus | None with lock renewal (the default). With `LockRenewalInterval = null` the entity's lock duration applies, advertised as its 5-minute maximum. On a queue with a time to live the message is gone when that is over. |

None of them advertises a ceiling under early ACK (`AckAfterEnqueue`), where nothing stays unsettled
at the broker. (Service Bus and standard SQS queues suspend long timers, so their
ceilings matter only for in-process waits: short remainders and awaited steps.)

A transport that knows its ceiling advertises it (`IWorkerTransportInFlightLimit`), and the engine
waits a long sleep in **hops**. Each hop parks for the shortest of: half the ceiling; what the
delivery has left of the ceiling after the steps that ran before the timer, less a tenth of the
ceiling as headroom (with nothing left it hands over at once); half of the time until the broker drops the
message, but at least 30 seconds; and `DurableFlowOptions.MaxInProcessParkDuration`. Then it checkpoints, publishes an immediate wake-up
for the run, and ends the delivery; the replay resumes the same timer (its due time is
checkpointed) under a fresh delivery whose in-flight clock starts again. A wake-up that arrives
while its own handler is still running is recognised and never acknowledged as a duplicate (see
[durable-flows.md](durable-flows.md#what-happens-when-things-die)). A transport with neither
delayed delivery nor a ceiling waits a sleep longer than the ~49.7-day .NET timer ceiling in hops
of that length. A hop needs the flow store. When that is away for so long that the broker drops the message
first, a copy takes its place as soon as the delivery fails, and a warning names the run.

**An awaited step is handed over in the same way** when it may wait for longer than its message lives, or
than half of a ceiling of two hours or more. The next execution re-attaches with the same correlation id and
deadline, so nothing is sent again and no attempt is counted. But the flow is replayed up to the step:

- a step in front of it whose failure the flow has caught is tried once more;
- a time limit that flow code measures itself (`CancelAfter`, `Task.WhenAny`) begins anew, and one that is longer than
  the time between two hand-overs is never reached. Give the step a `timeout` instead;
- an answer that lands in between is recovered, as at a host stop
  ([what happens when things die](durable-flows.md#what-happens-when-things-die)).

That is why it is not done for a lower ceiling: the broker delivers the job again now and then while the flow
waits, and the engine recognises it. A warning names the step, the budget and the limit there, and also on a
channel that keeps no registration for the answer, where a wait cannot be handed over. As a rule RabbitMQ needs
none of this, since the transport replaces such messages itself. `MaxInProcessParkDuration` is for timers only.

**Host stop** ends an in-process timer wait the same way: the run checkpoints, publishes an
immediate wake-up, and acknowledges its delivery. A sleep that spans many deploys therefore never
accumulates delivery attempts — brokers count an unsettled redelivery as a failed one, and an
attempt cap would eventually dead-letter the run's only wake-up without running it. A timer reached
on a host that is already stopping, or whose hand-over cannot be published, hands the delivery back
to the transport instead (`DurableFlowInterruptedException`) for redelivery to a live replica or
after the restart. That redelivery does count: on RabbitMQ it arrives `redelivered`, so a worker
`MaxDeliveryAttempts` of 1 rejects it unrun (the worker subscriber warns at startup) — keep it at 5
or more, because a quorum queue counts every such return as an attempt. Either way host stop decides,
even when the token passed to `DelayAsync` is one it also cancels (`ApplicationStopping` injected into
the flow), and the executor runs none of its failure path (no failure checkpoint, no error span).

An awaited step's wait is handed over at host stop the same way, a few seconds later and with its
original deadline; see [Compensation](durable-flows.md#compensation) for what is specific to it.

### How long one sleep can be

On both paths the ledger's TTL is extended to cover the sleep, so a run never out-sleeps its own
state. That bounds a single sleep at the 3650-day persistence ceiling **minus**
`DurableFlowOptions.StateExpiry` (default 14 days → 3636 days), so the extended TTL outlives the due
instant by the full idle margin. A longer delay fails the run terminally, naming the budget.

## Delayed worker jobs

Outside flows, the fluent builder can schedule any worker job:

```csharp
await _asyncResponse.EnqueueWorkerAsync<INotificationService>(
    svc => svc.SendReminderAsync(customerId),
    delay: TimeSpan.FromHours(4));
```

This requires a transport that implements `IDelayedWorkerTransport` in its current configuration
(see the matrix below); otherwise the call throws with guidance. A delay may be at most 3650 days;
one longer than the transport's per-hop cap chunks automatically through the `NotBeforeUtc`
re-publish chain. Inside a flow, prefer `flow.DelayAsync(...)` followed by a normal enqueue — that
works on every transport.

## Native delayed delivery by transport

| Transport | Native mechanism | Per-hop cap | Notes |
|---|---|---|---|
| In-memory | `TimeProvider` timer wheel | ~49.7 days (chunked) | Delayed jobs share the process lifetime and are dropped (logged) at shutdown. Bounded by `DelayedJobCapacity` (default 4096): an external publisher waits for a slot; a flow parking from inside a job is rejected and redelivered. Virtual-clock aware in tests. |
| Azure Service Bus | scheduled messages (`ScheduledEnqueueTime`) | none | The broker holds the message; survives restarts. |
| AWS SQS | `DelaySeconds` | 15 min (chunked) | Standard queues only. SQS rejects per-message delays on FIFO queues, so a FIFO worker queue advertises **no** delay capability: flow timers wait in process and a bare delayed enqueue fails at the call site. On FIFO, flow jobs without a correlation id also share one message group, so a flow parked in process holds every other flow's jobs — prefer a standard worker queue for durable flows. |
| PostgreSQL | `available_at` gate on the claim query | none | Due time on the **database** clock (`now() + delay`); precision bounded by the subscriber's `EmptyPollDelay`. |
| SQL Server | `available_at` gate on the claim query | none | Due time on the database clock (`SYSUTCDATETIME()`); precision as PostgreSQL. |
| MongoDB | `available_at` gate on the claim filter | none | Due time stamped on the **database** clock (`$$NOW + delay`) in one atomic write; precision as PostgreSQL. A job that is due more than a second later wakes no change stream. Early delivery caused by skew between this host's clock (which stamps `NotBeforeUtc`) and the server's is corrected by the `NotBeforeUtc` guard, which executes rather than re-publishing forever once the remainder stops shrinking. |
| Kafka, RabbitMQ, Google Pub/Sub, Redis Streams, NATS | — | — | No native delay: flow timers wait in process; a bare delayed enqueue throws. |

## Cron-scheduled flows

Start a flow on a schedule, with **no leader election**:

```csharp
services.AddAsyncResponse()
    .WithRedisChannel(...)
    .WithRabbitMqTransport(...)
    .WithPostgreSqlDurableFlows(...)
    .WithScheduledFlow<NightlyReportFlow, ReportInput>(
        name: "nightly-report",
        cron: "0 6 * * *",
        input: occurrence => new ReportInput(occurrence),
        configure: s => s.TimeZone = TimeZoneInfo.FindSystemTimeZoneById("Europe/Berlin"));
```

Every replica runs the scheduler and computes the same occurrence and the same deterministic run id,
`sched:{name}:{occurrence as UTC yyyyMMddTHHmmssZ}` (`sched:nightly-report:20300101T060000Z`). The
flow store's atomic create accepts exactly one; the losers re-enqueue the same run. (In a zone other than
UTC that takes the same [time-zone data](#cron-syntax) on every replica.) The execution
lease keeps those duplicate wake-ups from running the flow concurrently but does not deduplicate
them: one that arrives after the run has parked (on a child flow, or a durable timer on a
delayed-capable transport) replays it — completed steps skip — and re-parks it with its own wake-up.
A run that parks early can therefore carry one wake-up chain per replica for its lifetime: extra
executions, ledger writes, and observer events, never a repeated step.

`WithScheduledFlow` also registers the flow like `WithDurableFlow` (statically routed, so scheduled
flows are trim/AOT-safe) and validates at the call site: the name must be unique and produce
portable flow ids, and the expression must parse and have a future occurrence.

The `input` factory receives the occurrence's scheduled UTC instant and **must be deterministic
across replicas** — the idempotent start compares inputs, so don't put `Guid.NewGuid()` in it.

| `ScheduledFlowOptions` | Default | Meaning |
|---|---|---|
| `TimeZone` | UTC | Zone the expression is evaluated in. Any other than UTC needs the same [time-zone data](#cron-syntax) on every replica. |
| `Enabled` | `true` | `false` keeps the registration (and its flow routing) but schedules nothing — e.g. per environment. |
| `RedriveInterval` | 30 seconds | Retry cadence for an occurrence whose start could not be published. |
| `StartupRedriveWindow` | 1 hour | How far back the startup probe looks for lost starts, and for the latest occurrence that has no run; zero disables it. |

**A due occurrence whose start could not be published is never abandoned while the process
lives.** Starting an occurrence publishes its start job first — the job carries the initial ledger
and creates the run when executed (see
[durable-flows.md](durable-flows.md#what-happens-when-things-die)) — so a publish that fails after
the start's own retry ladder (a broker outage; `DurableFlowNotDispatchedException`) persists
nothing. The scheduler keeps such an occurrence in an in-process re-drive queue and repeats the
idempotent start every `RedriveInterval` until the job is published or the run is seen to have
executed (another replica started it). It goes on for `StateExpiry` after the occurrence was due;
later, an absent ledger no longer means "not yet published" (see
[below](#semantics-worth-knowing)). The queue holds at most 256 occurrences per schedule: beyond that
it drops the oldest with an error naming its id. The queue dies with its process: an
occurrence whose publish was still failing at shutdown — or whose publish the host stop cancelled —
persisted nothing, so it is skipped like any occurrence missed while no replica was up. One warning at the stop
names those occurrences. Look each up with `GetStateAsync`; where there is no run,
[start the flow by hand](#semantics-worth-knowing).

**At startup, each schedule probes for lost starts.** It looks back `StartupRedriveWindow` (at most
the 64 most recent occurrences, so a long window on a frequent schedule costs startup nothing) and
re-drives any occurrence whose ledger *exists*, is Running, and has zero attempts — a start whose
job was published and then lost in transit (an early-ACK worker subscriber, a broker that dropped
it). A run merely queued behind a busy worker looks the same and is re-driven harmlessly: the lease
keeps the two wake-ups from running the flow at once and completed steps replay from their
checkpoints (a run that has parked by then gains a second wake-up chain, as above). Every re-drive
is logged, and so is the latest occurrence in the window that has **no** run: it fell due while no replica was up,
unless the schedule is new. The scheduler's logging is best-effort: each outcome — queue for re-drive, start, skip —
is decided before its log line, so a logging provider that throws neither loses an occurrence nor
stops the schedule (or the host).

## Cron syntax

Exactly five fields — `minute hour day-of-month month day-of-week` — parsed by `CronSchedule`
(public, usable on its own via `CronSchedule.Parse(expression, timeZone)` and
`GetNextOccurrence`). There is no seconds field, no `@daily`-style macro, and no `L`/`W`/`#`.

- `*` (and `?` in the day fields), single values, lists `1,15`, ranges `1-5` (wrap-around
  `22-2` supported), steps `*/15`, `10-40/5`, `8/2`, names `JAN…DEC` / `SUN…SAT`
  (case-insensitive).
- Day-of-month and day-of-week combine with classic Vixie-cron semantics: **OR** when both are
  explicitly restricted, **AND** when either is star-shaped (`*`, `*/2`, `?`) — a star-step field
  stays out of the either/or rule while its step mask still applies, as Vixie's
  `DOM_STAR`/`DOW_STAR` flags do. `0` and `7` are both Sunday, and a stepped day-of-week range that
  wraps past Saturday strides on the real 7-day week — `SAT-MON/2` fires Saturday and Monday, not
  Saturday and the Sunday duplicate.
- Expressions are validated at registration — a typo fails the `WithScheduledFlow` call, not
  silently at 3 a.m.

**Time zones.** Occurrences are computed as wall-clock times in the schedule's `TimeZone` (default
UTC) and fired at the corresponding UTC instant. A wall time skipped by spring-forward fires at the
**gap's end** — the transition instant (a 02:30 schedule in a 02:00→03:00 jump fires when the clock
reads 03:00); several scheduled minutes inside one gap collapse onto that single fire. A wall time
repeated by fall-back fires on the first (earlier-offset) pass only. Zone rules are captured when
the loop starts, so an OS time-zone database update takes effect after a process restart.

**Give every replica the same time-zone data, or schedule in UTC where a second run would do harm.** An
occurrence is identified by its UTC instant, and each replica works that out from the rules on its own host.
Two versions of the rules side by side (a base image that is still being rolled out after a country has changed
its clocks, or Windows next to Linux hosts) can make two instants of one 06:00. The flow then runs twice, under
two ids, at every occurrence until the replicas agree again.

Sparse-but-valid combinations resolve however far out the next occurrence is (`0 0 29 2 */7` — Feb
29 on a Sunday — waits decades between fires): satisfiability is proven over a full 400-year
Gregorian cycle, so only genuinely impossible dates ("Feb 30") are rejected.

## Semantics worth knowing

- **Timers are anchored at first execution.** `DelayAsync("w", 3 days)` reached at T sleeps
  until T+3d — a crash at T+1d resumes a 2-day sleep. `DelayUntilAsync` checkpoints its instant,
  so editing the code mid-run cannot double- or under-sleep an in-flight run.
- **Schedules are at-most-once.** Occurrences that pass while *no* replica is up are skipped on
  restart, by design. A warning at the start names the latest of them, if it is within `StartupRedriveWindow` and the flow
  store is not the in-memory one, which cannot tell. If the
  work is still wanted, start the flow by hand, with the input for that time and an id of your own. (`StartAsync` refuses ids
  that begin with `sched:`: a caller who may choose an id could take an occurrence's otherwise.) A late timer fire (seconds) still starts its
  own occurrence, and an occurrence that falls due while an earlier start is still running (a broker
  outage can hold one for minutes) starts right after it; a loop so late that several occurrences are
  due (a paused VM, a clock jump) starts only the latest. An occurrence the loop reached but could not
  publish is re-driven in process (see above); a published start whose job was then lost in transit is
  found by the startup probe.
- **An occurrence is never started later than `StateExpiry` after it was due.** The ledger is all that
  tells one replica that another has run it, and a finished run's ledger lives that long (14 days by
  default). A replica that gets to an occurrence later than that — a host suspended for three weeks
  under a monthly schedule, a broker outage as long — cannot tell any more, so the occurrence counts as
  missed instead of running a second time. A warning names it; start the flow by hand if it did
  not run. Keep `StateExpiry` longer than any outage a schedule should survive.
- **A system clock that is set back does not silence a schedule.** The loop notices a step of more
  than a minute at its next wake-up (within the hour), logs a warning, and continues on the new time.
  An occurrence that already ran keeps its id, so it does not run twice.
- **Renaming a schedule** changes the ids future occurrences dedup on; in-flight runs are
  unaffected.
- **Suspended-timer wake-ups are broker messages.** Their loss modes are the transport's loss
  modes; on the in-memory transport, delayed jobs deliberately die with the process (logged), whatever the
  flow store is, and an operator `ResumeAsync(flowId)` revives a stranded run.
- **Everything here is testable in milliseconds** — production-sized sleeps, schedules, and
  retry backoffs run on the virtual clock. See [Testing AsyncResponse applications](testing.md).
