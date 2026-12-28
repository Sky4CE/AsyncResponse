<h1 align="center">AsyncResponse</h1>

<p align="center">
  <img src="icon.png" alt="AsyncResponse Icon" width="128" />
</p>

<p align="center"><b>
Turn correlated messages into ordinary .NET <code>await</code>s — with progress handling,
subscribe-before-send safety, and optional crash recovery and checkpointed flows.
</b></p>

<p align="center">
  <a href="https://github.com/Sky4CE/AsyncResponse/actions/workflows/ci.yml"><img src="https://github.com/Sky4CE/AsyncResponse/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://sky4ce.github.io/AsyncResponse/coverage/"><img src="https://img.shields.io/endpoint?url=https%3A%2F%2Fsky4ce.github.io%2FAsyncResponse%2Fcoverage%2Fbadge-line.json" alt="Line coverage"></a>
  <a href="https://sky4ce.github.io/AsyncResponse/coverage/"><img src="https://img.shields.io/endpoint?url=https%3A%2F%2Fsky4ce.github.io%2FAsyncResponse%2Fcoverage%2Fbadge-branch.json" alt="Branch coverage"></a>
  <a href="https://www.nuget.org/packages/AsyncResponse.Core"><img src="https://img.shields.io/nuget/v/AsyncResponse.Core.svg" alt="NuGet"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
</p>

```csharp
OrderResult result = await asyncResponse
    .For<OrderResult>()                                       // correlation id generated for you
    .Until(r => r.Status != OrderStatus.Processing)           // consume progress messages
    .WaitAsync(context =>                                     // looks sync, is fully async
        paymentGateway.StartAsync(orderId, context.CorrelationId)); // sent only AFTER subscribing
```

AsyncResponse is the correlation and recovery layer between your application and asynchronous
infrastructure. It does not replace your broker, webhook, or worker system; it removes the waiter
registry, polling loop, timeout plumbing, and recovery routing that applications otherwise build
around them.

---

## Why teams choose AsyncResponse

- **The API closes the response race.** `For<T>()` requires a trigger and runs it only after the
  waiter is registered. `For<T>(correlationId)` attaches to work started elsewhere and forbids a
  trigger. The compiler keeps those two cases separate.
- **Progress is part of the wait.** `Until(...)` consumes intermediate messages and completes on
  the terminal payload without another queue or state machine.
- **Late responses are domain-aware.** When a waiter disappeared during a restart,
  `OnRecovery()` routes the payload — materialized as the registered payload type, never raw
  broker JSON — to a resume or failure callback, or keeps the registration armed for a non-terminal
  checkpoint, instead of blindly treating every response as success.
- **Infrastructure is replaceable.** Choose one response channel, one worker transport, and one
  flow-state store independently. Move any axis from in-memory to Redis, NATS, a database, Kafka,
  RabbitMQ, or a cloud service through DI while application and flow code stay the same.
- **Multi-step work can stay plain C#.** Durable flows checkpoint named steps, re-attach
  in-flight waits, and preserve terminal payloads received during a restart—without
  replay-determinism rules or a generated workflow DSL.
- **Time is a first-class citizen.** Flows sleep durably for minutes or months
  (`flow.DelayAsync`), worker jobs can be scheduled with native broker delays, and flows start on
  replica-safe cron schedules with at most one run per occurrence — then all of it runs instantly in
  tests on the `AsyncResponse.Testing` virtual clock.
- **Duplicate work is fenced across replicas.** Built-in flow stores combine atomic idempotent
  start, optimistic revisions, and renewable execution leases, so duplicate worker deliveries do
  not run the same flow concurrently.
- **It is built to be operated.** OpenTelemetry-compatible traces and metrics, health checks for stuck
  flows and for subscribers that no longer receive, recovery scans, bounded early-ACK queues, dead-letter
  support, and callback authorization are first-class features.
- **The local hot path is small.** The checked-in BenchmarkDotNet suite measures the complete
  subscribe → publish → complete cycle, while the stress harness checks isolation, cleanup,
  fan-out, timeouts, context propagation, transport dispatch, and durable flows.
- **Trim- and Native AOT-compatible.** Every package builds warning-free with
  `IsAotCompatible=true`: internal serialization is source-generated, payload types plug in
  through one startup registration, and CI publishes and runs a fully trimmed Native AOT sample.
  See [docs/aot.md](docs/aot.md).

## Pick the smallest setup that fits

Channel, transport, and flow-state storage are independent choices, and every app selects one of
each:

| You need | Response channel | Worker transport | Durable-flow store |
|---|---|---|---|
| Local development, tests, or one process | In-memory | In-memory | In-memory |
| Waiter recovery across restarts | Redis, NATS, PostgreSQL, SQL Server, or MongoDB | Any | In-memory, unless flow ledgers must also survive |
| Jobs on an existing broker or cloud queue | Any for one process; for several replicas Redis, NATS, PostgreSQL, SQL Server, or MongoDB | Redis, RabbitMQ, Azure Service Bus, Google Pub/Sub, SQS, Kafka, NATS, PostgreSQL, SQL Server, or MongoDB | In-memory or a provider-backed store |
| Checkpointed multi-step orchestration | Prefer a durable channel | Any but in-memory | SQL Server, PostgreSQL, MySQL, SQLite, Oracle, MongoDB, Cosmos DB, DynamoDB, EF Core, or custom |

Use in-memory for the shortest path. Add a durable channel when waiter recovery state must outlive
the process, or when more than one process reads the responses: an in-memory channel knows only the
waits of its own process, and a response that another replica takes is lost. Choose a provider-backed
flow store **and** a broker or database transport when flows must outlive the process: the store keeps
the ledgers, and the transport keeps the jobs that wake the runs. With the in-memory transport, every run
in flight at a deploy stands still afterwards until `ResumeAsync(flowId)`. Selecting a store completes
registration; no ledger or flow execution is created until the application calls `IDurableFlows`.

## Install and run

```bash
dotnet add package AsyncResponse.Core

# Add exactly one channel when in-memory is not enough:
dotnet add package AsyncResponse.Channels.Redis

# Add exactly one transport when jobs use a broker or queue:
dotnet add package AsyncResponse.Transports.RabbitMQ

# Add exactly one provider-backed flow store, next to one of the transports above, when flows must survive restarts:
dotnet add package AsyncResponse.DurableFlows.PostgreSQL

# In test projects: the deterministic engine harness + virtual clock:
dotnet add package AsyncResponse.Testing
```

Packages target .NET 8 and .NET 10. `AsyncResponse.Abstractions` contains contracts only and is the
package to reference from class libraries that define payloads or flows.
The [provider examples](docs/provider-examples.md) page lists the exact package and a copy/paste
registration for every channel, transport, and flow store.

The complete process-local setup selects all three components in one chain:

```csharp
using AsyncResponse;

var builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport(options =>
    {
        options.QueueCapacity = 1_024; // publishers wait asynchronously when full
        options.WorkerCount = 1;       // raise for independent jobs that may run concurrently
    })
    .WithInMemoryDurableFlows();
```

`AddAsyncResponse()` deliberately selects no channel, transport, or durable-flow store. Startup
validation fails fast if the application omits any one of them, so incomplete wiring cannot silently
strand waiters, worker jobs, or flow state. `.WithInMemoryDurableFlows()` is the zero-infrastructure
choice when durable flows are unused or process-local state is intentional. The values above are the
in-memory transport defaults; the bounded queue keeps a local load spike from becoming an unbounded
allocation spike. For production combinations, jump to
[Pick your channel, transport, and flow store](#pick-your-channel-transport-and-flow-store)
and [Production setup](#production-setup).

## The problem it solves

You call a remote system (another service, an Airflow DAG, a payment gateway, a long-running job)
and the answer comes back **later, on a different channel** — a broker topic, a webhook, a callback
queue. Correlating that answer back to the code that asked for it usually means hand-rolled
`TaskCompletionSource` registries, polling loops, or callback spaghetti.

And then the hard part: **your service redeploys while it's waiting.** The in-memory waiter is gone.
The response arrives anyway. Drop it and the flow hangs "in progress" forever; blindly resume it and
you just resumed the **happy path on a failed response**.

AsyncResponse makes the simple case process-local and adds infrastructure only when the required
durability or transport semantics demand it.

## How it works

![AsyncResponse subscribes before triggering remote work, handles progress and terminal messages, and safely routes late responses after a redeploy.](docs/images/how-it-works.svg)

Three layers, one decision each, made exactly where its deciding fact is knowable:

| Layer | Knowable fact | Decision |
|---|---|---|
| **Ingress** (`IAsyncResponseIngress`) | "Does the message parse?" | Parses → deliver as payload, untyped and uninterpreted. Doesn't parse → report as exception. Unusable correlation id → acknowledge without dispatch, log, and count. Over the size budget → the same, and report it to the waiter. |
| **Response channel** (`SetResponse`/`SetException`) | "Did any subscriber receive it?" | Delivered → the active waiter's `Until` and flow code interpret it. Nobody listening → hand to the dispatcher. |
| **Lost-subscriber dispatcher** | "What should this late response do to the flow?" | `OnRecovery()` Resume → resume callback. Fail (or unclassifiable) → failure callback. KeepWaiting (non-terminal checkpoint) → nothing fires; the registration stays armed for the terminal response. Callbacks receive the materialized payload. |

A failed payload is **still a valid response** for an active waiter — your `Until` predicate and
flow code want to see it (persist details, decide to retry, throw a rich domain error).
Recovery classification is consulted only when nobody is listening — which is exactly when
somebody has to make the call. Full model: [docs/recovery.md](docs/recovery.md).

### Guarantees and boundaries

- For a generated correlation id, the waiter and its recovery state exist before the trigger runs.
- One terminal outcome wins a waiter; timeout, disposal, trigger failure, and completion all clean
  up the registration.
- Completion predicates for one waiter never run concurrently. Internal overload is backpressured through
  bounded in-process queues instead of growing an unbounded delegate or job backlog.
- PostgreSQL, SQL Server, and MongoDB treat notifications and change streams as wake hints:
  retained messages use forward keyset paging across bounded passes, with periodic reconciliation
  for late commits, so one full progress batch cannot permanently hide a terminal response. Subscriber heartbeats are batched by channel instance and
  interval instead of scheduling one timer and write per waiter.
- A durable channel persists waiter recovery metadata. It does **not** make every response path
  exactly-once: Redis pub/sub is at-most-once, while broker and queue transports can redeliver.
- Handlers, worker jobs, recovery callbacks (at-least-once), durable-flow steps, and outbound
  triggers should therefore be idempotent.
  Provider-specific ACK, retry, ordering, and dead-letter behavior is documented in
  [transport semantics](docs/transport-semantics.md).

## Durable flows

Compose those waits into whole processes. A **durable flow** is a multi-step orchestration written
as plain sequential C#. The library checkpoints named step results and pending waits so completed
work can be skipped and an interrupted flow can continue after a crash or redeploy:

```csharp
// What the remote job replies with. Every type a flow awaits overrides OnRecovery(): it says what
// a late response does to the flow when the process that was waiting for it is gone.
public sealed class MigrationResult : IAsyncResponsePayload
{
    public MigrationStatus Status { get; set; }
    public string? Message { get; set; }

    public RecoveryAction OnRecovery() => Status switch
    {
        MigrationStatus.Running => RecoveryAction.KeepWaiting,     // progress: keep waiting
        MigrationStatus.Failed => RecoveryAction.Fail,             // never resume a failure
        _ => RecoveryAction.Resume
    };
}

public sealed class TenantProvisioningFlow(
    IWorkspaceService _workspaces,
    IMigrationService _migrations,
    INotifier _notifier)
    : IDurableFlow<ProvisioningInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, ProvisioningInput input)
    {
        var ws = await flow.StepAsync("create-workspace",          // local step: result is
            () => _workspaces.CreateAsync(input.TenantId));        // checkpointed after success

        var migration = await flow.AwaitStepAsync<MigrationResult>("run-migration",
            trigger: cid => _migrations.StartAsync(input.TenantId, cid),   // remote step: durably
            until: r => r.Status != MigrationStatus.Running);              // awaited, progress-aware

        if (migration.Status == MigrationStatus.Failed)
            throw new DurableFlowFailedException(migration.Message!);      // terminal, no retry

        await flow.DelayAsync("settle", TimeSpan.FromDays(1));             // durable timer: crashes
                                                                           // resume the remainder, never
                                                                           // restart it

        await flow.StepAsync("notify", () => _notifier.SendAsync(input.TenantId));
    }
}

// Durable flows are explicit: register the flow and exactly one atomic state store.
var sqlServerConnectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithSqlServerChannel(options =>
        options.ConnectionString = sqlServerConnectionString)
    .WithSqlServerTransport(options =>
        options.ConnectionString = sqlServerConnectionString)
    .WithSqlServerDurableFlows(options =>
        options.ConnectionString = sqlServerConnectionString)
    .WithDurableFlow<TenantProvisioningFlow, ProvisioningInput>() // registers the flow (AOT-safe)
    // Optional: start a flow on a schedule — replica-safe, at most one run per occurrence, no
    // leader election. An occurrence that falls due while no replica is up is skipped.
    .WithScheduledFlow<TenantProvisioningFlow, ProvisioningInput>(
        "nightly-reprovision", "0 6 * * *", occurrence => new ProvisioningInput(TenantId: 0));

// Start a run from any service that injects IDurableFlows:
var flowId = await flows.StartAsync<TenantProvisioningFlow, ProvisioningInput>(new(tenantId));
```

- **Checkpointed resume** — completed steps are skipped, pending waits re-attach before retry
  rules run, and lost-subscriber recovery callbacks are wired automatically. A terminal payload
  received while the process is down is checkpointed directly into its pending step before the run
  resumes; it is not discarded and then waited for again.
- **Replica-safe execution** — a caller-supplied flow id is created atomically, every checkpoint is
  compare-and-swap protected, and one renewable lease owns execution. A duplicate delivery is
  acknowledged without running once the store shows the lease is live; an expired lease lets
  another replica take over. Retrying
  `StartAsync` is idempotent only for the same flow and input; conflicting id reuse fails fast.
- **Durable timers and cron schedules** — `await flow.DelayAsync("payment-window",
  TimeSpan.FromDays(3))` sleeps as a checkpoint (crashes resume the remainder); on transports
  with native delayed delivery, a sleep longer than `TimerInProcessThreshold` (10 s) suspends the
  run entirely — no worker, lease, or memory while it sleeps. `WithScheduledFlow<TFlow, TInput>("nightly", "0 6 * * *", …)` starts flows on
  cron with at most one run per occurrence across replicas and no leader election. See
  [docs/timers-and-scheduling.md](docs/timers-and-scheduling.md).
- **Edit flows like code** — insert, reorder, or branch steps with ordinary C#; in-flight runs
  pick up compatible changes on resume. Stable step keys preserve existing checkpoints; changing
  a key intentionally creates a new step.
- **Storage is explicit** — `AddAsyncResponse()` never hides flow ledgers in the channel cache.
  Complete every registration with `.WithInMemoryDurableFlows()` for one process, an
  `AsyncResponse.DurableFlows.*` provider such as `.WithSqlServerDurableFlows(...)`, or
  `.WithDurableFlows<MyFlowStateStore>()` for an application-owned implementation.
- **Tested like the rest of the library** — a crash-at-every-checkpoint unit matrix, end-to-end
  integration runs against every durable channel, and a concurrent-flow stress scenario in CI —
  and no release is published unless CI passed for the tagged commit.
- **And testable by *your* tests** — the `AsyncResponse.Testing` package runs the complete
  engine in-process on a virtual clock: script replies to awaited steps, skip a three-day timer
  in milliseconds, inject a crash at any checkpoint, and simulate a restart with real
  lost-subscriber recovery — no brokers, no sleeps, no instrumentation in your flow classes. See
  [docs/testing.md](docs/testing.md).

```csharp
await using var harness = await FlowTestHarness.StartAsync(o =>
{
    o.ConfigureServices = s => s.AddFakeProvisioningServices();   // your flow's dependencies
    o.ConfigureAsyncResponse = b => b.WithDurableFlow<TenantProvisioningFlow, ProvisioningInput>();
});

harness.CrashAfterStep("create-workspace");            // die between checkpoint and next step
var run = await harness.StartFlowAsync<TenantProvisioningFlow, ProvisioningInput>(new(7));
await harness.AdvanceAsync(TimeSpan.FromSeconds(5));   // redelivery backoff elapses virtually

await run.WaitForAwaitingStepAsync("run-migration");   // durably parked; reply as the remote system
await run.ReplyAsync(new MigrationResult { Status = MigrationStatus.Completed });

await run.WaitForTimerStepAsync("settle");             // the one-day timer parks the run…
await harness.AdvanceAsync(TimeSpan.FromDays(1));      // …and virtual time skips it

Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
Assert.Equal(1, run.StepExecutions("create-workspace")); // crash cost a delivery, not a side effect
```

> [!IMPORTANT]
> Durable flows provide **checkpointed, at-least-once execution**, not distributed exactly-once
> side effects. A crash after an external side effect but before its checkpoint can repeat that
> side effect, so step operations and triggers must be idempotent
> ([the key to use](docs/durable-flows.md#the-rules-there-are-only-three)). Built-in state-store packages
> prevent concurrent execution with atomic creation, optimistic revisions, and renewable leases;
> those fences cannot make an external API call and the following state write one transaction.

Common flow-engine settings live beside the selected store's settings in the same callback:

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows(options =>
    {
        options.StateExpiry = TimeSpan.FromDays(14);
        options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1);
        options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(20);
        options.ProgressPersistenceInterval = TimeSpan.FromSeconds(1);
    });
```

Rapid `ReportProgressAsync` calls are coalesced until the next checkpoint or terminal outcome to avoid
rewriting the whole flow ledger for every progress tick; set
`ProgressPersistenceInterval = TimeSpan.Zero` when every report must be written immediately.

There is one atomic `IFlowStateStore` contract for every store: insert-if-absent start,
revision-checked checkpoints, current (non-stale) reads, and acquire/renew/release/observe
execution leases. Custom stores do not get
an unsafe local-lock fallback. This keeps the correctness model identical from development through
multi-replica production; only the explicit in-memory store is process-local.

The full guide — rules, failure modes, compensation, testing your flows, and app-owned state
stores — is [docs/durable-flows.md](docs/durable-flows.md).

**Durable-flow state stores** — exactly one required; use the in-memory store from
`AsyncResponse.Core` or a provider package for restart-safe ledgers:

| Store package | Registration |
|---|---|
| SQL Server | `.WithSqlServerDurableFlows(...)` |
| PostgreSQL | `.WithPostgreSqlDurableFlows(...)` |
| MySQL / MariaDB | `.WithMySqlDurableFlows(...)` |
| SQLite | `.WithSqliteDurableFlows(...)` |
| Oracle | `.WithOracleDurableFlows(...)` |
| MongoDB | `.WithMongoDbDurableFlows(...)` |
| Azure Cosmos DB | `.WithCosmosDurableFlows(...)` |
| DynamoDB | `.WithDynamoDbDurableFlows(...)` |
| Entity Framework Core (any relational provider) | `.WithEFCoreDurableFlows<TDbContext>(...)` |

See [durable-flow state stores](docs/durable-flow-state-stores.md) for a copy/paste registration for
every store, plus schema ownership, fail-fast provisioning rules, and the atomic custom-store
contract.

## Pick your channel, transport, and flow store

A **channel** delivers responses to waiters and persists recovery state. A **transport** moves
worker jobs and inbound responses through a broker. A **flow store** owns checkpoint ledgers and
execution leases. They are independent axes — combine any one of each, within two limits: more than one
replica needs a channel that is not in memory, and flows that must outlive the process need a broker or
database transport next to their store.

**Channels** (`AsyncResponse.Channels.*`) — exactly one required:

| Channel | Delivery | Recovery durability |
|---|---|---|
| In-memory (in `Core`) | in-process, for one process only | process lifetime |
| Redis | pub/sub push, zero polling | TTL'd Redis keys |
| NATS | core request/reply — "no responders" is a positive lost-waiter signal (pinned per request, whatever the connection's `RequestReplyMode`) | JetStream Key-Value |
| PostgreSQL | `LISTEN/NOTIFY` wake + keyset-paged table scan—notifications carry only ids, so response size is not constrained by `NOTIFY` | row per waiter registration, database-clock TTLs |
| SQL Server | adaptive keyset-paged sweep (tight while waiters exist, backed off while idle); same-process deliveries skip the sweep entirely | row per waiter registration, database-clock TTLs |
| MongoDB | change-stream wake + keyset-paged collection scan—requires a replica set (single-node is enough); degrades to polling on standalone servers | document per waiter registration, native TTL indexes |

**Transports** (`AsyncResponse.Transports.*`) — exactly one required:

| Transport | Broker mechanics |
|---|---|
| In-memory (in `Core`) | bounded in-process queue whose jobs end with the process; configurable capacity and worker concurrency |
| Redis | Redis Streams consumer groups, idempotent worker publish (a retried `XADD` cannot enqueue a job twice), pending-entry retry, poison-entry discard, dead-lettering |
| RabbitMQ | publisher confirms + mandatory routing, dead-letter exchange |
| Azure Service Bus | peek-lock ACKs; reuses your own `ServiceBusClient` (e.g. Azure Identity) if registered |
| Google Pub/Sub | streaming pull; redelivery bounds via the subscription's DeadLetterPolicy and RetryPolicy |
| AWS SQS | long-poll `ReceiveMessage` (up to 10/batch, never more than can start at once), visibility-timeout redelivery, native dead-letter via redrive policies (provisionable with `CreateQueues`), opt-in FIFO ordering per correlation id; reuses your own `IAmazonSQS` if registered |
| Kafka | classic consumer groups, manual offset management, in-process bounded retry, `{topic}.deadletter` topics; a handler that outlives `DetachHandlerAfter` runs detached with its partition paused, so long flow steps never overrun `max.poll.interval.ms`; also covers Redpanda / Amazon MSK / WarpStream / Aiven / Confluent Cloud |
| NATS | JetStream explicit ACKs, NAK-with-delay redelivery, dead-lettering |
| PostgreSQL | queue table claimed with `FOR UPDATE SKIP LOCKED`, idempotent publish, dead-lettering |
| SQL Server | queue table claimed with `UPDLOCK, ROWLOCK, READPAST` (the `SKIP LOCKED` equivalent), idempotent publish, dead-lettering |
| MongoDB | queue collection claimed atomically with `findOneAndUpdate` (server-clock leases, `lock_id` fences), idempotent publish, dead-lettering; change-stream wake on replica sets |

Every broker and database transport ships hosted subscribers for worker jobs and response
ingress with two ACK modes: the default acknowledges only after your handler completes; opt-in
**early ACK** trades that guarantee for throughput, with an explicitly bounded in-process queue, a
drain budget validated against host shutdown, and post-ACK failures surfaced through
`OnBackgroundFailure`. Per-transport semantics: [transport semantics](docs/transport-semantics.md).
Copy/paste registration for every channel and transport: [provider examples](docs/provider-examples.md).

**Redis-compatible servers.** The Redis channel and transport speak RESP through
`StackExchange.Redis`, so they run unchanged on Redis-compatible servers. **Valkey** is validated
as both channel and transport on every CI run; **Dragonfly** is validated as both against a live
server; **Garnet** has no stream commands, so it works as a channel only. Managed offerings
(Amazon ElastiCache / MemoryDB, Azure Managed Redis) are covered the same way. Details in
[configuration](docs/configuration.md#redis-compatible-servers).

## Production setup

The registration shape is always the same: engine + one channel + one transport + one flow store.
The examples below show complete, representative combinations. The
[provider examples](docs/provider-examples.md) page has one registration for every provider; the
[configuration guide](docs/configuration.md) covers every option and default. Before you go live, go
through the [checklist](docs/before-production.md).

### Durable recovery — Redis channel

```csharp
using AsyncResponse;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<IConnectionMultiplexer>(
    _ => ConnectionMultiplexer.Connect("localhost:6379"));

builder.Services.AddAsyncResponse()
    .WithRedisChannel()                    // Redis response channel + Redis recovery store
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();           // required zero-infrastructure flow-store choice

builder.Services.AddHealthChecks()
    .AddAsyncResponseRecoveryCheck();      // optional: reports stuck flows; map it with app.MapHealthChecks("/readyz")
```

Run Redis with `maxmemory-policy noeviction`. Under any other policy a full Redis deletes recovery
registrations to make room.

Every bundled channel also registers `IRecoverableAsyncResponseBuilder`, which adds the
`OnLostSubscriber*` callback methods; a durable channel is what makes that recovery survive a
redeploy, since the in-memory channel's registrations die with the process. Keep injecting plain
`IAsyncResponseBuilder` for ordinary waits — the recovery API doesn't exist on it, so code that
doesn't opt in can't misuse it at compile time. See [docs/recovery.md](docs/recovery.md).

### Broker transport — Azure Service Bus

Transports pair with any durable channel; here Redis holds waiters/recovery while Service Bus queues move
worker jobs and inbound responses. This reuses the Redis connection registration from the previous
example.

```csharp
var serviceBusConnectionString = builder.Configuration.GetConnectionString("AzureServiceBus")
    ?? throw new InvalidOperationException("ConnectionStrings:AzureServiceBus is required.");

builder.Services.AddAsyncResponse()
    .WithRedisChannel()
    .WithAzureServiceBusTransport(options =>
    {
        options.ConnectionString = serviceBusConnectionString;
        options.WorkerQueue = "orders-worker";
        options.ResponseQueue = "orders-response";
        options.CorrelationIdProperty = "correlationId";
    })
    .WithInMemoryDurableFlows();
```

Need more throughput? Raise `options.WorkerSubscriber.MaxConcurrency` first: a job then still stays in its
queue until it has run. Early ACK,
`options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 4, backgroundQueueCapacity: 256)`,
completes a message as soon as the process has it in memory. A process that dies then loses every job that
it has accepted and not finished, plain jobs as well as the wake-ups of flows, and a job that fails is only
reported, through `OnBackgroundFailure`. So keep it for work that may be lost. With durable flows the
start also asks for `DurableFlowOptions.AllowEarlyAckWorkerSubscriber = true` (see
[docs/transport-semantics.md](docs/transport-semantics.md)).

### Broker transport — Kafka

One package covers Apache Kafka, Redpanda, Amazon MSK, WarpStream, Aiven, and Confluent Cloud.
Kafka is a transport only, so this example reuses the durable Redis channel registration above.

```csharp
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
```

The correlation id is the message key, so one flow's jobs stay ordered within a partition, and a
slow or retrying message delays its partition. The partition count is the most jobs all replicas
together run at once; a single replica runs jobs shorter than `DetachHandlerAfter` (1 s) one at a
time, however many partitions it has. After the configured attempts, the message moves to the
dead-letter topic and its offset is committed so the partition can continue.

### Everything on PostgreSQL

Use this when PostgreSQL is already your durable infrastructure and you do not want a separate
broker for response recovery or worker dispatch.

```csharp
using Npgsql;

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
```

The channel, transport, and flow store share one connection pool but use separate tables.
`LISTEN/NOTIFY` wakes response readers, while workers claim queue rows with
`FOR UPDATE SKIP LOCKED`. Schema details and connection-pool tuning are in
[docs/postgresql.md](docs/postgresql.md).

### Everything on SQL Server

The SQL Server providers keep durable waits, worker messages, and flow ledgers in one existing
database.

```csharp
var connectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithSqlServerChannel(options =>
        options.ConnectionString = connectionString)
    .WithSqlServerTransport(options =>
        options.ConnectionString = connectionString)
    .WithSqlServerDurableFlows(options =>
        options.ConnectionString = connectionString);
```

SQL Server has no `LISTEN/NOTIFY`, so its channel polls adaptively and skips the sweep for
same-process delivery. Workers claim rows with `UPDLOCK`, `ROWLOCK`, and `READPAST`. The packages
create their schema and tables, but the database must already exist. Details:
[docs/sqlserver.md](docs/sqlserver.md).

### AWS-native stack — SQS transport + durable channel

SQS carries worker jobs and response ingress; Redis on ElastiCache/MemoryDB or PostgreSQL on
RDS/Aurora owns waiter recovery. The Redis connection is registered as in the first example.

```csharp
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
```

SQS owns visibility-timeout redelivery and redrive-policy dead letters. Name both queues with a
`.fifo` suffix to keep each correlation id ordered as one message group — but every job without a
correlation id, durable-flow jobs among them, then shares one group that SQS delivers strictly one
at a time, so prefer standard queues when durable flows run on SQS. A registered `IAmazonSQS`
is reused automatically; otherwise the AWS SDK credential and region chain is used.

### More deployment combinations

| Existing infrastructure | Typical registration | Important behavior |
|---|---|---|
| Kafka / Redpanda / MSK / Confluent | durable channel + `.WithKafkaTransport(...)` + one flow store | Correlation id is the partition key. The partition count bounds how many jobs all replicas run at once; one replica runs jobs shorter than `DetachHandlerAfter` (1 s) one at a time. A longer handler is detached from the poll thread, and it and its retries then delay only their own partition. |
| PostgreSQL | `.WithPostgreSqlChannel()` + `.WithPostgreSqlTransport(...)` + `.WithPostgreSqlDurableFlows(...)` | `LISTEN/NOTIFY` wakes response readers; workers claim queue rows with `FOR UPDATE SKIP LOCKED`. |
| SQL Server | `.WithSqlServerChannel(...)` + `.WithSqlServerTransport(...)` + `.WithSqlServerDurableFlows(...)` | Adaptive response polling; workers claim rows with `UPDLOCK, ROWLOCK, READPAST`. |
| AWS | Redis/PostgreSQL channel + `.WithSqsTransport(...)` + `.WithDynamoDbDurableFlows(...)` | Native visibility-timeout redelivery and redrive-policy dead letters; FIFO queues order by correlation id (uncorrelated jobs, durable-flow jobs among them, share one serial group). |
| NATS | `.WithNatsChannel(...)` + `.WithNatsTransport(...)` + one flow store | Core request/reply for responses and JetStream explicit ACKs for worker jobs. |

See [configuration](docs/configuration.md) for every option,
[PostgreSQL and SQL Server](docs/postgresql-and-sqlserver.md) for the database packages,
and [transport semantics](docs/transport-semantics.md) for ACK-mode and delivery trade-offs.

## Define a payload and await it

Every payload implements `IAsyncResponsePayload`, which also keeps scalars out of `For<T>()`. A
payload used with lost-subscriber recovery — which includes every type a durable flow awaits — must
override its `OnRecovery()` as well (see [recovery](docs/recovery.md)); a plain wait like this one
does not need it:

```csharp
public sealed class OrderResult : IAsyncResponsePayload
{
    public OrderStatus Status { get; set; }
    public string? Message { get; set; }
}

public async Task<OrderResult> PlaceOrderAsync(int orderId)
{
    return await _asyncResponse
        .For<OrderResult>()
        .WithTimeout(TimeSpan.FromMinutes(10))
        .Until(r => r.Status != OrderStatus.Processing)
        .WaitAsync(context => _remoteSystem.SubmitAsync(orderId, context.CorrelationId));
}
```

Rule of thumb: **never send the request yourself — pass the send as the trigger.** That is what
makes the subscribe-before-send guarantee hold. Use `For<T>(correlationId)` to *attach* to an
operation already started elsewhere; its `WaitAsync()` takes no trigger.

`IAsyncResponseWaiter<T>` is `IAsyncDisposable` — use `await using` if you hold a waiter directly.
`IAsyncResponsePublisher.SetResponse`/`SetException` accept an optional `CancellationToken`.

## Deliver responses, recover, enqueue workers

```csharp
// Feed raw broker/webhook JSON into the transport-neutral ingress (authenticate a webhook's caller first):
await ingress.HandleResponseMessageAsync(messageBodyJson, correlationIdFromHeaders);

// In-process publishers can call the publisher directly with typed payloads:
await publisher.SetResponse(new OrderResult { Status = OrderStatus.Completed }, correlationId);

// Fire-and-forget background work (ambient correlation id is captured and restored):
await _asyncResponse.EnqueueWorkerAsync<IOrderFlow>(flow => flow.ProcessOrderAsync(orderId));
```

Durable lost-subscriber callbacks, reply targets, ambient-context propagation, timeouts and
cancellation, and the watchdog are covered in the [docs](#documentation).

## Performance

- A representative .NET 10 short run on an Apple M4 Pro measured the complete in-memory round trip
  at **0.83 µs / 1.63 KB** through the fluent builder and **0.76 µs / 1.27 KB** through the lower-level
  subscriber API. That is library overhead only; broker, network, serialization, and store latency
  depend on the selected providers and environment.
- Hot paths are allocation-conscious by design: single-subscriber fast paths, cached
  `JsonEncodedText` envelope fields with a hand-rolled `Utf8JsonReader` converter, cached reflection
  invocation plans, and listener-gated traces and metrics. Every waiter still reads its own instance
  from a response, never one shared with another waiter.
- Per-waiter predicates are serialized without allocating on the uncontended synchronous path.
  Internal work queues are bounded, database wake signals are coalesced, and database-channel
  heartbeats are batched per process rather than scheduled per waiter.
- Redis and NATS push responses directly; PostgreSQL uses `LISTEN/NOTIFY`; MongoDB uses change
  streams when available; SQL Server uses an adaptive polling sweep. Database rows/documents remain
  the source of truth when wake signals are coalesced or missed, and each scan keyset-pages through
  every retained message instead of stopping at the first batch.
- Every wait has a timeout (defaulted when unset) and a single-winner terminal state, so abandoned
  waiters clean themselves up — no leaked registrations under load.

BenchmarkDotNet, a **22-scenario correctness stress harness**, and NBomber load tests run on GitHub on
code pushes to `main`; per-commit trends are published to the
[live benchmark dashboard](https://sky4ce.github.io/AsyncResponse/dev/bench/). Methodology:
[docs/operations.md](docs/operations.md).

## How it's tested

**91,000+ test executions per CI run** — 11,000+ unit cases, each on .NET 8 and .NET 10 and on Linux
(x64 and ARM64), Windows and macOS, and 3,300+ integration cases against real servers. The only skips
are declared ones: conformance facts about something a provider does not have
([listed with the reasons](docs/operations.md#behavioral-contracts)), two explicit opt-out switches
(`ASYNCRESPONSE_SKIP_AOT_GATE` for the Native AOT gate, `ASYNCRESPONSE_ITEST_SKIP_ORACLE_COSMOS` for
the Oracle/Cosmos shards), and one Cosmos DB test that depends on where it runs:
`LeaseChecks_OnTimesReadBackWithALocalKind_JudgeTheInstantNotTheTicks` needs a local time other than UTC,
so on a hosted runner it runs only in a job that sets `TZ`. The unit suite dogfoods the shipped
[`AsyncResponse.Testing`](docs/testing.md) harness: durable timers, cron schedules,
production-sized timeouts, crash-at-every-checkpoint matrices, and restart-recovery scenarios all
run on its virtual clock — multi-day sleeps and seven-day timeouts elapse in milliseconds, so the
suite runs in seconds, not hours, with no timing flakiness to chase.

A channel, a worker transport, and a durable-flow store are chosen independently, so "each provider
works" and "the combination works" are different claims. The suite makes both, and is structured
around that split: **one behavioral contract per axis**, run against every provider on it, plus **the
full cross product** for how the axes compose.

### The provider cross product

**6 channels × 11 transports × 10 durable-flow stores = 660 combinations**, each running three
scenarios — a durable flow end to end, a terminal domain failure, and a worker job with its
correlation id and ambient context restored — for **1,980 cases against real servers**. Each cell
builds a host exactly the way an application does,
`AddAsyncResponse().With…Channel().With…Transport().With…DurableFlows()`, and drives a real flow
through it.

Enumerating the product rather than sampling it is the point: a PostgreSQL channel with a Kafka
transport and an Oracle ledger is a combination nobody tests by hand, and exactly where two providers
stop composing. The cells are sharded across nine CI legs by container footprint.
`MatrixCompletenessTests` reflects over the shipped `With…Channel`, `With…Transport`, and
`With…DurableFlows` registrations, so a new provider package cannot ship without cross-product
coverage.

### Behavioral contracts, one per axis

Depth within an axis runs **per provider** rather than per combination, so adding a scenario costs N
runs instead of 660:

| Contract | Facts | Providers | Cases |
| --- | ---: | ---: | ---: |
| Channel conformance | 42 | 6 channels | 282 |
| Transport conformance | 29 | 11 transports | 319 |
| Durable-flow store contract | one composed contract | 10 stores | 10 |

The channel contract pins live delivery, `Until` predicates, timeouts, correlation-id isolation and
reuse, progress streams, mixed-type and polymorphic fan-out, straggler drops, crash-then-recovery
routing, answers that arrive while a predicate is still busy, recovery beside a second listener,
malformed bodies that are never quoted, and disposal semantics. The transport contract pins
exactly-once delivery of a successful job and its settlement in both ACK modes, the redelivery of a job
whose host is gone, ambient-context restoration, redelivery after a transient failure, poison-message
bounds, early-ACK execution, large payloads, concurrency, durability across a consumer outage,
idle-shutdown latency, and what the publisher's own transaction does to a job. For durable flows it pins
that a waiting flow does not hold up the queue and keeps its own job, that a sleeping run survives a
deploy and then awaits its child, and that one busy waiter does not delay the answers of others. The
store contract pins the atomic revision/lease protocol with one caller and with many at once, TTL
expiry, lease expiry and steal after a worker dies, large state, and rejection of a newer schema version;
every store that replicas can share also has to run a cron occurrence once for two of them.

Transports differ in *where* a guarantee comes from — a subscriber knob, a redrive policy, a
subscription `DeadLetterPolicy` — and in payload ceilings, so the suite sizes and gates each fact per
transport and asserts genuine absences (every transport is pinned for or against native delayed
delivery). The per-transport details are in [transport semantics](docs/transport-semantics.md).

### Real servers, and the shipped app

Everything above runs against real servers orchestrated by .NET Aspire: Redis, NATS, PostgreSQL,
SQL Server, MongoDB (single-node replica set), MySQL, Oracle, RabbitMQ, and Kafka containers, plus the
official Azure Service Bus and Google Pub/Sub emulators, the Cosmos DB emulator, and LocalStack for
AWS SQS and DynamoDB. A PostgreSQL primary with a streaming standby goes through a **real failover**
behind an address that moves, with three hosts at work. A separate app-driven suite exercises the
**shipped sample black-box over HTTP**, with a dedicated early-ACK app instance per transport, so the
packages are proven through a real host boundary as well as through in-process wiring.

### Beyond the providers

- Every CI run repeats a set of Redis channel and Redis Streams transport tests against **Valkey** and
  against Redis 6.2, the oldest supported version; Dragonfly is validated by running the real channel and
  transport against a live server. A [weekly run](docs/operations.md#the-weekly-ci-run) adds RabbitMQ 4,
  MariaDB, and the contracts on the packages' .NET 8 build.
- **The tests that drive the sample drive it as a native binary, too**: the sample publishes fully
  trimmed and the Aspire harness boots the native binary for the NATS and PostgreSQL pairs,
  proving the packages inside a real trimmed app against real brokers, not just under the
  analyzers. The vendor matrix in [docs/aot.md](docs/aot.md) says what is verified
  natively for each driver.
- **The packages' .NET 8 assemblies can meet the same servers**: with `ASYNCRESPONSE_ITEST_TFM=net8.0`
  the integration suite builds its hosts on .NET 8. RabbitMQ and MySQL can be replaced by another
  version or a compatible server ([docs/operations.md](docs/operations.md#other-frameworks-and-server-versions)).
- **Unit tests run on Linux (x64 and ARM64), Windows, and macOS** in CI; the wire-format tests pin
  byte-for-byte JSON compatibility between the source-generated serializer paths and the
  reflection-based output they replaced.
- A **stress harness** asserts correctness invariants under storm load (zero lost, crossed,
  duplicated, or leaked responses) in every CI run: a violation fails CI, and a release needs a green CI
  run. The benchmark and NBomber load-test workflows are separate, and a failure there stops no release;
  the load profiles include a destructive recovery scenario.
- Focused tests also cover option validation, ACK-mode dispatch, metric/span emission, callback
  authorization, unsupported-schema rejection, and recovery cleanup.
- **CodeQL** static analysis runs on pushes to `main`, on pull requests, and weekly against the
  shipped packages.

## When to use it — and when not

**Reach for AsyncResponse when**

- code needs the *answer* to a request that arrives asynchronously — job results, payment
  confirmations, ML/batch completions, DAG runs, provisioning callbacks, webhook round-trips;
- you maintain a hand-rolled `TaskCompletionSource` registry, polling loop, or
  timeout-and-reconcile job — the plumbing this library deletes;
- users watch the work happen — `Until(...)` streams progress through the same wait that
  delivers the result;
- waits must **survive redeploys**, and a late *failure* must never resume as a success;
- you're **orchestrating a multi-step process across async services** — plain sequential C# with
  checkpointed steps, re-attached waits, durable timers, cron starts, and human-in-the-loop
  approvals as awaited steps; no replay-determinism rules, workflow DSL, or engine cluster —
  [durable flows](docs/durable-flows.md), [timers & scheduling](docs/timers-and-scheduling.md);
- you want it **on infrastructure you already run**, swappable per axis through DI, and
  **provable in CI** on a virtual clock with [`AsyncResponse.Testing`](docs/testing.md).

**When something else fits better**

Pure fire-and-forget fan-out, where nobody ever awaits an outcome, is your message bus's job —
AsyncResponse coexists with it, and takes over the moment a consumer needs the result. If you want
a workflow *engine* to own the ledger — auto-derived compensation graphs, replayable audit
histories — Temporal or Durable Task provide that in exchange for replay rules, version patching,
and a cluster to run; durable flows with timers, cron, and explicit compensation cover most of that
ground without the ceremony.

## Documentation

The **[docs index](docs/README.md)** maps "I want to…" tasks to the right page.

| Page | Covers |
|---|---|
| [Configuration](docs/configuration.md) | Wiring and every engine, channel, transport, and flow-store option with defaults |
| [Provider examples](docs/provider-examples.md) | Copy/paste registration for every channel and transport |
| [Before production](docs/before-production.md) | Checklist: rules for every deployment, and for each transport, channel, and flow store |
| [Transport semantics](docs/transport-semantics.md) | Per-transport ACK modes, attempt counting, dead letters, early ACK, shutdown drain, lock renewal |
| [Recovery](docs/recovery.md) | Lost-subscriber recovery, `OnRecovery`, the watchdog and health check, schema versioning |
| [Durable flows](docs/durable-flows.md) | Steps, child flows, failure modes, compensation, ledger size, comparison with workflow engines |
| [Durable-flow state stores](docs/durable-flow-state-stores.md) | Every store's registration, the atomic contract, schema ownership, expiry |
| [Timers & scheduling](docs/timers-and-scheduling.md) | `flow.DelayAsync`, delayed worker jobs, cron-scheduled flows |
| [Testing](docs/testing.md) | Virtual clock, flow harness, crash injection, simulated restarts |
| [Observability](docs/observability.md) | Span names, metric instruments, tags, health checks, what to alert on |
| [Security & hardening](docs/security.md) | Callback authorization, stack-trace policy, correlation-id rules, type resolution |
| [Operations](docs/operations.md) | Best practices, building and testing, benchmarks and load tests |
| [Troubleshooting](docs/troubleshooting.md) | Symptom → cause → fix |
| [Dead letters](docs/dead-letters.md) | Where each transport keeps them, and how one goes back |
| [Trimming & Native AOT](docs/aot.md) | What a trimmed/AOT app registers, vendor matrix |
| [PostgreSQL and SQL Server](docs/postgresql-and-sqlserver.md) | How the database channels and transports work: polling, outages, failover, transactions |
| [PostgreSQL](docs/postgresql.md) · [SQL Server](docs/sqlserver.md) | Scripts, rights and settings of each |
| [Sample app](docs/sample.md) | The runnable Aspire testbed and curl walkthroughs |
| [Roadmap](docs/roadmap.md) | What shipped, next priorities, what was declined |

## License

[MIT](LICENSE) — © Vitalii Tiunisov
