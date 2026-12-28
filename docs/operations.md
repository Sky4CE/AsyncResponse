# Operations

[← Back to README](../README.md)

This page covers running AsyncResponse well in production and in development: the operational best
practices distilled from the rest of the docs, how to build and run the test suites, how to
benchmark and load-test the library (micro-benchmarks, the stress harness, and the NBomber
end-to-end profiles), and how a release gets to nuget.org.

- [Best practices](#best-practices)
- [Building and testing](#building-and-testing)
- [Benchmarking and load testing](#benchmarking-and-load-testing)
- [Releasing](#releasing)

## Best practices

1. **Always make the send the trigger** (the `WaitAsync` argument). Sending before subscribing is a
   race: a fast first response finds nobody listening and, on first registration, no recovery state
   either.
2. **Use reply targets for generic response topics.** If the remote system needs reply-to metadata, call
   `.WithReplyTarget()` and pass the `AsyncResponseRequestContext` into the trigger. Transport packages own
   how native destinations become reply targets. A **named** target (`.WithReplyTarget("partner")`) is an
   address and nothing more: the transport reads its own response queue (or topic, stream, subject). Two
   transports can read more: NATS a target whose subject the response stream captures, RabbitMQ one that you
   have bound to `ResponseQueue`, which you say in the target's `Queue`. Whatever arrives at another address
   is for a consumer of yours, which has to call
   `IAsyncResponseIngress.HandleResponseMessageAsync(message, correlationId)`, or the wait times out.
   Startup warns about each target that the transport does not read, also when a consumer of yours does.
3. **Decide recovery routing honestly.** Override `OnRecovery()` on **every** payload type you
   register lost-subscriber recovery callbacks for — every channel, the in-memory one included,
   fails fast at waiter creation without it. That includes success-only payloads
   (`=> RecoveryAction.Resume`) and progress-only checkpoints (`=> RecoveryAction.KeepWaiting`):
   `Fail` for states that must not resume, `KeepWaiting` for non-terminal checkpoints so they don't
   consume the registration before the terminal response. It is independent of your `Until`
   predicate, which owns live completion — "what does this result do to the flow?" versus "is the
   operation done?". See [recovery.md](recovery.md).
4. **Register both recovery callbacks** for any flow that must survive redeploys. A failed payload
   with no failure callback is logged and dropped — never resumed — but dropped is still a stuck
   flow.
5. **Make resume callbacks re-entrant.** A resume may re-trigger a flow whose step is still running
   remotely; resume should *re-attach* (subscribe to the same correlation id) rather than re-execute
   side effects. Persist enough state to tell the difference. A callback runs inside the delivery of the late
   response, which stays open for as long as the callback waits, so do not wait long there: enqueue a worker job
   or start a durable flow that does ([why](recovery.md#a-callback-that-waits)).
6. **Treat callback method names and the `KeyPrefix` as deployment contracts.** They are persisted;
   rename with a migration window. Ship a new flow class, or a new service that runs worker jobs, to every
   replica that reads the worker queue *before* anything starts it: in a deployment of its own, or with the
   start behind a flag. A replica that does not have it yet takes the job all the same, fails it, and can use up
   its delivery attempts. The job is then in the dead-letter queue, and a run that it was to start stays `Running`
   until you call `ResumeAsync(flowId)` or [put the job back](dead-letters.md). The same goes for a new payload type: ship it to every
   replica that reads the response queue before a flow awaits it. A replica without it hands a response that has
   lost its waiter back, and within minutes the message is in the dead-letter queue
   ([what then](recovery.md#when-this-process-cannot-read-the-response)).
7. **Set timeouts per flow.** The default (`DefaultTimeout = null` falls back to
   `RecoveryStateExpiry`, 7 days on the durable channels) is a backstop, not a recommendation; a
   payment flow should fail in minutes.
8. **Run the watchdog in one host for each durable store** (`Watchdog.Enabled`), or in all of identical replicas:
   each then scans and warns, a random time apart (`Watchdog.IntervalJitter`). Alert on its warnings or the
   `Degraded` health status — stale recovery state is the signal of flows whose waiter is gone and whose
   answer never came. A run whose wake-up was dead-lettered has none: see item 17.
9. **Mind channel wakeup semantics.** Redis pub/sub delivery is at-most-once to live subscribers, and
   PostgreSQL `NOTIFY` is only a wakeup signal; the durable response/recovery state is what makes
   the system safe across gaps. Keep `RecoveryStateExpiry` above your longest flow duration. Run Redis
   with `maxmemory-policy noeviction`, or it deletes that state (and the transport's streams) when memory
   is full, and let no other software subscribe to the response channels by name (see
   [recovery-state durability](recovery.md#recovery-state-durability)).
10. **Reuse client singletons.** Reuse your application's existing Redis `IConnectionMultiplexer`,
    NATS connection, or PostgreSQL `NpgsqlDataSource`; don't create a second pool for AsyncResponse,
    unless yours keeps session state ([`No Reset On Close`](postgresql.md#configuration-checklist)).
11. **Share correlation ids deliberately.** Live delivery and lost-subscriber recovery both fan out
    across multiple waiters on one correlation id; a normally completing waiter removes only its own
    recovery registration. While one waiter is live, the lost ones are not recovered: the response counts
    as delivered. That and the database channels' edge cases are in
    [recovery.md](recovery.md#shared-correlation-recovery).
12. **Measure hot paths in isolation before comparing profiles.** The sample's remote simulator
    deliberately waits before progress and terminal messages, so broad HTTP load-test latency mostly
    reflects sample workflow timing. Use the micro-benchmarks, stress harness, and NBomber
    `--scenario` filter to separate library overhead from demo behavior.
13. **Choose exactly one atomic flow store.** `AddAsyncResponse()` does not select one implicitly,
    and startup rejects a missing or duplicate choice. Every built-in `AsyncResponse.DurableFlows.*`
    store and every custom `IFlowStateStore` must provide atomic start, revision-checked
    checkpoints, and a renewable execution lease. Use `.WithInMemoryDurableFlows()` only when process-local state is
    intentional.
14. **Treat queue capacity as backpressure, not an error.** In-memory workers and internal
    per-correlation dispatch queues are bounded and publishers wait asynchronously when full. Size
    `InMemoryWorkerTransportOptions.QueueCapacity` for the burst you accept and raise `WorkerCount`
    only when jobs are safe to run concurrently. A hosted service whose `StartAsync` publishes more
    than that, and that is registered before `AddAsyncResponse()`, keeps the host from starting: the publish
    throws after 30 seconds. Jobs published from inside a running job never wait
    (the worker would be waiting on itself): they spill into a separate overflow bounded by
    `InJobOverflowCapacity` (4096), past which the publishing job fails and is redelivered — so
    make in-job publishes idempotent. Delayed jobs are bounded separately by `DelayedJobCapacity`.
15. **Keep durable-flow hosts time-synchronized.** Execution leases use absolute UTC expiry. Run
    NTP (or the platform equivalent), and keep `ExecutionLeaseDuration` comfortably above expected
    clock skew and renewal jitter so a fast replica cannot take over a healthy owner's lease early.
16. **On NATS, keep other listeners off the response subjects.** While a JetStream stream or an audit
    subscriber listens on `{SubjectPrefix}.response.>`, NATS cannot tell that a waiter is gone, and lost
    responses are redelivered instead of recovered. A stream keeps the host from starting, with an error
    that names it; of a subscriber a warning tells at the start (see
    [recovery-state durability](recovery.md#recovery-state-durability)).
17. **Watch the subscribers and the dead letters.** A replica whose broker refuses it goes on trying for as long
    as it lives, and looks like an idle one from outside. Add `AddAsyncResponseSubscriberCheck()` to the
    liveness endpoint, and alert on `asyncresponse.subscriber.connected` and
    `asyncresponse.transport.dead_lettered`: a dead-lettered wake-up is all that a run in flight had
    ([observability.md](observability.md#health-checks), and [how one goes back](dead-letters.md)).
18. **Let the process end by itself.** After SIGTERM the host gives its services `HostOptions.ShutdownTimeout`, and
    only then are the container and the channel disposed, which can take `DisposalDrainTimeout`: 30 seconds each
    by default. So give the orchestrator a grace period of both together and a few seconds more. Kubernetes allows
    30 seconds in all, a `preStop` hook included: set `terminationGracePeriodSeconds: 70`.

The [checklist](before-production.md) has these rules in one line each, and those of every transport, channel and store.

## Building and testing

```bash
dotnet build
dotnet test            # Microsoft.Testing.Platform (xUnit.net v3), selected by global.json
```

The unit suite runs on the shipped [`AsyncResponse.Testing`](testing.md) virtual clock, so
timer, cron, timeout, lease, and crash-recovery scenarios execute in milliseconds, with no real
sleeps to tune. The suites under `tests/AsyncResponse.Tests` whose
names start with `FlowTestHarness`, `DurableFlowTimer`, `ScheduledFlow`, and `TestingHarness`
double as reference examples for testing applications the same way.

What can still go wrong is a test that moves that clock before the code under test has set its timer: it
passes on a fast machine and turns CI red now and then.
[`tests/tools/slow-copy.sh`](../tests/tools/slow-copy.sh) makes a copy of your working tree in which threads
are late. Build it, and run the classes in question there a few times with `SLOW_CLOCK_PERCENT=30` (the head of
the script has the commands). A test that fails only there has to wait for the thing itself, the handler that
has begun or the timer that is set, and not for the first sign of progress.
`VirtualClockSteps.AdvanceToTimerAsync` does, and takes the number of timers where several waits end at one
moment.

Test projects are Microsoft.Testing.Platform applications, so you can also run one directly and
use MTP options — filtering and a TRX report:

```bash
dotnet run --project tests/AsyncResponse.Tests -f net10.0 -- \
    --filter-namespace AsyncResponse.Tests \
    --report-trx --results-directory ./TestResults
```

For coverage, use the script CI uses, not MTP's `--coverage`: that one counts no branches, and on
linux-x64 it damages the code it measures, which shows up as `InvalidProgramException` in unrelated
tests. `--help` lists the options, and the script's header the tool it needs:

```bash
./scripts/coverage.sh --unit-only      # without it, the integration suite runs too (Docker)
```

The integration tests in [`tests/AsyncResponse.IntegrationTests`](../tests/AsyncResponse.IntegrationTests)
exercise the library end-to-end, driving the **sample app itself** as the system under test (no
separate fixture app to keep in sync). They run at two levels:

- **In-process, no Docker** — `WebApplicationFactory` boots the sample on the fully in-memory channel
  and transport, covering the core request/response, attach, worker, and concurrency paths.
- **Aspire-orchestrated, Docker** — `Aspire.Hosting.Testing` boots an AppHost that starts the
  broker, emulator, and store containers a batch needs, plus sample-app SUTs for the default and
  early-ACK variants of each transport. The container inventory lives in the README's
  [How it's tested](../README.md#how-its-tested) section. They need a running Docker daemon (and
  pull images on first run); CI runs them in the `integration-tests` job.

```bash
dotnet run --project tests/AsyncResponse.IntegrationTests
```

### The native sample

The tests that drive the sample can drive the **Native AOT-published** one: every SUT whose whole driver
stack is AOT-capable (today the NATS and PostgreSQL pairs) switches from the JIT project to the
trimmed native binary, and the rest stay JIT (see [aot.md](aot.md#vendor-sdk-compatibility)). The
classes that drive one of these carry the trait `sut=native`. All others have nothing to do with the
binary, so CI's job for this, `integration-tests-aot`, leaves them out.

```bash
dotnet publish samples/AsyncResponse.Sample/AsyncResponse.Sample.csproj -c Release -o ./artifacts/sut-aot
ASYNCRESPONSE_ITEST_SUT=aot \
ASYNCRESPONSE_ITEST_SUT_PATH=$PWD/artifacts/sut-aot/AsyncResponse.Sample \
dotnet test --project tests/AsyncResponse.IntegrationTests --filter-trait "sut=native"
```

### Batches

The Aspire-orchestrated tests are split into **batches**. A batch is a named subset of the fleet: the
AppHost declares only that batch's containers and sample apps (selected by `ASYNCRESPONSE_ITEST_BATCH`,
which the fixtures set), and each batch has its own xUnit collection and fixture. Collections run
sequentially (`[assembly: Parallelization(Mode = ParallelMode.None)]` in `Batches.cs`), so one
batch's containers are torn down before the next batch boots. Peak footprint is the largest batch,
not the whole fleet, and running a single test boots only its own batch.

The split follows the suite's one structural line: a test either drives a sample app over HTTP or
drives a driver directly. Driver-only batches start no processes; the app-driven ones split by
family. Batches are balanced on **measured memory, not container count** — a few database servers
cost more than a larger set of brokers:

| Batch | Collection | Containers | Apps | Tests | What's in it |
| --- | --- | --- | --- | --- | --- |
| `data` | `DataCollection` | 10 | 9 | 880 | Everything database-backed: channel conformance, store contracts, the "direct" driver tests, the database channel/transport SUTs, the SIGKILL crash-recovery suite (`DurableFlowAbruptCrashRecoveryTests`, driving `tests/AsyncResponse.IntegrationTests.CrashWorker`), and a real PostgreSQL failover (`Round70PostgreSqlFailoverIntegrationTests`, on a primary and a standby of its own in one container) |
| `oracle-cosmos` | `OracleCosmosCollection` | 2 | 0 | 42 | Oracle and Cosmos store contracts, isolated — the two largest containers in the suite |
| `brokers` | `BrokersCollection` | 5 | 10 | 120 | Message brokers proper (Redis, Pub/Sub, RabbitMQ, NATS, Kafka) |
| `cloud` | `CloudCollection` | 4 | 4 | 18 | Azure Service Bus + SQS emulators. Service Bus brings its own SQL Server |
| `matrix-*` | nine collections | 6–10 | 0 | 2,297 | The provider cross product and the transport contract — see [The provider cross product](#the-provider-cross-product) — plus the Pub/Sub emulator's stop-drain test, the Service Bus emulator's retry-pause tests, and the tests with many open deliveries on SQS and Service Bus (`matrix-cloud-light`) |

Peak footprint across a full run is ~3.3 GiB. Among the app-driven and store batches every heavy
container starts exactly once per run; only the cheap ones (Redis, NATS, Pub/Sub, LocalStack) start
more than once. Each `matrix-*` shard is a separate CI leg with its own fleet: SQL Server,
PostgreSQL, and MongoDB start in every shard (the channel axis is complete within each one), Oracle
and Cosmos in three shards each.

Two containers are explicitly capped, because both size themselves from the host: Oracle via
`INIT_SGA_SIZE`/`INIT_PGA_SIZE` (2,180 → 518 MiB) and both SQL Servers via `MSSQL_MEMORY_LIMIT_MB`.
Override with `ASYNCRESPONSE_ITEST_ORACLE_SGA_MB`, `ASYNCRESPONSE_ITEST_ORACLE_PGA_MB`, and
`ASYNCRESPONSE_ITEST_SQLSERVER_MEMORY_MB`.

Tests that need no AppHost at all (the in-memory suite, the Native AOT publish gate, the batch
guards) are tagged `batch=none` and boot nothing. Every test class carries
`[Trait(Batches.Trait, Batches.<Name>)]`, so a batch can be run on its own:

```bash
dotnet test --project tests/AsyncResponse.IntegrationTests/AsyncResponse.IntegrationTests.csproj --filter-trait "batch=data"
```

CI does exactly that in a matrix — one leg per batch, `none` included, running concurrently, so
wall-clock is the slowest batch rather than the sum. Each runner pulls only its own batch's images
(which is what the job's disk-reclaim step exists for). Legs upload `coverage-integration-<batch>`;
the coverage job globs `coverage-*` and merges, so the published number covers the whole suite.

Hosted runners are on UTC, where a local time taken for UTC goes unnoticed. So one leg, the unit suite on
.NET 8 and Linux, runs in the time zone `America/New_York`.

The unit suite also runs on Windows, on macOS and on Linux with an ARM processor (job
`unit-tests-cross-platform`). ARM has a machine of its own because its processors may reorder memory accesses
that x64 keeps in order. The Mac has an Intel processor (`macos-15-intel`): GitHub had too few ARM Macs in
December 2026, `macos-latest` is one of those, and a job that gets no machine within 15 minutes turns the run
red. GitHub retires `macos-15-intel` on November 29, 2027.

### Other frameworks and server versions

`ASYNCRESPONSE_ITEST_TFM=net8.0` puts the test process on .NET 8, and with it every host that a test
builds in that process: this is how the packages' `net8.0` assemblies, and the drivers they bring there,
meet real servers. The variable has to be set for the build and for the run. The sample apps stay on
.NET 10, so the tests worth running are those that drive the packages directly, first of all the
contracts:

```bash
export ASYNCRESPONSE_ITEST_TFM=net8.0
dotnet build tests/AsyncResponse.IntegrationTests/AsyncResponse.IntegrationTests.csproj -c Release
dotnet test --project tests/AsyncResponse.IntegrationTests/AsyncResponse.IntegrationTests.csproj -c Release --no-build \
    --filter-trait "batch=data" --filter-class "*Conformance*" --filter-class "*DurableFlowStateStore*"
```

The transport contract is in the three `matrix-*-light` batches (`--filter-class "*TransportConformance*"`).

Three servers can be replaced by another version, or by one that speaks the same protocol. The image is
used as named, without a pinned digest:

| Variable | Replaces | For example |
| --- | --- | --- |
| `ASYNCRESPONSE_ITEST_REDIS_IMAGE` | Redis | `valkey/valkey`, `library/redis` |
| `ASYNCRESPONSE_ITEST_RABBITMQ_IMAGE` | RabbitMQ (a `-management` image) | `rabbitmq:4-management` |
| `ASYNCRESPONSE_ITEST_MYSQL_IMAGE` | MySQL | `mariadb:11` |

`…_TAG` names the tag (default `latest`; for RabbitMQ and MySQL it can also be part of the image, as
above), and `…_REGISTRY` the registry.

### CI retries

Two mechanisms retry hosted-runner flakes, and both consult the **same classifier**,
`scripts/ci-retryable-failure.sh`: the integration legs retry their own suite once in-job, and
`auto-retry.yml` re-runs the failed jobs of a failed CI or CodeQL run on a `main` push. A leg whose time
limit leaves no room for a second attempt ends as failed instead, and is then one of those. A log
qualifies only when it matches a known infrastructure signature (a batch or matrix fixture that
failed to boot, the runner going away, and SQLite's "database is locked" on a slow runner disk —
that last one only inside a failed EF Core storm test, the one place its busy timeout is the test's
rather than the product's; from any other test, such as the SQLite flow store's own, it is a real
failure) **and** carries no evidence that a test failed on its merits or that the build broke (an
xunit assertion message, `XunitException`, a `CS`/`MSB`/`NU` error code) — a fixture-boot flake next
to an assertion failure is a real failure and is never retried. Nor is a sample app that crashes,
hangs or answers 500 while its batch boots: the apps are the product, so the fixture names the one
that failed, and only "address already in use" in that app's own output (another process of the
runner had the port) makes it a flake. The same goes for a test host that died instead of ending
with failed tests, unless the runner itself went away and took the host along. Each attempt's
console log is kept in the results artifact (`itest-console.<batch>.attempt<N>.log`), and every
automatic retry leaves a `::warning::` naming its evidence, so a green re-run is never
indistinguishable from a clean pass. The classifier's fixture logs run as a self-test in
`build-and-test` (`scripts/tests/ci-retryable-failure.test.sh`).

`auto-retry.yml` also restarts a job that never started because no hosted runner picked it up. GitHub
lists such a job as cancelled, without steps and without a log, so its own note on the job decides
instead ("The job was not acquired by Runner of type hosted"). The word "cancelled" alone does not: a
job that ran into its time limit, for example on a hanging test, ends that way too. Every job that did
not succeed needs one of the two explanations, or nothing is re-run. The decision is in
`scripts/auto-retry-failed-jobs.sh`, with its own self-test next to the classifier's.

### The weekly CI run

On a push, CI runs one version of each server but Redis, pinned by digest, and the .NET 10 build of the
packages. Every Monday, and whenever somebody starts CI by hand, the job `other-versions` tries what that
leaves out, on the newest image of each line:

| Leg | What runs |
| --- | --- |
| `rabbitmq-4` | Every RabbitMQ test and the RabbitMQ transport contract, on RabbitMQ 4 instead of 3.13 |
| `mariadb-11` | The store and schedule tests of the `data` batch, with MariaDB in the place of MySQL |
| `net8.0` | The channel contract and the store and schedule tests of the `data` batch, on the packages' .NET 8 build with the drivers and the EF Core 8 that come with it |
| `net8.0-transports` | The transport contract on every broker and database, on the same build |

The legs find their tests by class name (`*RabbitMq*`, `*Store*`, `*Schedule*`).
`scripts/tests/workflows.test.sh` fails when these filters miss a class that uses RabbitMQ or MySQL.

Nothing waits for this run, so a red one is easy to overlook. Look at it before a [release](#releasing).

### The provider cross product

Channels, transports, and durable-flow stores are chosen independently, so "it works" has to mean
every combination works — not every provider in isolation. The cross product is enumerated in full:
**6 channels × 11 transports × 10 stores = 660 combinations**, each running three scenarios (a durable
flow end to end, a terminal domain failure, and a worker job with its context restored).

A cell builds a DI provider inside the test process — `AddAsyncResponse().With…Channel()
.With…Transport().With…DurableFlows()`, exactly as an application would — against the containers its
shard booted. No sample app is involved, which is what makes 660 of them affordable.

The cells are partitioned into nine shards on two axes, because the whole fleet at once is roughly
9 GiB and the two heavyweight stores cannot share a runner:

| Shard axis | Values | What it decides |
| --- | --- | --- |
| Transport family | `database` (6 transports: in-memory, PostgreSQL, SQL Server, MongoDB, Redis, NATS), `broker` (Kafka, RabbitMQ), `cloud` (SQS, Service Bus, Pub/Sub) | Which brokers boot |
| Store family | `light` (8 stores), `oracle`, `cosmos` | Whether Oracle (2,180 MiB) or Cosmos (1,031 MiB) boots |

Every shard carries the five channel containers (Redis, NATS, PostgreSQL, SQL Server, MongoDB). The
largest shard, `matrix-database-light`, is 288 cells and runs in about 6½ minutes locally once its
fleet is up.

To reproduce a single combination without waiting out a whole shard, filter by cell name — the same
string the test id shows:

```bash
ASYNCRESPONSE_MATRIX_FILTER=PostgreSql+Kafka+MongoDb dotnet test --project tests/AsyncResponse.IntegrationTests/AsyncResponse.IntegrationTests.csproj --filter-trait "batch=matrix-broker-light"
```

`MatrixCompletenessTests` keeps the product honest: it reflects over the shipped `With…Channel`,
`With…Transport`, and `With…DurableFlows` registrations and fails when one has no matrix axis member,
asserts the shards partition every cell exactly once, and requires each shard to have a test class
carrying its trait whose theories run exactly that shard's cells. A new provider package therefore
fails the build the day it lands rather than shipping with no cross-product coverage.

Because these shards start **no sample app**, they own two things the app-driven batches get for
free. First, backend readiness: an app-driven batch waits for its sample apps to report healthy
(and they `WaitFor` their containers), but a shard must probe every backend itself — and probe the
right thing, since several servers accept a connection before they can serve one (the Cosmos
emulator answers its gateway while still replying `503 pgcosmos extension is still starting`; NATS
serves core requests before its JetStream API responds). Second, subscriber readiness: every
transport subscriber is a `BackgroundService`, so `StartAsync` returns before its consumer group,
JetStream consumer, or queue receiver exists; the harness publishes a probe job and waits until it
is consumed before handing the host to a test.

The transport contract runs in these shards too, because it is driver-level and needs only its own
broker — and delivery-dependent facts are timing-sensitive, so they stay out of the app-heavy `data`
batch.

### Behavioral contracts

Depth within a single axis belongs to that axis's contract suite, which runs **per provider** rather
than per combination — so adding a scenario costs N runs, not 660:

| Suite | Facts | Derivations |
| --- | --- | --- |
| `ChannelConformanceSuite` | 42 | 6 channels |
| `TransportConformanceSuite` | 29 | 11 transports |
| `FlowStoreContract` | one composed contract | 10 stores |

`TransportConformanceSuite` covers dead-lettering and [the way back](dead-letters.md), redelivery after a transient failure,
poison-message bounds, shutdown drain, large payloads, concurrency, ambient context restoration,
durability across a consumer outage, and the publisher's `TransactionScope`: a rollback takes the job
back on the transports that can join the transaction (PostgreSQL, SQL Server, Azure Service Bus) and on
no other, and no job ever runs inside it.

One of its facts is slow on purpose. A broker delivers a job that was never acknowledged again only
when its lock or ack deadline has run out, so
`Contract_EveryFinishedJobIsSettled_SoAPeerNeverReceivesItAgain` finishes jobs in every way there is
(early ACK, ack after the handler, and a handler that a stop drains), stops their host, and lets a peer
wait on the same queue for as long as that takes: about 15 seconds where the harness can shorten the
time, 70 on the Service Bus and Pub/Sub emulators. Two others wait for the same time.
`Contract_AJobWhoseHolderIsGone_ReachesAPeer` cuts a host off its broker in the middle of a job, as a
crash does, and a peer has to get that job. `Contract_AFlowThatWaitsLongerThanAnyHold_IsNotGivenToAPeer`
shows the reverse: a flow that waits for its answer keeps its job for as long as its host lives.

The facts about waiting say what an application may count on while flows wait for days: the jobs behind a
waiting flow run, one at a time and never beside the flow's own code; a step may wait for a job of its own
queue; and a run that sleeps when its host is stopped goes on at the next one. Kafka and Google Pub/Sub do
it differently, and the facts pin that as well: on Kafka whatever is in the flow's partition waits until
the flow has ended, and on Pub/Sub jobs run side by side.

`FlowStoreContract` also sets 16 callers on one free lease, one lapsed lease and one revision at the same
moment, of whom exactly one may win, and a renewal against a takeover right at the expiry, which must not
both succeed. The unit suite runs the same contract on the in-memory and SQLite stores, without Docker.

Second parties are part of the contracts too. A channel derivation names somebody who listens on the
server without being a waiter (`AttachSecondListenerAsync`: a Redis pattern subscription, a PostgreSQL
`LISTEN`, a MongoDB change stream), and lost responses must still be recovered beside it; a provider
without such a listener, or one that forbids it, skips with that reason.

A test also fails for what its clean-up finds: a hosted service whose stop throws, runs past its 30
seconds or leaves a failed `ExecuteAsync` behind, or a channel that cannot be disposed. And it fails for a
[message body in the log](security.md#the-library-never-logs-a-message-body): every payload, job argument and
ambient context that the shared suites send has the same word in it, and the harness looks for that word in
each line from `Trace` on. The failure is added to the test's own instead of replacing it, and whatever the
host logged at Warning or above is printed with the test's output.

Transports differ in *where* a guarantee comes from, and `TransportCapabilities` records that rather
than letting it become a skipped test. Every transport bounds redelivery, but in a different place: a
`MaxDeliveryAttempts` subscriber knob on eight of them, the in-process retry budget on the in-memory
queue, the queue's redrive policy on SQS, and the subscription's `DeadLetterPolicy` on Google Pub/Sub.
Two transports constrain the bound itself: a classic RabbitMQ queue cannot count past two without an
application-owned TTL-retry cycle, and a Pub/Sub `DeadLetterPolicy` rejects anything under five. The
payload fact is sized per transport, because ceilings differ by two orders of magnitude — Service Bus
standard tier rejects messages over 256 KB, SQS over 1 MiB (a queue's `MaximumMessageSize` may be set
lower; LocalStack and older queues still apply 256 KiB), and NATS anything above the server's
`max_payload` (1 MiB by default). Per-transport details are in
[transport-semantics.md](transport-semantics.md).

Where a capability is genuinely absent the contract asserts the absence rather than skipping: the
in-memory transport has no early-ACK mode and no life beyond its host, so a mode appearing later
fails the test and forces the capability table to be updated. A fact skips only where it has nothing to
look at:

| What the fact needs | Skips on |
| --- | --- |
| delayed delivery by the broker | Redis, NATS, Kafka, RabbitMQ, Google Pub/Sub |
| a host that can be cut off its broker | in-memory; Kafka, whose client goes to the address the broker announces (`KafkaRebalanceIntegrationTests` has the case) |
| a delivery that stays with its holder beside a peer | in-memory; Kafka, where a peer that joins may be given the partition |
| an early-ACK mode that can lose a job | in-memory |
| a statement for the server that puts a dead letter back | all but Redis, PostgreSQL, SQL Server and MongoDB |
| a response queue | in-memory |
| a response queue that keeps an order | in-memory, SQS, Service Bus, Google Pub/Sub |
| a second listener that is not a waiter (channels) | in-memory, SQL Server, NATS |

`BatchAssignmentTests` holds the arrangement together. It fails if a class — nested public classes
included, which xUnit runs like any other — asks for a fixture without declaring its batch, declares
one batch and takes another's fixture, carries no batch trait, or carries a trait that disagrees
with its collection. The trait check matters most: an untagged class is in no CI leg, so CI would
quietly stop running it and stay green.

`DurableFlowIntegrationTests` is the one class that spans families — it drives flows across
PostgreSQL, SQL Server, MongoDB, NATS, and SQS at once. It sits in `data` because adding NATS and
LocalStack there costs less than adding three database servers to another batch.

To add a batch: add a `case` to the AppHost's switch on `ASYNCRESPONSE_ITEST_BATCH` composing the
container and app-group functions it needs, derive a fixture overriding `Batch` and `WireAsync`, add
a `[CollectionDefinition]`, register it in `BatchAssignmentTests`, and add the batch's name to the
`batch:` matrix in `.github/workflows/ci.yml`. That last step has no guard: nothing asserts the
hand-listed legs, so a batch missing from the matrix runs locally but never in CI, and CI stays green.
A batch without sample apps inherits work they normally do — `DriverOnlyBatchFixture` waits for
PostgreSQL and creates the SQL Server database itself.

> **The AppHost must stay in the solution.** `tests/AsyncResponse.IntegrationTests.AppHost` is a
> solution member, not merely a `ProjectReference`. Left out, an IDE's "build solution and run all
> tests" rebuilds the test assembly but leaves the AppHost stale, so the suite orchestrates from an
> old build. The symptom is `Resource '<name>' not found`, an AppHost error that
> `ASYNCRESPONSE_ITEST_BATCH` is unknown, or container fleets that match no batch in this table. If
> you see that, rebuild the AppHost first.

In Rider, use the Unit Tests window or gutter icons to run/debug individual unit or integration
tests. Aspire is not a test explorer here; it is only the infrastructure harness that the integration
fixture starts for you.

## Benchmarking and load testing

[`benchmarks/AsyncResponse.Benchmarks`](../benchmarks/AsyncResponse.Benchmarks) is a console app with two
modes — micro-benchmarks (BenchmarkDotNet) and an in-process load/stress harness. Run both from a
**Release** build.

**Benchmarks** — per-operation latency, allocations, and GC (`[MemoryDiagnoser]`) for the hot paths:
in-memory request/response round-trip, raw broker ingress, shared-correlation and exception fanout,
recovery-state save/scan (plus the Redis recovery scan against a latency-injecting fake),
watchdog/health evaluation, context propagation, envelope (de)serialization, payload classification,
expression→callback conversion, reflection invoke, the durable-flow ledger's growth curve, the
SQLite flow store against the in-memory store, and every broker transport's subscriber ACK dispatch
modes (`<Transport>AckDispatchBenchmarks` for all ten):

```bash
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- --filter '*'                   # all benchmarks
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- --filter '*Channel*'
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- --filter '*Ingress*'
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- --filter '*RedisAckDispatch*'  # any <Transport>AckDispatch
```

Without `--filter`, BenchmarkDotNet prompts for a benchmark interactively.

**Load / stress** — 22 high-concurrency scenarios that *assert* correctness under contention (no
lost/crossed responses, no duplicate worker executions, no cleanup leaks, no context bleed, no hangs)
and report throughput, latency percentiles, allocations, GC counts, and working set. The process
exits non-zero if any correctness check fails, so it doubles as a soak gate:

```bash
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- stress
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- stress --concurrency 512 --count 200000 --progress 5
dotnet run -c Release --project benchmarks/AsyncResponse.Benchmarks -- stress --fanout 8 --timeout-count 5000 --timeout-ms 50
```

The scenarios:

- **waiter-storm** — N concurrent waiters, each must receive exactly its own response.
- **progress-storm** — a burst of progress messages, then a terminal, per flow.
- **worker-storm** — N fire-and-forget jobs, each executed exactly once.
- **Ten `<transport>-ack-after-…-dispatch-storm` scenarios** (Google Pub/Sub, RabbitMQ, Redis, NATS,
  PostgreSQL, SQL Server, MongoDB, Azure Service Bus, SQS, Kafka) — the bounded early-ACK
  dispatcher: every ACKed message is processed exactly once (for SQS, deleted exactly once and never
  released back via `ChangeMessageVisibility`). They drive the transport dispatchers in process, with
  no broker, and their timed region includes the background drain, so the throughput they publish
  measures dispatch, not enqueue (a drain that times out fails the correctness gate).
- **race-burst** — subscribe-before-send under contention.
- **raw-ingress-storm** — broker JSON into typed waiters.
- **shared-response-fanout** and **exception-fanout** — many waiters on one correlation id.
- **timeout-storm** and **dispose-cleanup-storm** — subscription/recovery cleanup.
- **context-isolation-storm** — captured `ExecutionContext` under foreign publishers.
- **watchdog-scan-storm** — scanner + active-subscriber probe + stale evaluation.
- **durable-flow-storm** — hundreds of concurrent 5-step checkpointed flows through the real worker
  transport and the in-memory flow store: every flow ends `Succeeded`, every step runs exactly once.

Every CI run includes the harness (job `stress` in [`ci.yml`](../.github/workflows/ci.yml)), so a
violation fails CI and stops a release. The benchmark workflow below runs it once more, for its charts;
that workflow stops nothing. The core invariants are also covered, at smaller scale, by
[`ConcurrencyTests`](../tests/AsyncResponse.Tests/ConcurrencyTests.cs) in the unit suite.

**End-to-end load (NBomber).** [`benchmarks/AsyncResponse.LoadTests`](../benchmarks/AsyncResponse.LoadTests)
drives the sample app's HTTP endpoints with [NBomber v4](https://nbomber.com) over the **real** stack —
durable channels + broker/table transports — reporting throughput, latency percentiles, and failures
per scenario. By default it boots the AppHost's `loadtest` fleet via Aspire (Docker required): Redis,
the Pub/Sub emulator, the Azure Service Bus emulator, LocalStack (SQS), RabbitMQ, Kafka, NATS,
PostgreSQL, SQL Server, and MongoDB, with a default and an early-ACK sample app per transport.

To load already-running instances instead, pass `--url` (the default Pub/Sub/Redis-channel app) and
`--early-ack-url`, or a transport's pair: `--<transport>-url` / `--<transport>-early-ack-url` for
`azure-servicebus`, `rabbitmq`, `redis`, `nats`, `postgresql`, `sqlserver`, `kafka`, `sqs`, and
`mongodb`. `--profile` picks the scenario set:

| Profile | Scenarios |
| --- | --- |
| `broad` (default) | Non-destructive request/response, attach, observed worker, multi-step, ambient and shared exception, reply target — plus a subset of every available transport target's scenarios (worker, response ingress, reply target, and early-ACK worker when that target is available) |
| `pubsub`, `azure-servicebus`, `rabbitmq`, `redis`, `nats`, `postgresql`, `sqlserver`, `kafka`, `sqs`, `mongodb` | One transport: worker dispatch, response ingress through native header/attribute and body correlation ids, and early-ACK worker dispatch when an early target is available; all but `pubsub` add a reply target, all but `pubsub`, `rabbitmq` and `redis` add request/response success and domain failure, and `sqs` and `mongodb` add a durable flow |
| `recovery` | Lost-subscriber resume/failure/exception and stale health — destructive by design, so run it separately |

```bash
dotnet run -c Release --project benchmarks/AsyncResponse.LoadTests -- --profile broad --rate 20 --duration 60
dotnet run -c Release --project benchmarks/AsyncResponse.LoadTests -- --profile kafka --rate 10 --duration 60
dotnet run -c Release --project benchmarks/AsyncResponse.LoadTests -- --profile recovery --rate 5 --duration 60
dotnet run -c Release --project benchmarks/AsyncResponse.LoadTests -- --profile broad --scenario request_response_success_redis --rate 20 --duration 60
dotnet run -c Release --project benchmarks/AsyncResponse.LoadTests -- --url http://localhost:5000 --early-ack-url http://localhost:5001 --profile pubsub
dotnet run -c Release --project benchmarks/AsyncResponse.LoadTests -- --rabbitmq-url http://localhost:5002 --rabbitmq-early-ack-url http://localhost:5003 --profile rabbitmq
```

Use `--scenario name` (or a comma-separated list) for a cleaner single-scenario baseline; the mixed
profiles are better at finding interference between flows. Defaults are `--rate 20` (per scenario)
and `--duration 30`. The run exits non-zero when the overall failure rate exceeds `--max-fail-rate`
(default 5%), any single scenario exceeds `--max-scenario-fail-rate` (default 75%), or a scenario
leaves more than `--max-unfinished-rate` (default 10%) of the requests offered to it unanswered when
the run ends, which is what a transport that hangs looks like. The sample's Pub/Sub emit endpoint
reuses its publisher client, while the Azure Service Bus and RabbitMQ response emits open
short-lived broker clients per request to model an external producer. Reports (HTML/CSV/Markdown)
are written to `nbomber-report/`.

The [load-test workflow](../.github/workflows/loadtest.yml) runs it on every push to `main` that
touches code or build files (a `paths:` filter), and on demand, publishing each scenario's p95 and p99
latency to the **same dashboard** as the benchmarks and uploading the full report as an artifact. It
charts no throughput: the load comes at a fixed rate, so that number would only repeat the rate.
Push runs execute the broad profile at `3` requests/sec per scenario so every scenario can run
together on one shared runner without overloading a backing service. Manual runs take `profile`,
`rate`, and `duration` inputs; put any other CLI switches in `extra_args` (for example
`--scenario azure_servicebus_worker_ack_after_receive_observed`) and Aspire SUT tuning in
`apphost_env` as newline- or space-separated `KEY=VALUE` entries (for example
`ASYNCRESPONSE_ITEST_POSTGRESQL_WORKER_QUEUE_CAPACITY=512
ASYNCRESPONSE_ITEST_POSTGRESQL_WORKER_BACKGROUND_WORKERS=8`), which keeps the workflow under GitHub's
`workflow_dispatch` input limit. The pushed JSON uses github-action-benchmark's
`customSmallerIsBetter` format, so new scenario series appear automatically under `dev/bench` on
`gh-pages`.

**Performance over time.** Every push to `main` that touches code or build files runs the
micro-benchmarks and the stress harness ([`benchmarks.yml`](../.github/workflows/benchmarks.yml)) and
publishes them with [github-action-benchmark](https://github.com/benchmark-action/github-action-benchmark)
as interactive, per-commit charts — micro-benchmark timings and allocations, the in-process stress
suites, and (from the load-test workflow) end-to-end latency over the real stack:

**📈 [Benchmark dashboard](https://sky4ce.github.io/AsyncResponse/dev/bench/)**

Alerting is off (both workflows set `comment-on-alert` and `fail-on-alert` to `false`), so a
regression raises no annotation, comment, or failure; every run prints a results table to its
[workflow summary](https://github.com/Sky4CE/AsyncResponse/actions/workflows/benchmarks.yml). The
numbers come from shared CI runners, so read them as **trends** rather than absolute hardware
figures — run the benchmarks locally (above) for stable measurements.

> The dashboard goes live after the workflow's first run on `main`, once GitHub Pages is enabled for
> the `gh-pages` branch (Settings → Pages → Branch: `gh-pages`).

## Releasing

This section is for maintainers. All packages are released together, under one version.

Look at the last weekly CI run first (Actions → CI, event *schedule*): the release does not wait for it. And ask
what the release would refuse, because a tag that is refused cannot be moved to a better commit:

```bash
export GH_REPO=Sky4CE/AsyncResponse     # and gh signed in as a maintainer: others may not read the alerts
bash scripts/require-protected-environment.sh
bash scripts/require-no-serious-alerts.sh
dotnet restore && bash scripts/require-no-serious-advisories.sh
```

Then publish a GitHub Release with a new tag `vX.Y.Z` (or `vX.Y.Z-preview.N`) on a commit of `main`, or push such
a tag. The tag is the version. [`publish.yml`](../.github/workflows/publish.yml) does the rest in two jobs:

1. **`build`** refuses the release when the [settings](#settings-the-release-relies-on) that protect the NuGet key
   are missing, and a commit that is not on `main` or whose CI and CodeQL runs of that push are not green; it
   waits for runs still in progress. It also stops on a serious problem that is known: an open code scanning alert
   of `main` that is critical, high or an error, or a dependency of a package with a High or Critical advisory.
   Fix it, or accept it with a reason where it is recorded: dismiss the alert on GitHub, or add a
   `NuGetAuditSuppress` item for the advisory. Then the job builds the tagged commit under the new version, runs
   the unit suite on that build, packs it, and checks the packages: one for every project under `src`, each built
   for .NET 8 and .NET 10, pinned to its siblings of the same version, and naming the commit it comes from.
2. **`publish`** waits for a reviewer's approval, asks nuget.org which of the packages it already has, and
   pushes the others: Abstractions and Core first, the symbol packages last.

**When the push fails half-way**, repeat it with *Re-run failed jobs* on the same run. That pushes the very
packages of the first attempt (GitHub keeps them for 14 days) and leaves alone what nuget.org has. nuget.org
shows a package only some minutes after it was pushed; the job then waits for it, up to 30 minutes.

**Never move a release tag to another commit.** A published version cannot be replaced, and the packages of one
version are compiled against each other's internals: Core from one commit and a provider from another end in a
`MissingMethodException` at run time, and neither the version pins nor the check at application start can see
it. The job compares the commit named in every published package and stops before its first push when one
differs. If the fix for a failed push needs a change in the repository, release it under a new version, unlist
the incomplete one on nuget.org, and [note that it was given up](#after-a-release).

A release published on GitHub starts the workflow twice, once for its tag and once for the release. The second
run waits for the first and finds nothing left to push; approve or reject it.

### After a release

These steps follow every stable release. A preview (`vX.Y.Z-…`) needs none of them.

1. In `src/Directory.Build.props`, set `PackageValidationBaselineVersion` to the version just released, as soon as
   nuget.org shows all of its packages, and `<Version>` to the next one. Packing then compares the public API with
   the released packages, so that a member that was removed or changed fails CI. A package that this release did
   not have yet needs an empty `PackageValidationBaselineVersion` in its own project file until the next one.
2. Move the lines of every `PublicAPI.Unshipped.txt` to the `PublicAPI.Shipped.txt` beside it. A line that begins
   with `*REMOVED*` deletes its counterpart there.
3. Empty `[Unreleased]` in `CHANGELOG.md`. The notes are in the GitHub Release now.

CI fails until the baseline is set: `scripts/tests/workflows.test.sh` compares it with the newest release tag. For
a tag whose release was given up, write `<!-- Not released: vX.Y.Z -->` into `src/Directory.Build.props` instead.

### Settings the release relies on

GitHub runs the workflow file **of the tagged commit**. The checks in `publish.yml` therefore stop mistakes, but
not somebody with write access to the repository, who can tag a commit whose `publish.yml` checks nothing.
Settings on GitHub and nuget.org stop that; without them one leaked token with write access is enough to
publish every package. The owner makes them once, before the first release. `build` asks GitHub for the first
three and refuses the release when one is missing:

| Where | Setting |
| --- | --- |
| GitHub: Settings → Environments → `nuget` | Required reviewers: the maintainers. (GitHub creates a missing environment by itself when the job first runs, but without any protection.) A sole maintainer leaves *Prevent self-review* off, or nobody could approve, and sets a *wait timer* as well: approved or not, the job then waits for that long, which is time to notice a run that nobody meant and to cancel it. |
| Same page | Deployment branches and tags: only selected ones, with one **tag** rule, `v*`. |
| Same page | Administrators may not bypass the rules. |
| Same page | Environment secret `NUGET_API_KEY`. Then delete the **repository** secret of that name: any workflow on any branch can read that one. |
| GitHub: Settings → Rules → Rulesets | A tag ruleset for `v*` that restricts updates and deletions and blocks force pushes, without bypass, so that a release tag stays on its commit. |
| Same page | A branch ruleset for `main` that restricts deletions and blocks force pushes. |
| nuget.org: API Keys | A key for this purpose only: scope *Push*, new packages and new versions, glob pattern `AsyncResponse.*`, with an expiry date. |

These settings do not stop the token of a reviewer, which can approve the job through GitHub's API, nor that of an
administrator, which can change them. A classic token with the scope `repo` can do both, and so can the one that
`gh auth login` creates. A sole maintainer is reviewer and administrator, so for everyday work use a fine-grained
token without the permissions *Deployments* and *Administration*.
