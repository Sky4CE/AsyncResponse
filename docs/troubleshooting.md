# Troubleshooting

[← Back to README](../README.md)

Symptom → cause → fix for the gotchas that surface most often. Every entry links to the page that
owns the full story — this page is the map, not the territory.

**On this page**

- [Channels](#channels)
- [Transports](#transports)
- [Durable flows](#durable-flows)
- [Trimming / Native AOT](#trimming--native-aot)
- [Contributing](#contributing)

## Channels

### MongoDB waiters wake slowly, or the driver complains about change streams

- **Symptom:** MongoDB channel/transport works, but response wakes arrive at polling cadence — or
  startup logs a change-stream error.
- **Cause:** MongoDB change streams require a **replica set**. Against a standalone server the
  channel falls back to `ListenerPollInterval` polling (the transport to `EmptyPollDelay`), which
  is correct but slower. In that mode — and with `UseChangeStreams = false` — the channel sweeps
  on every tick, ignoring `FullSweepInterval`, because polling is its only cross-process wake.
- **Fix:** run a replica set — single-node is sufficient — and include `directConnection=true` in
  the connection string when connecting to a single-node replica set. See the MongoDB rows in
  [channel options](configuration.md#channel-options).

### MongoDB: lost responses fail with `RecoveryStateUnconfirmedException`

- **Symptom:** publishing a response nobody is waiting for fails with
  `RecoveryStateUnconfirmedException` — inside it a write-concern error (`WriteConcernFailed`,
  `waiting for replication timed out`) or a not-primary error — after the Warning
  `MongoDB channel could not confirm that it reads the current recovery registrations`; the
  transport redelivers the response.
- **Cause:** the lost-subscriber lookup confirms that it reads the current registrations with a
  majority write in front of the read (see [recovery-state durability](recovery.md#recovery-state-durability)).
  A primary that cannot reach a majority — deposed by a partition, or a primary-secondary-arbiter
  set with its secondary down — cannot acknowledge it, and answering from its view could
  acknowledge a response whose registration it never saw.
- **Fix:** restore the replica set's majority (the secondaries, or remove the arbiter). The
  redelivered response settles once a primary with a majority answers; nothing is dispatched or
  lost in the meantime (the broker ingress never escalates this exception through `SetException`,
  and a direct `SetResponse` caller should retry it). Each attempt waits out the write's `wtimeout`
  (10 s by default), so give the response transport a redelivery budget that outlasts the outage.
  Do not lower the channel's write concern.

### NATS: publishing a response fails with `RecoveryStateUnconfirmedException`

- **Symptom:** the inner exception says that subscriber liveness `could not be probed`, that the
  connection `dropped or stopped answering`, or that the publish `found no responders twice`; the
  transport redelivers the response.
- **Cause:** the channel could not tell whether a waiter is still there. For 90 seconds after this
  process's connection reconnects, the waiters may still be reconnecting too, so "no responders"
  proves nothing. A publish whose own connection failed before it was acknowledged may never have
  reached the server.
- **Fix:** nothing, if it stops by itself: the redelivered response settles once the answer is clear,
  and nothing is dispatched or lost in the meantime. If responses end up dead-lettered, give the
  response transport a redelivery budget that outlasts 90 seconds (see
  [recovery-state durability](recovery.md#recovery-state-durability)). If it keeps happening, find
  what drops the connection: NATS.Net logs it once `NatsOpts.LoggerFactory` is set.

### Redis: publishing a response fails with `RecoveryStateUnconfirmedException`

- **Symptom:** the inner exception says that subscriber liveness `could not be probed`, or that the
  delivery `found no subscribers twice`; the transport redelivers the response.
- **Cause:** the channel could not tell whether a waiter is still there. For 90 seconds after this
  process loses a Redis node that waiters may be subscribed on, and for 90 seconds after a primary is
  back, the waiters' clients may still be on their way back to their subscriptions, so a subscriber
  count of zero proves nothing. A primary that does not answer `PUBSUB NUMSUB` has the same effect for
  as long as that lasts.
- **Fix:** nothing, if it stops by itself: the redelivered response settles once the answer is clear,
  and nothing is dispatched or lost in the meantime. If responses end up dead-lettered, give the
  response transport a redelivery budget that outlasts 90 seconds (see
  [recovery-state durability](recovery.md#recovery-state-durability)), and bring the waiters back
  sooner with `sharedSubscriptionConnection=true` (see
  [channel options](configuration.md#channel-options)). If it keeps happening, find what drops the
  connection: StackExchange.Redis logs it once `ConfigurationOptions.LoggerFactory` is set.

### Redis or NATS: creating a waiter fails with `already has N live recovery registration(s)`

- **Symptom:** a recoverable waiter fails at creation with an `InvalidOperationException` naming
  `MaxRecoveryRegistrationsPerCorrelationId`; its trigger never ran.
- **Cause:** that many recoverable waiters already share the correlation id. Redis and NATS keep
  them in one value that each new waiter rewrites whole, so the channel bounds the fan-out (64 by
  default).
- **Fix:** raise `MaxRecoveryRegistrationsPerCorrelationId` if the fan-out is intended and its
  cost acceptable (see [shared-correlation recovery](recovery.md#shared-correlation-recovery)), or
  use a database channel, which has no such bound. A burst of waiters that was failing with
  `could not commit after 4 optimistic attempts` needs no change: concurrent registrations now retry
  with backoff (30 attempts).

### PostgreSQL: cross-process responses arrive late and `PostgreSQL LISTEN loop failed` repeats

- **Symptom:** the channel logs `PostgreSQL LISTEN loop failed; retrying in …` every reconnect
  cycle; responses published by another process arrive up to ~1.25 s late, and some route to
  lost-subscriber recovery under a live waiter.
- **Cause:** the channel's data source connects through a transaction- or statement-mode pooler
  (PgBouncer `pool_mode = transaction`, most serverless proxies). Its `LISTEN` lands on a server
  connection that goes straight back to the pool, the self-sent delivery probe never returns, and
  the channel runs on its safety sweep alone.
- **Fix:** give the channel an `NpgsqlDataSource` that connects directly or through a session-mode
  pool; the rest of the app can keep the transaction-mode pooler. See
  [PostgreSQL operational notes](postgresql.md#operational-notes).

### Garnet returns `unknown command` for `XADD` / `XREADGROUP`

- **Symptom:** the Redis transport fails against Garnet with `unknown command` errors on stream
  commands.
- **Cause:** Garnet does not implement Redis Streams. It is validated as a **channel-only** server.
- **Fix:** keep Garnet for the channel and run the transport on a streams-capable server (Redis,
  Valkey, Dragonfly) or another transport entirely. See
  [Redis-compatible servers](configuration.md#redis-compatible-servers).

## Transports

### Azure Service Bus: `MessageLockLostException` redeliveries of already-processed messages

- **Symptom:** handlers complete, yet messages reappear and Service Bus reports lost locks.
- **Cause:** the peek-lock budget. A handler that outlives the queue's lock duration (60 s by
  default) loses its lock unless it is renewed — and prefetched messages (`PrefetchCount > 0`) are
  locked while they wait in the client buffer, where no renewal reaches them.
- **Fix:** keep `WorkerSubscriber.LockRenewalInterval` on (the default) for long handlers, or keep
  handler latency well under the lock duration; leave `PrefetchCount` at 0 unless handlers are fast.
  In ack-after-handler mode the worker subscriber receives one message at a time, so batch size does
  not add to the budget. See [transport options](configuration.md#transport-options).

### SQS: duplicate executions, or FIFO settings that don't apply

- **Symptom:** already-processed messages run again; or `MessageGroupId` ordering never engages.
- **Cause:** the visibility budget, same shape as the Service Bus lock budget — a handler must
  finish within the message's visibility timeout (the queue's own, 30 s unless configured, when
  `WorkerSubscriber.VisibilityTimeout` is unset). FIFO behavior is opt-in by **queue naming**, not
  an option flag.
- **Fix:** keep handler latency under the visibility timeout (raise
  `WorkerSubscriber.VisibilityTimeout`, or set `WorkerSubscriber.VisibilityRenewalInterval` for
  long handlers — up to the 12-hour SQS in-flight maximum), and name the queue `*.fifo` to opt into FIFO publishing. When
  durable flows run on SQS, set `VisibilityTimeout` explicitly (the startup warning says so) and
  prefer a standard worker queue: on FIFO every uncorrelated job shares one serial message group.
  See [transport options](configuration.md#transport-options).

### Google Pub/Sub: `The Pub/Sub client for … ended while N handler(s) are still running`

- **Symptom:** that Warning, then the subscriber starts again and some messages run a second time.
- **Cause:** the streaming pull ended with an error the SDK does not retry — a missing permission, a
  deleted subscription, refused credentials. The SDK names it only once the last running handler has
  returned, so it follows in a later Warning (`… had ended with this error`). The client that ended
  can no longer acknowledge the messages of those handlers, so Pub/Sub redelivers them.
- **Fix:** repair what the later Warning names. The subscriber keeps rebuilding its client on its own
  backoff, so no restart is needed. See
  [Google Pub/Sub](transport-semantics.md#google-pubsub).

### Kafka: rebalances or duplicate runs while long handlers execute

- **Symptom:** `Application maximum poll interval (…ms) exceeded` from librdkafka, rebalances, and
  a worker job or flow step that ran twice — once here and once on the peer the partition moved
  to — while a handler was still running.
- **Cause:** a consumer that stops polling for `max.poll.interval.ms` (`MaxPollInterval`, default
  5 minutes) is evicted from its group, and its partitions — with any in-flight message — move to a
  peer. A handler still running after `WorkerSubscriber.DetachHandlerAfter` (default 1 s) is
  detached: its partition is paused, the handler runs on, the poll thread keeps polling, and the
  offset is stored once the handler settles. Startup validation requires `DetachHandlerAfter` plus
  `PollTimeout` to fit within half of the effective interval (a `ConfigureConsumer` override
  included), so handler duration alone does not cause eviction; a rebalance from scaling or a
  session timeout still redelivers in-flight messages.
- **Fix:** leave `DetachHandlerAfter` at its default, set `MaxPollInterval` on the subscriber
  options rather than overriding `max.poll.interval.ms` in `ConfigureConsumer`, and keep handlers
  idempotent — redelivery on rebalance is the at-least-once contract. See
  [transport options](configuration.md#transport-options) and
  [transport semantics](transport-semantics.md#kafka).

### Kafka: `Abandoning detached Kafka handler …`, then the same message is handled again

- **Symptom:** a warning naming a message whose handler was still running when the poll loop
  failed, then the subscriber reconnects and the same message is handled again. A plain worker job
  runs a second time. A durable flow does not: the redelivery finds the lease held by its own job,
  logs `wake-up is a redelivery of the job its live lease holder is still executing`, and counts
  `asyncresponse.flow.own_job_redeliveries`. It is never acknowledged as a duplicate — it waits for
  the lease and, if the wait runs out, fails with `DurableFlowLeaseContendedException` for the
  transport to retry.
- **Cause:** the Kafka client reported an error from a poll — a missing topic, an authorization
  failure, committed offsets it could not fetch, an exceeded `max.poll.interval.ms` — and the
  fault teardown waited `WorkerSubscriber.FaultDrainTimeout` (default 5 s) for the detached
  handlers; this one did not settle in time, so its offset was left unstored and the rebuilt
  consumer re-consumed it. The handler's eventual outcome is logged when it settles
  (`Abandoned Kafka handler for …`). The bound keeps one long step from parking the rebuild. A
  dropped broker connection is not the cause: the client reconnects by itself and the handlers
  run on.
- **Fix:** fix the error named by the `Kafka subscriber failed for topic …` warning that follows.
  The second run itself needs nothing, if the handler is idempotent — this is the transport's
  at-least-once contract. Raise `FaultDrainTimeout` when handlers reliably settle within a known
  window and you would rather delay the rebuild than redeliver; make plain worker jobs idempotent
  regardless. See [transport semantics](transport-semantics.md#kafka).

### `WorkerJobTooLargeException` from `EnqueueWorkerAsync` or `StartAsync`

- **Symptom:** the publish throws `WorkerJobTooLargeException` naming the envelope's serialized
  length and `AsyncResponseOptions.MaxInboundMessageChars`; nothing was published, no ledger exists.
- **Cause:** the serialized worker envelope — arguments, captured context, and for a flow start
  the whole initial ledger, input included — exceeds what the consuming ingress accepts. The
  ingress acknowledges such a message *without executing it* (an oversized message never gets
  smaller, so redelivering it would hot-loop), so the publish refuses it up front. JSON escaping
  counts: quotes, non-ASCII and control characters serialize to several times their length. The
  envelope is measured with up to 50 characters of headroom for the due-time and remaining-delay
  stamps a re-published hop can add, so a job just under the limit is refused too.
- **Fix:** put the large argument behind a claim check — persist it yourself and pass a reference
  (see the [durable-flows ledger budgets](durable-flows.md#supported-ledger-budgets)) — rather
  than raising the limit; if you do raise it, raise it identically on every producer and consumer
  of the deployment.

### Redis or NATS: a wait faults with `AsyncResponseIndeterminateDeliveryException` saying responses "arrived faster than the wait could process them"

- **Symptom:** the waiter faults with the overload form of the exception (`BufferedMessages` =
  1,024 on Redis), the log carries `Wait for correlationId … is overloaded`, and
  `asyncresponse.channel.overloaded_waits` counts up for `channel=redis` or `channel=nats`.
- **Cause:** responses for one correlation id — typically a progress-message flood — arrived
  faster than the wait's serial processing (its `Until` predicate) consumed them, and the bounded
  per-wait buffer filled. Pub/sub cannot backpressure the publisher, so the channel refuses (Redis)
  or the client drops (NATS) the next response instead of buffering it without bound. The refused or queued responses may include the terminal one, which
  is why the wait is faulted as indeterminate rather than completed or timed out.
- **Fix:** make the predicate cheap (no I/O per progress message), publish fewer progress
  messages, or move the wait to a database channel, whose backlog stays server-side and is
  admitted as capacity frees. Durable flows restart the awaiting step on this fault automatically;
  plain waiters should treat the step as indeterminate and restart it rather than re-attach.

### Kafka: one partition stops advancing and `Failed to dead-letter Kafka message …` repeats

- **Symptom:** `Failed to dead-letter Kafka message …@{offset}; trying again in …` at Error, over
  and over for the same message. Its partition stops advancing; the subscriber's other partitions
  keep going. Under early ACK only a message that cannot be parsed does this: it shows as
  `Failed to dead-letter unprocessable Kafka message …` followed by `Kafka subscriber failed for
  topic … retrying in …`, and the whole subscriber restarts until that message is buried.
- **Cause:** a message exhausted `MaxDeliveryAttempts` (or could not be parsed) and its produce to
  the dead-letter topic keeps failing — the topic does not exist with auto-create off, its ACL is
  missing, its partition is leaderless, the copy exceeds the broker's message cap. The library holds
  the partition on purpose: consuming on would let the next settlement commit past the message,
  losing it with no record (see [transport semantics](transport-semantics.md#kafka)).
- **Fix:** fix the dead-letter topic (create it, grant the ACL, size `message.max.bytes`, restore its
  leader); the log line names the remedy. The next attempt buries the message and the partition
  moves on, without a restart. The handler is not run again meanwhile, so raising
  `MaxDeliveryAttempts` does not help.

### RabbitMQ: startup warns about `MaxDeliveryAttempts`, or a poison message loops forever

- **Symptom:** a startup warning about delivery attempts, or a failing message that redelivers
  endlessly instead of dead-lettering.
- **Cause:** `MaxDeliveryAttempts` defaults to `0` (unlimited): a persistently failing message
  requeues forever rather than being silently dropped — deliberate for a durability-focused
  default, but it means poison protection is opt-in. Additionally, the broker does not count
  plain `basic.nack` requeues, so `MaxDeliveryAttempts` values above 2 need a TTL-retry
  dead-letter cycle to make attempts countable. Without one the cap is *clamped to 2* — the
  message is rejected on its second delivery rather than requeued forever, which is what the
  startup warning is telling you. Once a message carries `x-death` (it has been dead-lettered at
  least once), every further retry below the cap rejects **without** requeue so the cycle is what
  counts it — a plain requeue never advances `x-death`. The cap is judged before the handler
  runs too: a delivery whose previous attempt ended without a thrown exception (the process was
  killed mid-handler; the broker requeued it with `redelivered`) is dead-lettered without
  executing rather than crash-looping every replica.
- **Fix:** for production, set a positive `MaxDeliveryAttempts` **and** configure
  `DeadLetterExchange` (so capped-out messages are preserved, not dropped). `DeclareTopology`
  declares the dead-letter *wiring* (`x-dead-letter-exchange` on the worker and response queues),
  not the retry cycle: to make a cap above 2 reachable, declare a dead-letter queue with
  `x-message-ttl` that dead-letters back to the source exchange in your own topology. The cap
  then **terminates** that cycle: a message reaching it with `x-death` present is parked — copied
  to `ParkQueue` (or, without one, `DeadLetterQueue`) through the default exchange (bypassing the
  cycling exchange) and ACKed, or ACKed and dropped with an error log when neither is configured —
  instead of re-entering the cycle at its TTL rate forever. Prefer `ParkQueue` with a TTL-retry
  cycle: it is declared unbound, so it holds only parked messages, whereas `DeadLetterQueue` is
  bound to the dead-letter exchange and also collects a copy of every retry hop. A park the broker
  cannot route (the queue is missing, a `reject-publish` queue is full) fails under publisher
  confirms and is NACKed with requeue after the subscriber backoff, so it retries until the queue
  is fixed — watch for `Failed to park capped RabbitMQ delivery`. Otherwise keep
  `MaxDeliveryAttempts` at 2 or below and silence the warning. See
  [transport options](configuration.md#transport-options).
- **Quorum queues (RabbitMQ 4.x; the vhost's default queue type may make the worker queue one):**
  on RabbitMQ 4.0-4.2 the broker's own `delivery-limit` — 20 by default — also bounds these
  requeues, whatever `MaxDeliveryAttempts` says: past it the broker dead-letters the message, or
  **drops** it when no dead-letter exchange is set. From 4.3 a `basic.nack` requeue no longer counts
  toward that limit, so `MaxDeliveryAttempts = 0` really is unlimited there: set a positive cap.
- **Replaying a parked or dead-lettered message:** the copy keeps the original headers, `x-death`
  included, so a message republished into the worker queue as-is resolves its attempt from that
  count. The check before the handler is strict (`attempt > cap`): a copy whose count puts it
  exactly at the cap runs its handler **once more** and, if it fails, is parked; one past the cap
  (with `MaxDeliveryAttempts = 1`, every copy carrying `x-death`) is parked again without its
  handler running. Strip `x-death` (and the `AR-DeadLetter-*` headers)
  when replaying so the replay starts from attempt 1, or, for a durable flow, call
  `ResumeAsync(flowId)` instead of replaying its wake-up.
- **`MaxDeliveryAttempts = 1` in `AckAfterHandlerCompletes`:** a startup warning (durable-flow jobs
  ride the worker queue). Every delivery the broker requeues on its own — a flow handed back at host
  stop, a delivery prefetched but not yet started when host stop began, a channel closed under a
  running handler — comes back `redelivered`, resolves to attempt 2 and is rejected before its
  handler runs, so a flow's wake-up can be lost on a routine deploy. Use 2 or more (or 0).

### PostgreSQL or SQL Server: transport operations fail at once, naming a startup-DDL lock wait

- **Symptom:** after a deploy, the transport's publishes and claims fail immediately with an error
  (and a warning) saying its startup DDL could not take a lock within 5 s and will be retried in
  30–60 s.
- **Cause:** the store needed one-time table work — building a missing dequeue index, or the
  PostgreSQL `jsonb` → `text` conversion — and another session holds a conflicting lock (a
  long-running or idle-in-transaction writer, a manual `VACUUM`, an index rebuild, a bulk load).
  Each attempt waits at most 5 s, changes nothing, and latches a jittered retry window.
- **Fix:** find the holder (`pg_locks` joined to `pg_stat_activity`; `sys.dm_tran_locks` joined to
  `sys.dm_exec_sessions`) and end it, or build the index yourself ahead of the rollout
  (`CREATE INDEX CONCURRENTLY` / `WITH (ONLINE = ON)`). See
  [PostgreSQL upgrades](postgresql.md#upgrading-a-manually-managed-schema) and
  [SQL Server upgrades](sqlserver.md#upgrading-a-manually-managed-schema).

## Durable flows

### A flow is stuck `Running`

- **Symptom:** `GetStateAsync` reports `Running`, but nothing progresses.
- **Cause:** the worker job carrying the flow id dead-lettered (a retriable failure exhausted the
  transport's delivery attempts), or the owning process died and its execution lease has not
  expired yet. A run with `Attempts == 0` was never picked up: its wake-up is queued behind a busy
  worker, or was lost in transit (an early-ACK worker subscriber, a broker that dropped it).
- **Fix:** check the transport's dead-letter queue first — the DLQ entry is the alarm. Replay it
  (on RabbitMQ strip its `x-death` header first — see
  [above](#rabbitmq-startup-warns-about-maxdeliveryattempts-or-a-poison-message-loops-forever))
  or call `ResumeAsync(flowId)` to re-enqueue the run. After a crash, expect up to the crashed
  owner's `ExecutionLeaseDuration` — the value it was *running with*, which a later deployment may
  have changed — before another replica may take the run over; the redelivered wake-up waits for
  that persisted expiry on its own. See
  [what happens when things die](durable-flows.md#what-happens-when-things-die).

### A flow job fails with `DurableFlowLeaseContendedException`

- **Symptom:** a worker job for a flow retries (and may dead-letter) with *"could not acquire the
  execution lease and cannot be acknowledged as a duplicate"*.
- **Cause:** the wake-up found the execution lease held and waited, and either saw neither the
  lease come free nor proof of a live holder (the lease being renewed or taken over), or proved a
  live holder that is executing *this same job*. The engine never acknowledges a wake-up in either
  state — it may be the run's only one. The reason in the message says which case it is:
  *"the flow state store does not report leases"* — an application-owned `IFlowStateStore` that
  does not implement `ObserveLeaseAsync`, so a duplicate of a long-running execution cannot be
  recognized as one; *"although the store reports no holder"* — `ObserveLeaseAsync` kept reporting
  no lease while every acquire failed for this host's whole lease window, so the store's lease
  report and its acquire disagree (a store or decorator bug); *"neither changed nor became
  acquirable … past that expiry"* — the store still refuses the lease a full lease window after
  the expiry it reports, which points at clock skew between this host and the store (or a store
  bug); *"its persisted expiry lies further out than that budget lets one delivery wait"* — the
  expiry the store reports is more than `MaxLeaseContentionWait` (default 1 hour) away, which is
  either a deployment that really issues leases that long, or a store clock (or expiry column) far
  ahead of this host; or *"held by a live execution of this same worker job"* — the broker
  redelivered a job whose handler is still running because an in-flight ceiling lapsed under it
  (Pub/Sub `MaxTotalAckExtension`, RabbitMQ `consumer_timeout`, the SQS 12-hour visibility cap, a
  Kafka rebalance), and the transport cannot re-publish it delayed past the holder's lease.
- **Fix:** implement `ObserveLeaseAsync` in the custom store (and forward it from any decorator
  around a built-in one); fix time synchronization; raise `MaxLeaseContentionWait` when leases
  longer than it are intended; for the same-job case, keep a single in-process wait shorter than
  the broker's in-flight ceiling (`DurableFlowOptions.MaxInProcessParkDuration`) or raise the
  ceiling. The redelivered job completes the run once
  the lease is free — a dead-lettered one needs a replay or `ResumeAsync(flowId)`. See
  [lease contention](durable-flow-state-stores.md#lease-contention-and-deployments-that-change-the-lease-duration).

### A flow logs a `LedgerSizeWarningBytes` warning

- **Symptom:** `Durable flow {id} ledger is roughly N bytes over K step(s), past the … threshold`,
  once and then again each time the size doubles. N is the size the store measured for the write —
  the bytes its `MaxStateBytes` cap judges.
- **Cause:** step results (and values) accumulate in the ledger, and every checkpoint rewrites the
  whole ledger — a run of N similar steps serializes about N²/2 step-results over its lifetime and
  eventually hits the store's `MaxStateBytes` cap.
- **Fix:** keep large results out of the ledger (persist them yourself and pass references),
  partition a long history into child flows, or — if the sizes are expected — raise
  `DurableFlowOptions.LedgerSizeWarningBytes` (set `null` to disable). Read what the workload
  actually pays off the `asyncresponse.flow_state.checkpoint.size` histogram (its sum is the
  cumulative bytes serialized, see [observability](observability.md#instruments)) before moving a
  budget. The DynamoDB store defaults the threshold to 256 KiB, under its 350 KB `MaxStateBytes`
  (headroom under DynamoDB's 400 KB item cap). A default threshold at or above a store's
  `MaxStateBytes` is lowered to three quarters of the cap; one you set there is refused at startup,
  because it could never fire before the cap. See
  [ledger growth](durable-flows.md#storage-where-flow-state-lives).

### Every attempt of an awaited step fails with an `OnRecovery` error

- **Symptom:** a flow never gets past its first `AwaitStepAsync`; each delivery throws
  `InvalidOperationException` naming a payload type and `OnRecovery`, and the run eventually
  dead-letters (or, on the in-memory transport, is dropped after its retry budget).
- **Cause:** durable flows register lost-subscriber recovery callbacks on *every* awaited step, and
  a payload that does not override `IAsyncResponsePayload.OnRecovery()` cannot be classified when
  it arrives with no live waiter — so waiter creation fails fast rather than guessing. Every
  channel enforces this, the in-memory one included.
- **Fix:** override `OnRecovery()` on the payload — terminal success → `Resume`, terminal failure
  → `Fail`, progress/checkpoint payloads → `KeepWaiting` (which is what keeps a progress message
  from consuming the registration the terminal response still needs). See
  [recovery.md](recovery.md).

### The Cosmos DB store throws `cannot run on this account configuration`

- **Symptom:** the host fails to start with an `InvalidOperationException` starting
  `The Cosmos DB durable-flow store cannot run on this account configuration:` and naming
  `its reads run at … consistency` and/or `the account accepts writes in N regions`. In a process
  that does not run the hosted services the same exception comes from the store's operations
  instead — `GetStateAsync`, `ResumeAsync`, every worker job — while `StartAsync` still returns
  a flow id (it publishes first and tolerates store faults afterwards): look for its
  `start job is published but the starter could not write the ledger` warning and for start jobs
  in the dead-letter queue.
- **Cause:** the store acknowledges deliveries on reads it needs to be current, and takes
  execution leases through ETag-fenced writes. Neither holds below Session consistency or across
  several write regions, so the store refuses the configuration instead of running without the
  guarantee.
- **Fix:** run the account (or the `CosmosClient`'s `ConsistencyLevel`) at Session or Strong, and
  use an account with a single write region. Against the **emulator**, whose account default is
  Eventual, set `CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration = true` for development
  and tests only. See
  [account requirements](durable-flow-state-stores.md#account-requirements).

### Flow state exceeds the store's size limit

- **Symptom:** a checkpoint fails with `FlowStateTooLargeException` naming the flow, its state size,
  and the limit.
- **Cause:** step results and values-bag entries are persisted in the flow ledger; large payloads
  grow the state past the store's `MaxStateBytes` cap.
- **Fix:** keep large payloads in your own storage and pass **references** (ids, URIs) through
  steps instead of the data itself. See
  [where flow state lives](durable-flows.md#storage-where-flow-state-lives).

## Trimming / Native AOT

### A trimmed app fails serialization, naming a type and a registration call

- **Symptom:** in a trimmed/Native AOT app, serializing a payload/flow input fails with an error
  telling you which type is unregistered and which call to make.
- **Cause:** the trimmed app removes the reflection serializer link; payload types need
  source-generated JSON metadata.
- **Fix:** add the type to your `JsonSerializerContext` and register it once at startup with
  `AsyncResponseJsonSerialization.RegisterResolver(MyAppJsonContext.Default)`. See
  [what you do in a trimmed / Native AOT app](aot.md#what-you-do-in-a-trimmed--native-aot-app).

## Contributing

### The build fails with `RS0016` / `RS0017` after adding a public member

- **Symptom:** a clean-looking change fails the build with public-API analyzer diagnostics.
- **Cause:** every package tracks its public surface with `Microsoft.CodeAnalysis.PublicApiAnalyzers`;
  new public members must be recorded in that package's `PublicAPI.Unshipped.txt`.
- **Fix:** apply the IDE's "Add to public API" code fix, or run `dotnet format analyzers`. This is
  the API-review gate, not a broken build. See
  [CONTRIBUTING.md](../CONTRIBUTING.md#public-api-changes).
