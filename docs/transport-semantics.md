# Transport semantics

All ten broker transports implement the same delivery contract — a safe ack-after-handler
default, opt-in early ACK behind a bounded in-process queue, a bounded shutdown drain, and
dead-lettering (or an explicit delegation to the broker's native mechanism). Each transport maps
that contract onto its broker's own settlement model, so *what an ACK is*, *who counts delivery
attempts*, *where poison messages go*, and *what shutdown waits for* differ per transport — an
offset commit is not a peek-lock settle, and a visibility timeout is not a row lease. This page is
the single reference for those differences, derived from each transport's source rather than from
broker documentation.

Per-option defaults and registration syntax live in the
[configuration guide](configuration.md#transport-options); this page covers behavior.

## Identical everywhere

These hold for every transport in the matrix:

- **Ack mode default.** Every subscriber options type has
  `AckMode = <Transport>AckMode.AckAfterHandlerCompletes`. Early ACK is opt-in via the same
  method on all ten:
  `UseAckAfterEnqueue(backgroundWorkerCount, backgroundQueueCapacity, backgroundDrainTimeout = null)`
  — both counts must be explicit positive values; there are no defaults to fall into.
- **Early ACK on the worker queue is vetoed at startup.** Durable-flow wake-ups ride the worker
  queue and rely on broker redelivery for crash recovery, so a crash after an early ACK but
  before execution strands the run as `Running` with nothing left to wake it (see
  [durable flows — what happens when things die](durable-flows.md#what-happens-when-things-die)).
  Startup throws for `WorkerSubscriber` early ACK unless
  `DurableFlowOptions.AllowEarlyAckWorkerSubscriber = true` accepts the risk. `ResponseSubscriber`
  early ACK only logs a startup warning: it makes response delivery at-most-once — a crash after
  the ACK destroys the broker's only copy, the waiter times out, and a durable flow restarts the
  timed-out step and re-sends its request (idempotent triggers required, as the recovery contract
  already demands). Nothing strands.
- **A job is done when its method has returned.** Disposing the job's DI scope comes after that and
  cannot change it: a service that throws while it is disposed is logged at Error, and the job is not
  repeated. So work that a service saves in `Dispose` has to be saved in the method instead. A job
  that failed reports its own exception, not the disposal's.
- **`OnBackgroundFailure`.** Every subscriber options type exposes
  `Func<<Transport>BackgroundFailureContext, ValueTask>? OnBackgroundFailure`, invoked when a
  handler fails after the message was already settled (see the
  [context table](#what-onbackgroundfailure-receives)).
- **The background queue outlives a reconnect.** The early-ACK dispatcher belongs to the hosted
  service, not to one connect-and-consume attempt, and only the host stopping drains it. A routine
  receive-loop fault (a claim timeout, a deadlock victim, a broker blip) rebuilds the connection
  while already-ACKed work keeps running.
- **`BackgroundDrainTimeout` = 20 s, split three to one.** The maximum wait for queued and running
  background handlers while a hosted subscriber stops. Every transport spends three quarters on the
  handlers and reserves one quarter for the entries still queued when that lapses. Kafka, RabbitMQ,
  Redis, NATS and the database transports dead-letter them and report each through
  `OnBackgroundFailure`. The stop itself does this (every background worker may be stuck in a long
  handler) and writes each copy *before* awaiting the callback, so a slow callback cannot hold back
  the only durable record. SQS, Azure Service Bus and Google Pub/Sub cannot dead-letter a message
  the broker already forgot, so there the stop reports each still-queued entry through
  `OnBackgroundFailure`. Whatever the reserve does not cover is logged at Error with its count — it
  is lost at process exit.
- **`HostShutdownTimeout` = 30 s.** A mirror of `Microsoft.Extensions.Hosting`
  `HostOptions.ShutdownTimeout` (whose default is also 30 s). Startup validation sums the
  transport's worst-case shutdown spend and **throws `InvalidOperationException`** if it exceeds
  this mirror, because a drain truncated by the host silently loses already-ACKed work. The check
  runs for early-ACK subscribers on every transport, and in both ack modes on Azure Service Bus,
  SQS and Google Pub/Sub (whose ack-after-handler stop also spends `ShutdownTimeout`). When
  **both** subscribers use early ACK, every transport sums both roles' spends: the host stops
  hosted services one after another (`HostOptions.ServicesStopConcurrently = false` by default).
  Hosted services registered after them spend from the same budget, which validation cannot see. Equality passes; set the mirror to `null` only when the budget is
  validated externally.
  A durable flow's awaited step also goes by it: once the host has begun to stop, it waits for its
  answer for a sixth of this value, five seconds at most, before it hands its wait over. On RabbitMQ
  and Google Pub/Sub, and under early ACK, that is also at most half of the time the transport's own
  stop leaves a running worker handler; where it leaves none, the wait is handed over at once.
- **Drain is a bounded wait, not a cancellation.** On stop the dispatcher closes the queue and
  waits up to the handler share of `BackgroundDrainTimeout` for the queued and in-flight handlers
  to finish naturally. Only then is cancellation signalled to whatever still runs and a warning
  logged ("already ACKed work may be interrupted by host shutdown"). In ack-after-handler mode
  there is nothing ACKed-but-unprocessed to drain: the subscriber starts nothing new and waits for
  the handler it is running, which takes no token and so is not interrupted by the stop. RabbitMQ
  waits, bounded, so that the handler's ACK lands before the channel closes, and Google Pub/Sub
  waits, bounded, for its running handlers before it stops the client; Kafka waits for detached
  handlers still in their partition's current assignment (and commits their offsets); on every
  other transport only the handler's return or the host's budget ends the wait (see their notes).
  The early-ACK sum does not cover that last wait: a response handler still running at stop can use
  up the budget before an early-ACK worker subscriber, which is stopped after it, drains its queue.
- **A host-stop hand-back is a stop, not a failure.** When the host begins stopping, a durable
  flow waiting in process, on a timer or for a remote response, is normally *handed over*:
  checkpointed, an immediate wake-up published, its delivery acknowledged. When that cannot happen —
  the publish failed, the wait began on a host already stopping, or a lease-contention wait is cut
  short by the stop — the delivery is handed back instead (`DurableFlowInterruptedException`). The
  host fires `ApplicationStopping` *before* it stops any hosted service, so this arrives while the
  subscriber's own token is still live; every ack-after-handler dispatcher recognizes it by type
  and hands the delivery back for redelivery — never counted as a failure, retried or
  dead-lettered:

  | Transport | Ack-after-handler hand-back |
  |---|---|
  | RabbitMQ, Kafka, Redis, Service Bus, database transports | left unsettled (lock/lease lapses, or the channel close requeues) |
  | NATS | NAKed with no delay, for a live peer |
  | SQS | visibility shortened to `HostShutdownTimeout` when `VisibilityTimeout` is longer |
  | Google Pub/Sub | held, then NACKed once when its client stops |

  The redelivery still spends a delivery attempt wherever the broker or store counts them, so a
  hand-back at the attempt cap is dead-lettered on redelivery without running (on Service Bus
  only against the entity's own `MaxDeliveryCount`). Under early ACK the broker has already
  forgotten the message: where the transport can dead-letter (Kafka, RabbitMQ, Redis, NATS and
  the database transports) the hand-back is copied to the dead-letter destination with a reason
  starting `handed_back_after_commit` — replaying it is safe, the run resumes from its checkpoint —
  then logged as a Warning and reported through `OnBackgroundFailure`. When no copy is written (no
  destination configured, or the write failed) — and always on Azure Service Bus, SQS and Google
  Pub/Sub — it is logged at Error: the wake-up is lost unless the report records it, so resume the
  flow explicitly. Application code must never throw `DurableFlowInterruptedException` itself.
- **Worker intake stops at `ApplicationStopping`.** When the host registers
  `IHostApplicationLifetime`, every worker subscriber — except Google Pub/Sub in
  `AckAfterHandlerCompletes`, which keeps starting deliveries until its own stop — takes no new
  delivery from `ApplicationStopping` on, so the wake-ups a stopping host's hand-overs publish go
  to a live replica instead of coming straight back. A delivery already received but not started
  is handed back without running: left unacknowledged on RabbitMQ, Kafka and Redis; made visible
  again on SQS; abandoned on Service Bus; NAKed with no delay on NATS and the database transports;
  NACKed at client stop on Pub/Sub. Without a registered lifetime, the first hand-back is the stop
  signal. Response subscribers are never gated and keep serving waiters. The gate cannot tell a
  flow wake-up from a plain job: on a single replica, or when the whole fleet stops, queued worker
  jobs wait for the next start — a request waiting on one times out, and a recoverable request's
  response is recovered once the job runs.

## Legend

- **ack-after-handler / early ACK** — the two `AckMode` values
  (`AckAfterHandlerCompletes` / `AckAfterEnqueue`).
- **broker / store / in-process / native** — who counts delivery attempts: the broker's own
  delivery metadata, the transport's queue table/collection, the package's retry loop, or the
  broker's redrive/dead-letter policy with no app-level counter at all.
- **declared / delegated** — whether the package provisions the dead-letter destination
  (`CreateTopics`/`CreateStreams`/`CreateQueues`/`DeclareTopology`/DDL) or expects
  infrastructure to own it.
- **drain** — `BackgroundDrainTimeout` (20 s default); **+ close 5 s** — the transport also
  spends its `ShutdownTimeout` (5 s default) on a bounded close/join, and startup validation
  counts it against `HostShutdownTimeout` (twice for RabbitMQ, and for Service Bus with lock
  renewal on). Transports without the close component have no `ShutdownTimeout` option.
- **—** — not applicable to that transport.
- Unqualified option names are per-subscriber (`WorkerSubscriber.` / `ResponseSubscriber.`);
  `MaxDeliveryAttempts` defaults to 5 with `0` = unlimited unless the row says otherwise.

## The matrix

| Transport | Ack semantics (default mode) | Attempt counting | Dead-letter destination | After a failure post-early-ACK | Shutdown drain budget | Lock/lease renewal |
|---|---|---|---|---|---|---|
| **AzureServiceBus** | peek-lock: complete on success; on failure keep the lock for `RedeliveryDelay` 5 s, then abandon | broker `DeliveryCount`; dead-letter at `MaxDeliveryAttempts` (`0` = defer to the entity's `MaxDeliveryCount`) | native dead-letter subqueue (nothing to declare) | log + `OnBackgroundFailure`; no DLQ write possible | drain + close 5 s (last settlement and renewal-task join, then receiver close; validated in both ack modes — two `ShutdownTimeout` terms with renewal on, one with it off) | `LockRenewalInterval` 10 s, on by default; `null` disables |
| **GooglePubSub** | streaming pull: ACK on success, NACK on failure | native — subscription retry policy + `DeadLetterPolicy` `maxDeliveryAttempts`; no app counter by design | subscription `DeadLetterPolicy` (delegated) | log + `OnBackgroundFailure`; no DLQ write possible | drain + close 5 s (subscriber-client stop; validated in both ack modes) | — (the Pub/Sub client manages the ack deadline) |
| **Kafka** | manual offset store, auto-committed every `OffsetCommitInterval` 5 s; offsets cannot NACK one message | in-process retries with backoff (100 ms → 5 s); counted per process delivery — a restart before the commit resets the count | `{topic}.deadletter` (or one `DeadLetterTopic`); declared by `CreateTopics` (default on) | retried in-process, then produced to the DLQ topic + log + `OnBackgroundFailure` | drain only | — (stay under `max.poll.interval.ms` instead) |
| **MongoDB** | claimed document: delete on success, reschedule after `RedeliveryDelay` 5 s on failure | store — the `findOneAndUpdate` claim increments the attempt | `deadletter` logical queue in the same collection; `DeadLetterEnabled` default on, optional `DeadLetterRetention` | DLQ document + log + `OnBackgroundFailure` | drain + close 5 s (change-stream listen join) | automatic fenced renewal at `LockTimeout`/3 (server-clock `$$NOW`, `lock_id` fence) |
| **NATS** | JetStream explicit ack: ACK on success, NAK + `RedeliveryDelay` 5 s on failure | broker `NumDelivered`; at `MaxDeliveryAttempts` the message is dead-lettered and settled — including one whose earlier attempts never settled, refused before execution | `{prefix}.transport.deadletter` subject/stream (capped at `DeadLetterStreamMaxMessages` 100,000); declared by `CreateStreams` (default on) | published to the DLQ subject + log + `OnBackgroundFailure` | drain only | automatic in-progress heartbeat every `AckWait`/3 across the in-flight batch (not configurable) |
| **PostgreSQL** | claimed row: delete on success, reschedule after `RedeliveryDelay` 5 s on failure | store — the `FOR UPDATE SKIP LOCKED` claim increments `attempts` | `deadletter` logical queue in the same table; `DeadLetterEnabled` default on, optional `DeadLetterRetention` | DLQ row + log + `OnBackgroundFailure` | drain + close 5 s (LISTEN task join) | automatic fenced renewal at `LockTimeout`/3 (`lock_id` fence) |
| **RabbitMQ** | per-delivery `basic.ack`; `basic.nack` + requeue on failure | broker: a quorum queue's delivery count, else `x-death` header + `redelivered` flag, judged before the handler runs; **`MaxDeliveryAttempts` default `0` = unlimited**; on a classic queue values > 2 need a TTL-retry DLX cycle (see notes) | optional `DeadLetterExchange` (default `null` → exhausted messages are **dropped**); declared when set and `DeclareTopology` is on; a message capped after riding the DLX cycle is parked in `ParkQueue` (else `DeadLetterQueue`) | published to the `DeadLetterExchange` when configured + log + `OnBackgroundFailure`; a copy that returns through the DLX and fails again is parked instead | drain + close 5 s ×2 (consumer cancel, then channel/connection close) | — (unacked deliveries hold no expiring lock) |
| **Redis** | consumer group: `XACK` on success; a failed entry stays in the PEL and is reclaimed after `PendingMessageMinIdleTime` 30 s | broker — PEL delivery count (`XPENDING`) + 1 at claim; at `MaxDeliveryAttempts` the entry is dead-lettered + `XACK`ed | `{prefix}:transport:deadletter` stream (`XADD` auto-creates it; trimmed at `DeadLetterStreamMaxLength` 100,000); `DeadLetterEnabled` default on | `XADD` to the DLQ stream + log + `OnBackgroundFailure` | drain only | automatic idle-reset heartbeat (`XCLAIM … JUSTID`, no delivery-count bump) every `PendingMessageMinIdleTime`/3 while an entry is in flight (not configurable) |
| **SQS** | visibility settle: delete on success; failure lets the visibility timeout lapse (or shortens it to `RedeliveryDelay`) | native `ApproximateReceiveCount` + redrive `maxReceiveCount`; no app counter by design | native redrive DLQ; delegated — or declared by `CreateQueues` (default **off**): `{queue}-dlq` + `MaxReceiveCount` 5 | log + `OnBackgroundFailure`; no DLQ write possible | drain + close 5 s (last settlement and visibility-renewal join — spent with renewal off too; validated in both ack modes) | opt-in `VisibilityRenewalInterval` (default off) |
| **SqlServer** | claimed row: delete on success, reschedule after `RedeliveryDelay` 5 s on failure | store — the `UPDLOCK/READPAST` claim increments `attempts` | `deadletter` logical queue in the same table; `DeadLetterEnabled` default on, optional `DeadLetterRetention` | DLQ row + log + `OnBackgroundFailure` | drain only | automatic fenced renewal at `LockTimeout`/3 (`lock_id` fence) |

## Delayed delivery (`IDelayedWorkerTransport`)

Delayed worker jobs — `EnqueueWorkerAsync(..., delay)` and the wake-ups behind suspended
durable-flow timers — are a per-transport capability. Envelopes carry their absolute due time
(`NotBeforeUtc`); the shared worker-job executor re-publishes any early delivery for the
remainder, which is how capped transports chunk long delays with no transport-specific code. Any
single delay is capped at 3,650 days.

| Transport | Native delayed delivery | Per-hop cap | Mechanism / caveats |
|---|---|---|---|
| **InMemory** | ✅ | ~49.7 days (chunked) | `TimeProvider` timer wheel; the per-hop cap is the .NET timer ceiling (virtual-clock aware in tests); delayed jobs die with the process, logged at shutdown; at most `DelayedJobCapacity` (4096) held at once — external publishers wait, in-job publishes are rejected |
| **AzureServiceBus** | ✅ | — | scheduled messages (`ScheduledEnqueueTime`); broker-held, survives restarts |
| **SQS** | ✅ | 15 min (chunked) | `DelaySeconds`; standard queues only — a FIFO worker queue advertises no delay capability (`MaxPublishDelay` = zero), so flow timers wait in process and a delayed enqueue fails fast at publish |
| **PostgreSQL** | ✅ | — | insert with `available_at = now() + delay` (database clock); pickup latency ≤ `EmptyPollDelay` |
| **SqlServer** | ✅ | — | insert with `available_at = SYSUTCDATETIME() + delay`; pickup latency ≤ `EmptyPollDelay` |
| **MongoDB** | ✅ | — | insert stamps `available_at` server-relative (`$$NOW + delay`) via an atomic upsert pipeline, so client clock skew cannot shift it; an insert due more than a second out does not wake the queue's change-stream watchers; pickup latency ≤ `EmptyPollDelay` |
| **Kafka, RabbitMQ, GooglePubSub, Redis, NATS** | — | — | no native mechanism; flow timers wait in process under the lease, and a bare delayed enqueue throws with guidance |

## What `OnBackgroundFailure` receives

Each transport reports the failure with its own context type — the broker-native coordinates of
the already-settled message plus the handler exception:

| Transport | Context type | Fields |
|---|---|---|
| AzureServiceBus | `AzureServiceBusBackgroundFailureContext` | queue, subscriber role, sequence number, message id, correlation id, body, application properties, exception |
| GooglePubSub | `GooglePubSubBackgroundFailureContext` | subscription id, subscriber role, the full `PubsubMessage` (+ message id), exception — no correlation id property |
| Kafka | `KafkaBackgroundFailureContext` | topic, consumer group, subscriber role, partition, offset, correlation id, exception |
| MongoDB | `MongoDbBackgroundFailureContext` | queue, subscriber role, attempt, correlation id, exception |
| NATS | `NatsBackgroundFailureContext` | subject, consumer, subscriber role, `NumDelivered`, correlation id, exception |
| PostgreSQL | `PostgreSqlBackgroundFailureContext` | queue, subscriber role, attempt, correlation id, exception |
| RabbitMQ | `RabbitMqBackgroundFailureContext` | queue, subscriber role, exchange, routing key, delivery tag, the message (`Body`, `Headers`, and `BasicProperties` with message id and correlation id), exception |
| Redis | `RedisBackgroundFailureContext` | stream, consumer group, subscriber role, entry id (`MessageId`), correlation id, exception |
| SQS | `SqsBackgroundFailureContext` | queue, subscriber role, message id, receive count, correlation id, body, message attributes, exception |
| SqlServer | `SqlServerBackgroundFailureContext` | queue, subscriber role, attempt, correlation id, exception |

Azure Service Bus, SQS and Google Pub/Sub write no dead-letter copy of a settled message, so there
this report holds the only one left: publish its body and properties to a queue of your own to keep the
job. The body is your application's own data and may be sensitive, so keep it out of logs.

## Notes per transport

Only what needs more than a table cell. The shared hand-back, intake-gate and drain rules above
are not repeated here except where a transport differs.

### Azure Service Bus

- **One message at a time in ack-after-handler mode (worker).** Service Bus locks — and, when a
  lock lapses, counts — every message a receive hands over, so a batch would let a
  process-killing handler spend its batch-mates' `DeliveryCount` and keep them locked while idle
  peers wait. `MaxMessagesPerReceive` applies to early ACK and to the response subscriber, whose
  handler is not always short: a response whose waiter is gone runs that correlation's recovery
  callbacks inline, retries included, so with `ResponseSubscriber.LockRenewalInterval = null` slow
  callbacks can let the locks of the batch-mates behind them lapse and a peer runs those callbacks
  too (callbacks are at-least-once by contract; keep renewal on where they can be slow).
- **Host stop.** From `ApplicationStopping` the worker subscriber stops receiving, and a batch
  received as the stop began is abandoned rather than dispatched (under early ACK, never completed
  first). A delivery the engine hands back is left locked, not abandoned.
- **A failed message waits `RedeliveryDelay` (5 s) for its next delivery.** Service Bus has no delayed
  abandon: an abandoned message is available again at once, so without the pause a dependency that is
  down for a second would take every message it touches through all its attempts. The subscriber keeps
  the failed message locked, goes on with the next one, and abandons it when the delay is over; `0`
  abandons at once. At the defaults a message survives an outage of its handler's dependency of about
  20 s (five attempts, 5 s apart). The wait always ends a second before the lock does, so a delay longer
  than the queue's `LockDuration` (60 s by default) is cut to that; startup rejects 5 minutes or more. A
  stop abandons the waiting messages at once, and a process that dies while they wait costs them the
  same one attempt when their locks lapse. Once 250 messages wait, the subscriber logs a Warning and
  receives nothing until one of them is due. A waiting message also keeps its prefetch credit, so with a
  `PrefetchCount` above 0 at most a third of the window waits (rounded up, and none with a window of 1),
  and any other failed message is abandoned at once. The AMQP library tells Service Bus of free places
  only once two thirds of the window are settled: with more waiting, the subscriber would receive nothing.
  Leave `PrefetchCount` at 0 where every failed message is to wait.
- **Lock renewal.** `LockRenewalInterval` (10 s) renews the peek-lock of the
  message in the handler, so slow handlers do not hit `MessageLockLostException` redeliveries of
  already-processed messages
  ([troubleshooting](troubleshooting.md#azure-service-bus-messagelocklostexception-redeliveries-of-already-processed-messages)).
  It must be under 5 minutes (the `LockDuration` maximum; Azure's default is 60 s) and is ignored
  in early ACK. The renewal is not ended by the host stop — a running handler keeps its lock until
  it returns — while messages of the batch that never started are abandoned so a peer takes them
  at once. A renewal that fails, or that the namespace has not answered after one interval, is logged
  and repeated after about a second, a little later each time, while processing continues; an attempt
  and the pause after it each take at most half of what is left of the lock, so another one always fits.
  A lock reported lost
  (`MessageLockLost`) is logged once and not renewed again. Renewing goes on until the message's
  Complete or DeadLetter has gone through, so a slow one does not let a finished job run again; a failed
  handler ends it at once. A renewal failing behind a settlement is logged at Debug.
- **Shutdown budget.** A stop settles the message in hand and joins the renewal (one
  `ShutdownTimeout`), then abandons the messages waiting for their retry and closes the receiver
  (another one), so in ack-after-handler mode `HostShutdownTimeout` must fit `2 × ShutdownTimeout`
  with renewal on and `1 ×` with `LockRenewalInterval = null`, where all of these share one; in early
  ACK it must fit `BackgroundDrainTimeout + ShutdownTimeout` (a Complete still in flight, the hand-back
  of unstarted messages and the close share that one term). A call the namespace does not answer in
  that time is left running and logged as a Warning, or an Error under early ACK, and the stop goes on:
  under early ACK to the drain and its reports. The close is bounded the same way when a failed
  subscriber is restarted.
- **Publish retries** cover throttling and communication faults (`PublishMaxAttempts`, 3). A send that
  gets no answer is not retried. Through the client the transport creates from `ConnectionString` it is
  given up after 60 s, about one try of the SDK, with a `TimeoutException`; the message may have been
  accepted all the same. So a namespace that does not answer holds a publish for about a minute, and a
  flow start, which repeats a failed publish up to four times, for about four. A `ServiceBusClient` you
  register is not cut short: at the SDK's defaults (four tries of 60 s) the same takes about 4 and 16
  minutes there. To fail sooner, register
  your own `ServiceBusClient` with other `ServiceBusRetryOptions`.
- **Publishing in the caller's transaction.** A send inside a `TransactionScope` enlists in it, which
  Service Bus allows only at isolation level `Serializable` (a scope's default) and only while nothing
  else takes part: next to a database the send, the database call or the commit fails. Complete the
  scope before you publish, or suppress the transaction around the publish
  (`TransactionScopeOption.Suppress`).
- **In-flight ceiling with renewal off.** The worker transport then advertises the 5-minute
  `LockDuration` maximum to the durable-flow engine — only an upper bound, since the transport
  never reads the entity's real `LockDuration` (60 s by default) — and the worker subscriber warns
  at startup.
- `PrefetchCount` (default 0) buffers locked messages the renewal heartbeat never reaches. In
  ack-after-handler mode keep `PrefetchCount × handler latency` well under `LockDuration`, or
  leave it at 0; in early ACK the buffer ages the same way while the background queue is
  saturated, so keep it at 0 or well under what the workers drain within one `LockDuration`.
  Startup warns when it is positive in either mode.
- In early ACK the receive loop waits for background-queue capacity before receiving, so
  queue-full abandons cannot burn `DeliveryCount` in steady state.
- Every abandon burns broker `DeliveryCount`, which also counts toward the *entity's*
  `MaxDeliveryCount`. `MaxDeliveryAttempts = 0` disables the package-level dead-letter decision
  and leaves poison handling entirely to that broker policy.
- Queue names are compared case-insensitively in the worker/response and reply-target collision
  guards: Service Bus entity names are case-insensitive, so `Jobs` and `jobs` are one entity.
- A message the transport cannot project — `ServiceBusReceivedMessage.Body` throws
  `NotSupportedException` for an AMQP **Value** or **Sequence** body, which JMS and raw AMQP
  producers send — is dead-lettered on its own with reason `AsyncResponseUnsupportedBody`; the rest
  of the batch is unaffected. If that dead-letter fails, the lock lapses and the broker redelivers.
- Dead-letter descriptions are truncated to 4,096 characters: Service Bus rejects a longer one
  client-side with `ArgumentOutOfRangeException`, which would otherwise leave the message
  un-dead-letterable until the entity's own `MaxDeliveryCount`.

### Google Pub/Sub

- The transport intentionally has no `MaxDeliveryAttempts` and no library-managed dead-letter:
  attempts and dead-lettering are the subscription's `RetryPolicy` and `DeadLetterPolicy`,
  configured in GCP (startup always logs a reminder: the transport never reads the subscription, so
  the Warning appears even when both policies are configured). A failed handler
  NACKs and Pub/Sub redelivers per those policies.
- **A pull error the SDK gives up on replaces the client.** The SDK rides out network blips and
  transient errors such as `UNAVAILABLE` by itself. One it does not retry (permission denied,
  subscription deleted, credentials refused) ends that client, and the subscriber builds a new one
  on its backoff (`SubscriberRetryBaseDelay` → `SubscriberRetryMaxDelay`) — with handlers still
  running, after about one `ShutdownTimeout`. Those handlers run on, but their ACK has no client
  left to carry it, so Pub/Sub redelivers their messages, possibly while they still run. The SDK
  reports its own error only once the last of them has returned: the first Warning says that the
  client ended, a later one why. A client that ends without any error is replaced the same way. A pull
  the server refuses with `CANCELLED` ends nothing: left to itself the SDK would take that answer for its
  own stop and never pull again, so the transport reports it to the SDK as `UNAVAILABLE`, which it
  retries, and the handlers running meanwhile keep their leases and their ACKs.
- In early ACK, streaming-pull flow control is bounded to `BackgroundQueueCapacity`
  (`maxOutstandingElementCount`), and a full background queue **parks the delivery callback until
  capacity frees instead of NACKing** — a queue-full NACK would burn a `DeadLetterPolicy` attempt
  on a healthy, never-executed message. A NACK is returned only when the enqueue fails during
  shutdown/dispose. From `ApplicationStopping` the early-ACK worker acknowledges nothing new: the
  streaming pull cannot stop short of the client stop, so each delivery arriving then — and any
  parked in the queue-full wait — is **held unstarted** and handed back with the client stop, at
  the cost of one `DeadLetterPolicy` attempt each.
- The ack-after-handler worker is not gated at `ApplicationStopping`: it keeps starting deliveries
  until its own stop (holding every delivery after the first hand-back would cost non-flow jobs an
  attempt each).
- **Stop in ack-after-handler mode drains first, then stops the client.** The subscriber waits for
  the running handlers for up to `BackgroundDrainTimeout` — shortened to what
  `HostShutdownTimeout` still leaves after `ShutdownTimeout`, measured from `ApplicationStopping`
  because hosted services stop one after another — and only then stops the client
  (`NackImmediately`, bounded by `ShutdownTimeout`). The response subscriber stops first, so when
  the worker subscriber uses early ACK its wait is also shortened by that worker's stop path
  (`ShutdownTimeout + BackgroundDrainTimeout`), whose jobs Pub/Sub could not redeliver; at the
  default timeouts nothing is left, and a response handler still running is redelivered unless
  `HostShutdownTimeout` is raised. The SDK's stop hands every message still in
  leasing back at once for any timeout under its 30-second hard-stop window, dropping the eventual
  ACK of a handler still running, so it must come second. A handler parked on an awaited
  durable-flow response hands its wait over within five seconds of `ApplicationStopping` and does not
  hold the drain up.
- **The client stop is bounded by the package, not the SDK.** The SDK's `StopAsync` completes only
  once every handler it started has returned — its `ShutdownOptions.Timeout` only decides when it
  cancels their token, and the ingress takes none. The subscriber therefore waits at most
  `ShutdownTimeout` for it and then abandons the stop with a Warning naming the handlers still
  running; their messages were already handed back, so unlike SQS and Service Bus (which keep
  renewing the lock until the handler ends) Pub/Sub may redeliver one to a peer while the
  original handler keeps running for the rest of the process's life. Without the bound, one such
  handler held the stop for the whole host budget and the hosted services stopped after it (the
  worker subscriber, stopped after the response subscriber) got none.
- **Deliveries arriving during the drain, and hand-backs, are held — not NACKed.** An immediate
  NACK would be redelivered straight back to the still-running stream, looping through the
  `DeadLetterPolicy`'s attempts. Held deliveries keep their flow-control slots, so the pull stalls
  once the slots are full; each handler finishing during the drain frees a slot the pull refills
  with a delivery that is then held. Each held delivery costs one `DeadLetterPolicy` attempt (plus
  the `RetryPolicy` delay) when the client stop hands it back — at most one refill per slot freed,
  per replica stop. Size `MaxOutstandingMessages` (default 1,000) and the policy's
  `maxDeliveryAttempts` for rolling deploys accordingly.
- Reply targets name the correlation attribute (`correlationIdAttribute`) a remote producer must
  set. A correlation id over the 1,024-byte attribute-value limit is published without the
  attribute (the worker path reads the id from the body).

### Kafka

- **Redelivery is in-process.** Kafka offsets cannot NACK a single message, so a failing handler is
  retried with backoff (`HandlerRetryBaseDelay` 100 ms → `HandlerRetryMaxDelay` 5 s) up to
  `MaxDeliveryAttempts`, and its partition waits while it retries. Attempts are counted per process
  delivery: a consumer restart before the offset commit resets the count. The message that
  exhausts its attempts is produced to the dead-letter topic with failure-detail headers and its
  offset stored, so the partition keeps moving. Two failures do not count as attempts. One is a durable
  flow's wake-up that finds the flow still running on another replica, on this same message. A
  rebalance during a long flow causes that. The message is the last copy of the wake-up, so it stays,
  its partition waiting with it, and is tried again until the flow has ended or the other replica's
  lease has lapsed. The other one is a refused response.
- **A response the channel refuses.** For a while after an outage a channel cannot tell a waiter that is
  gone from one that is still on its way back, and refuses a response that nobody takes
  (`RecoveryStateUnconfirmedException`). The response subscriber then does not count a failed attempt
  for up to four minutes. It tries the response again where it is for about ten seconds, and after that
  from the end of its partition, so that the responses behind it do not wait: it writes the same record
  once more, to the same partition, with one more header (`asyncResponsePutBack`), and commits this one.
  That can happen several times, every ten seconds at most. Under early ACK it frees the background
  worker. What follows from it:
  - the response comes after later ones then, also after later ones of its own correlation id;
  - it can be in the topic twice, if its offset is not committed after the copy was written (at least
    once, as everywhere);
  - another consumer of the topic sees the copies, and can skip them by the header, as this library's
    subscribers do when they belong to another consumer group;
  - the application needs the right to write to its response topic. Without it the response stays where
    it is, and its partition waits with it.

  The four minutes are one time for all refused responses of a subscriber. When the channel has not been
  able to tell for that long, the attempts of the next ones count at once, until a refused one has been
  taken or nothing has been refused for four minutes.
- **How much runs at once.** The messages of one partition are handled one after another, so a
  consumer group handles at most `TopicNumPartitions` (default 8) at once. In ack-after-handler mode
  a single replica often handles fewer. It has one poll thread, which waits up to
  `DetachHandlerAfter` (default 1 s) for each handler before it takes the next message, whatever the
  partition:
  - jobs shorter than that run one after another, however many partitions the replica has: 300 ms
    jobs run at about three a second;
  - longer jobs start at most once per `DetachHandlerAfter`, so about job duration ÷
    `DetachHandlerAfter` of them overlap, up to one per partition;
  - a message that fails quickly holds up the replica's other partitions as well, for the first
    `DetachHandlerAfter` of its retries.

  A lower `DetachHandlerAfter` lets short jobs overlap. The price is a paused partition per detached
  handler: the client throws away what it has already fetched of it (up to 1 MB per fetch by default),
  fetches it again afterwards, and can take a second to start doing so. That pays off for jobs of
  some hundred milliseconds, not for quick ones: for many of those, add replicas, or use early ACK
  with several background workers.
- **Early ACK and `MaxDeliveryAttempts = 0`.** The same retry-then-dead-letter path runs for
  background failures after an early ACK, but `0` means unlimited retries only in
  ack-after-handler mode; under early ACK it means a **single** attempt (the offset is already
  committed, so unbounded retries would wedge the background worker), after which the message is
  dead-lettered and surfaced via `OnBackgroundFailure`. An early-ACK hand-back ends the ladder at
  once and is dead-lettered as `handed_back_after_commit` even when it arrives after the drain
  budget lapsed.
- **A long handler never stalls the poll loop.** In ack-after-handler mode a handler is awaited
  inline for `DetachHandlerAfter` (default 1 s); one still running past that is detached: its
  partition is paused (nothing is fetched or buffered for it), the handler and its retry ladder
  run on the thread pool, and the poll thread keeps polling — other partitions keep flowing,
  `max.poll.interval.ms` is honored, and rebalance callbacks fire. The poll thread (the only
  thread that touches the consumer) stores the offset and resumes the partition within one
  `BackpressurePollDelay` of the handler settling. Detached handlers for different partitions run
  concurrently. A stop waits for all of them, for as long as the host does, and commits the offsets of
  those whose partition this replica still has
  ([troubleshooting](troubleshooting.md#kafka-rebalances-or-duplicate-runs-while-long-handlers-execute)).
- **Detached handlers are revocation-aware.** Every revoke (or loss) of a partition advances its
  assignment generation and lifts the pause taken behind a detached handler (librdkafka would
  otherwise keep it across a revoke and re-assignment, and the partition would never fetch again).
  The package keeps librdkafka's default assignor (`range,roundrobin`, the eager protocol), which
  revokes *every* partition on every rebalance and usually hands most of them straight back. The
  first message of the new assignment (it starts at the group's committed offset) decides what
  happens to a handler still running from before the revoke:
  - **past the running message** — another member committed beyond it: the handler is orphaned.
    Its offset is never stored (Kafka's offset commit is not monotonic, so a store would rewind the
    group past a peer's commits), and nothing of the new assignment is held behind it. If it fails it
    is not retried, and its message is not dead-lettered: its outcome is only logged.
  - **at or before the running message** — the handler keeps the partition, the redelivered
    messages wait behind it, and those it has already settled are dropped instead of running a
    second copy alongside the first.

  While another member has the partition, that one runs the message again (at-least-once), so a
  handler that fails here in the meantime is not retried, nor its message dead-lettered, either. A
  handler that finishes before any message of the new assignment arrives is treated as orphaned, so
  its message runs once more afterwards (at-least-once, never concurrently). Only during a host stop
  is its offset kept until that message has decided.
- **Early-ACK backpressure.** A background queue that stays full pauses consumption on all assigned
  partitions rather than dropping messages. A pause is expensive: the client throws away what it has
  fetched for them (up to its whole prefetch buffer, 64 MB by default) and can take a second to fetch
  again. So a full queue first gets up to `DetachHandlerAfter` (default 1 s) to free a slot, which
  with short jobs it does, and a pause once taken lasts until half of the queue is free (checked every
  `BackpressurePollDelay`, 50 ms). A message that arrives at a full queue all the same, from a
  partition gained in a rebalance, waits for a free slot and is committed only then. The pause holds
  across a rebalance (librdkafka keeps it on a partition revoked and handed back) and is lifted on a
  partition that is unassigned at that moment as soon as it is assigned again.
- **Host stop.** A Kafka partition has exactly one owner, so no live replica can run its jobs while a
  stopping host holds it. From `ApplicationStopping` the ack-after-handler worker therefore leaves
  its consumer group as soon as it has no handler left to settle, without waiting for its own stop;
  one whose partition has gone to another member does not count. Until then its assignment is paused
  and it keeps polling, even while it waits in its own stop: a rebalance is not over before every
  member of the group has answered it, and a member answers only from a poll. A running handler
  settles and stores its offset, messages held behind it are not started, and a record consumed after
  the stop began is neither started nor stored (the partition's next owner redelivers it).
  The stop itself is over only when every handler has ended, also those that no longer count for the
  group, because the process ends with it: a job whose partition has gone to another member runs there
  a second time, but is not cut off here. If the host's shutdown budget runs out first, the member
  leaves with the handler still running, so that its partitions do not wait for the session time-out
  as well; that message runs again.
  Under early ACK the member stays in the group, paused, until its own stop begins. It leaves then:
  everything in its queue is committed, and drains beside that. A handed-back message's partition is
  parked for the rest of the stop, so no later offset of it is stored past the unsettled message.
- **Replicas that stop together.** They leave the group one after the other, and each departure
  makes the eager assignor revoke every partition and deal them all out again. A job whose partition
  is handed straight back keeps it as it does outside a stop: in spite of the pause the partition
  delivers its first message, whose offset decides as above; it is not started. With three or more
  replicas, partitions also move between the ones that stay. A finished job keeps its offset for as
  long as its replica is in the group, and is committed if the partition comes back in that time.
  Three at-least-once edges remain (never a loss):
  - a replica does not stay in the group for a job whose partition has gone to another one: once it
    has nothing else to settle it leaves, finishes the job, and that message runs again;
  - a partition that comes back tells by its first message whether the running job may still store its
    offset. A stopping replica waits for that message for at most 5 seconds from the partition's return;
    without it, the job's message can run again;
  - a burial runs off the poll thread, so a revoke during it can leave a second dead-letter copy.
- **The early-ACK queue outlives the consumer.** One dispatcher serves every consumer the
  supervisor builds; a poll-loop fault rebuilds the consumer while the queued, already-committed
  work keeps running. At stop, the reserved quarter dead-letters still-queued messages first, then
  reports each buried one through `OnBackgroundFailure`, waiting for each callback only while the
  reserve lasts. Reports it could not make because a callback held its thread are counted in one
  Warning.
- **Malformed messages stay in partition order.** A message without a payload is produced to the
  dead-letter topic and its offset stored, ignoring the stopping token like every other settlement.
  Consumed behind a detached handler of the same partition, it is held like a valid delivery and
  buried in its turn, so the partition is never committed past the unfinished message. In
  ack-after-handler mode a burial runs like a handler: awaited inline for `DetachHandlerAfter`, then
  detached with its partition paused. Under early ACK it blocks the poll thread, at most one burial
  per poll; once the host is stopping it gets a quarter of `BackgroundDrainTimeout` at most, after
  which its offset stays unstored and the partition's next owner buries it. A `StoreOffset` that
  throws because a rebalance revoked the partition is logged at Information and the message
  redelivers to the new owner.
- **A response that cannot be routed is dropped, not dead-lettered.** When its correlation id is
  missing or unusable, no retry can help it: it is acknowledged, logged at Error and counted on
  `asyncresponse.ingress.unroutable_responses`, as on every transport.
- **Dead-letter copies replace, never stack, burial headers, and fit the producer's size limit.**
  A record replayed from a dead-letter topic (one carrying both `sourceTopic` and `sourceOffset`)
  has its earlier `sourceTopic`/`reason`/`exception*` set replaced; any other record keeps all of
  its own headers. `exceptionMessage` (then `exceptionType`) is shortened so the copy stays under
  the producer's `message.max.bytes` (from `ConfigureProducer`, default 1,000,000). The other burial
  headers cannot be shortened, so while `DeadLetterEnabled` the worker transport refuses at publish
  a job whose record plus their widest size would exceed the limit (an `InvalidOperationException`
  naming the sizes; nothing is published). A durable-flow start refused this way surfaces as
  `DurableFlowNotDispatchedException`; do not retry it — raise the producer's `message.max.bytes`
  (or shrink the input). A record that still leaves no room (a foreign one, or one published under
  a larger limit) fails its burial with an error naming the size and `ConfigureProducer`.
- **Dead-letter produces are time-bounded.** Every dead-letter produce's retry ladder is bounded to
  a quarter of the effective `max.poll.interval.ms` (`MaxPollInterval`, default 5 min, or the
  value `ConfigureConsumer` sets), so an undeliverable dead-letter topic (missing, a
  leaderless partition, an over-sized payload) cannot evict the consumer mid-burial.
- **Who creates the topics.** With `CreateTopics` on (the default) each subscriber creates its topic
  and dead-letter topic before it consumes, and the first job that a process publishes has the worker
  topic created as well, in case that comes first. That runs in the background: no publish waits for
  it. The producer never lets the broker create a topic (`allow.auto.create.topics = false`): the
  broker would use its own partition count and replication factor, for good. A publish to a topic that
  does not exist waits for it once, for up to `OperationTimeout` (10 s), not once per attempt. If the
  topic is still missing then (nobody could create it at first, or it was deleted while the app runs),
  it is created again and the job sent once more, as for a dead-letter topic; if that fails, the
  publish fails with the topic's name and the reason. With `CreateTopics = false` the topics, and what
  happens when one is missing, are up to your cluster.
- **A burial that keeps failing stalls its partition, and only that one** (ack-after-handler
  mode). Kafka commits a partition *position*, so carrying on without the dead-letter copy would
  commit past the message. Instead the partition stays paused at it, its offset unstored and later
  messages held, while the produce is tried again on the subscriber's backoff
  (`SubscriberRetryBaseDelay` → `SubscriberRetryMaxDelay`). The handler is **not** run again, the
  other partitions keep flowing, and every failed attempt is an Error naming the remedy, until the
  dead-letter topic is fixed or `message.max.bytes` is raised. A stop ends the wait, and so does
  another member getting the partition; the message redelivers. Early ACK differs: a failed job's
  offset is already committed, so its burial failure is logged and surfaced through
  `OnBackgroundFailure`, while a *malformed* message that cannot be buried restarts the subscriber on
  that backoff until it can (the queued jobs keep running).
- **A poll-loop failure tears down within `FaultDrainTimeout`** (default 5 s; `0` abandons at
  once). The loop fails on an error the client reports from a poll (a missing topic, an authorization
  failure, committed offsets it could not fetch, an exceeded `max.poll.interval.ms`), not on a dropped
  broker connection, which the client rides out by itself. The consumer is closed and rebuilt by
  the supervisor after its backoff; detached handlers that settle within the budget get their
  offsets stored and committed by the close. The rest are abandoned: their offsets stay unstored
  and their messages redeliver on the rebuilt consumer —
  possibly while the abandoned handler still runs (a durable flow's lease makes that a no-op; a
  plain worker job must be idempotent); their retry ladders are cancelled and each eventual
  outcome is logged. A graceful stop is bounded by the host's shutdown budget instead.
- **A dead-letter produce abandoned at its bound is unconfirmed, not failed.** Every dead-letter
  produce is bounded (a quarter of `max.poll.interval.ms`, or the stop's reserve), but the bound
  only ends the wait: librdkafka keeps a record it accepted queued until `message.timeout.ms`
  (5 min by default) and may still deliver it. Such a burial is reported as unconfirmed — under
  ack-after-handler the partition stays stalled and the next attempt produces again, so the
  dead-letter topic can hold more than one copy; under early ACK the log says the copy is
  unconfirmed instead of "lost" (check the dead-letter topic before replaying from
  `OnBackgroundFailure`). The real outcome is logged at Warning once librdkafka reports it.
- **Publish retries are for transient errors only.** `Local_MsgTimedOut` (raised only after
  librdkafka already retried for `message.timeout.ms`), message/record-size and topic/cluster
  authorization errors fail the publish at once instead of burning `PublishMaxAttempts`.
- **A dead producer is replaced.** librdkafka gives an idempotent producer up for good when the
  broker loses its sequence state (a partition that lost its tail) or refuses it a producer id (a
  missing ACL): that instance fails every later produce. The next publish or dead-letter attempt
  then uses a new one, at most one per second, so neither needs a process restart.
- **Jobs without a correlation id are spread randomly over the partitions.** The package sets
  `sticky.partitioning.linger.ms=0`; the client's default sends all of them that are published
  within 10 ms to one partition, which would run a fan-out of durable flows one after the other.
- **Consumer groups are not derived from `TopicPrefix`.** Deployments sharing a cluster need
  their own `WorkerConsumerGroup`/`ResponseConsumerGroup` as well as their own prefix: a shared
  group rebalances every member whenever any one of them joins or leaves.

### RabbitMQ

- **A deployment is an exchange, a routing key and a queue**, for the workers and for the responses.
  Queue names alone do not keep two deployments on one virtual host apart: the exchange copies a
  message to every queue bound with its routing key, so both run every job and both handle every
  response. A subscriber whose queue is renamed while its exchange and routing key are still the
  defaults warns once at startup. A virtual host per deployment works as well.
- **Attempt counting depends on the queue type.** A **quorum queue** counts every delivery, so a
  handler that fails gets exactly `MaxDeliveryAttempts` attempts there. The count includes deliveries
  that a deploy, a crash or a lost connection sent back before their turn came: with a low cap a job
  that fails right after a deploy has no retry left, so set the cap to 5 or more. A **classic queue**
  only marks a message as `redelivered` and cannot tell its second delivery from its tenth. There a
  failing handler is rejected at its second delivery whatever a higher cap says (with a
  [startup warning](troubleshooting.md#rabbitmq-startup-warns-about-maxdeliveryattempts-or-a-poison-message-loops-forever)),
  and a job that kills its process is started again every time, for any cap but 1. Prefer quorum
  queues for the workers; `DeclareTopology` declares the queues without a type, so set the virtual
  host's default queue type or declare them yourself.
- **A TTL-retry dead-letter cycle counts failures on both queue types**: every hop adds to the
  `x-death` header. Only rejections out of the queue itself count, so a delay queue in front of it costs
  no attempt. Once a message has been through the cycle, every retry below the cap is rejected without
  requeue so that the cycle does the counting. On a quorum queue set `ParkQueue` with such a cycle: it is
  how the transport knows that there is one, and a failing job then enters it at its second delivery,
  as on a classic queue. Without `ParkQueue` a quorum queue first gives a failing job all its attempts
  as immediate requeues, and the cycle then adds up to `MaxDeliveryAttempts − 1` more.
- **A job that kills its process throws nothing.** The broker only sees the connection close and
  requeues what was unsettled, so a delivery is judged before its handler runs as well. It is
  dead-lettered (or parked) without executing when this very job has had its attempts: it has been
  through the cycle, and its last delivery came back unsettled too. A quorum queue's own count is no
  such proof, because it goes up for every job handed out, started or not. It counts from the tenth
  return on, or from the cap if that is higher. So a quorum queue ends a crash loop after ten starts
  (RabbitMQ 3.13 begins to count again after a hop through the dead-letter exchange, so there up to ten
  more), and a job that a few deploys have sent back still runs. The jobs prefetched behind one that is
  given up came back together with it; they get their run when the same consumer has received them, while
  on another replica one of them can be given up in its place after ten returns. Configure a
  `DeadLetterExchange`, so that nothing that is given up is lost.
- **At the cap with `x-death` present the message is parked, terminally.** It is copied to
  `ParkQueue` — or, without one, `DeadLetterQueue` — through the default exchange (bypassing the
  cycling `DeadLetterExchange`) and ACKed; with neither configured it is ACKed and **dropped** with
  an error log. `ParkQueue` is declared unbound, so unlike `DeadLetterQueue` it never collects the
  hops of messages still riding the cycle. A parked copy carries the original headers, `x-death`
  included — strip it when replaying.
- **Parks and dead-letter copies go out on a connection of their own**, opened with the first one, and
  the broker confirms each before the delivery it replaces is ACKed. A copy the broker cannot route (a
  missing queue, a full `reject-publish` queue), refuses or never answers fails loudly and costs the
  consumer neither its channel nor its other deliveries. A park gets one try of at most
  `PublishTimeout`, during which the deliveries behind it wait; a failed one is NACKed with requeue
  after the `SubscriberRetryBaseDelay`/`SubscriberRetryMaxDelay` backoff and retried on redelivery,
  without running the handler again. The dead-letter copy of an early-ACKed job is the only one left
  of it, so while the broker is away it is tried again for up to `PublishTimeout`.
- **Permissions.** A park is published through the default exchange, so the broker user needs the
  `write` permission on `amq.default`, RabbitMQ's name for it; a dead-letter copy needs `write` on
  `DeadLetterExchange`. Without them the copy is refused with 403 and logged at Error.
- **A publish waits for the broker no longer than `PublishTimeout`** (default 30 s, for connecting,
  sending and the publisher confirm together), whatever token the caller passed. It then throws a
  `TimeoutException` that says whether the job was not sent, or may have been accepted; a retry can run
  the second kind twice.
- **During a memory or disk alarm publishes are held back.** RabbitMQ then stops reading from every
  connection that publishes, from its first publish on, and takes everything written there when the
  alarm ends, also what was given up and sent again. So the transport sends nothing more until then: a
  job held back for its whole `PublishTimeout` ends with a `TimeoutException` that says it was not sent,
  and only the publish that met the alarm first may have been accepted. In ack-after-handler mode a job
  that fails on such a publish runs again after the alarm, and one that is to be parked is parked then,
  once. Both wait unacknowledged, which costs them no attempt but a prefetch credit: with
  `PrefetchCount` of them waiting the consumer gets nothing else. (A `MaxDeliveryAttempts` of 1 starts
  nothing twice, so there the failure counts.) Under early ACK the background worker keeps such a job
  and runs it again after the alarm. The dead-letter copy of an early-ACKed job is the only one left of
  it, so it is sent all the same, once, and reported as unconfirmed at once. The transport logs a
  Warning when the broker blocks a connection and an Information line when it unblocks it.
- **Unlimited by default.** `MaxDeliveryAttempts = 0` means unlimited requeues — a poison message
  hot-loops until a cap (with a `DeadLetterExchange`) is configured. With a cap but no
  `DeadLetterExchange`, the exhausted message is rejected without requeue and **dropped** (a reject
  before the handler ran is logged at Error). On RabbitMQ 4.0-4.2 **quorum queues** the broker's own
  `delivery-limit` (20 by default) also bounds these requeues: past it the message is dead-lettered,
  or dropped when no dead-letter exchange is set. From RabbitMQ 4.3 a `basic.nack` requeue no longer
  counts toward that limit, so `0` really is unlimited there: set a positive cap.
- **`consumer_timeout` counts from the send, not from the handler.** The broker requeues a delivery
  that stays unacknowledged longer than its `consumer_timeout` (mirrored by `BrokerConsumerTimeout`,
  30 minutes by default) and ends the consumer that holds it. Before RabbitMQ 4.3 it closes the
  channel, which requeues everything unacknowledged on it. From 4.3 only quorum queues have this
  timeout: the broker requeues the deliveries past it and cancels the consumer, and the subscriber
  then closes the channel, which requeues the rest. Either way the running handler's job is
  redelivered while it still runs, and the deliveries waiting behind it are not started here.
  Deliveries are handled one at a time, so prefetched ones age while they wait: the worker
  transport advertises `BrokerConsumerTimeout / PrefetchCount` (default `PrefetchCount` 16) as its
  in-flight ceiling, and durable-flow timers park in process for at most half of that per
  delivery. `PrefetchCount = 1` gives timers the whole timeout. The advertised value is floored at
  **one minute** (capped at `BrokerConsumerTimeout` when that is shorter) so a large prefetch
  cannot turn timers into a republish storm. `PrefetchCount = 0` (AMQP "unlimited") is rejected at
  startup. When the share falls below the floor — `PrefetchCount` above 30 at the default timeout —
  the worker subscriber warns at startup in ack-after-handler mode.
- **Early-ACK backpressure.** A full background queue parks the delivery on the bounded
  in-process channel until capacity frees; a NACK with requeue is sent only when a stop cuts that
  wait short. A parked delivery — and every prefetched one behind it — stays unacknowledged and
  keeps ageing against `consumer_timeout`: with long background jobs, size
  `BackgroundQueueCapacity`/`PrefetchCount` so sustained saturation stays well inside it, or disable
  the timeout for that queue (`x-consumer-timeout`).
- **The early-ACK queue outlives the channel.** One dispatcher serves every channel the supervisor
  builds, so a broker restart or channel close does not drop already-ACKed work. A failed job's copy
  that comes back through the dead-letter exchange and fails again is parked in
  `ParkQueue`/`DeadLetterQueue` (dropped with an error when neither is set) — for handler failures
  only; a returned copy handed back at host stop, or lapsing in a drain, goes to the dead-letter
  exchange again.
- **A graceful stop does not cut off the running handler (ack-after-handler).** The stop cancels
  the consumer and waits for the handler still running — up to `BackgroundDrainTimeout`, shortened
  (not validated) to what `HostShutdownTimeout` leaves after the two `ShutdownTimeout` spends — so
  its ACK lands before the channel closes; deliveries received but not started are redelivered. Past
  the bound the close goes ahead and the running delivery is redelivered. When `HostShutdownTimeout`
  leaves no wait at all (for example 10 s against two default 5 s spends) the subscriber says so once
  at startup (Information). A consumer cancel that fails or outlives `ShutdownTimeout` is logged and
  the stop still drains before closing; a delivery arriving once the early-ACK drain has begun is
  left unacknowledged for the close to requeue.
- **Deliveries the broker took back are never started.** The subscriber takes deliveries off
  RabbitMQ.Client's dispatch loop as they arrive and runs them one at a time itself, so even under a
  long handler it learns at once that the channel died (a broker restart, a network blip, a 406) or
  that the broker cancelled the consumer for `consumer_timeout` (from RabbitMQ 4.3).
  Both ack modes start and settle nothing for a delivery still waiting its turn at that point (Debug
  log), so losing a consumer does not run up to `PrefetchCount − 1` jobs twice; under early ACK that
  includes one parked on a full background queue. In ack-after-handler mode the handler already
  running carries on, its delivery is redelivered, and the subscriber waits for it, for at most
  `BackgroundDrainTimeout`, before it consumes again, so a handler about to finish is not overlapped
  on this host by its own redelivery.
- **Deliveries from a deleted queue still run.** The broker cancels the consumer then too, but it
  redelivers nothing from a deleted queue: what the subscriber had received exists only there. It
  runs all of it, also when the channel is lost meanwhile, and then consumes again. In ack-after-handler
  mode one of these that fails, or has used up its attempts, leaves a copy where the broker would have
  dead-lettered it: in `DeadLetterExchange`, or in the park queue at the end of a cycle. Without such a
  place it is lost, as is one that a stop has to drop, and logged at Error with its message id and
  correlation id. A cancel carries no reason. Before RabbitMQ 4.3 it always
  means this. From 4.3 it counts as `consumer_timeout` when the oldest unacknowledged delivery has been
  held for nine tenths of `BrokerConsumerTimeout` or longer, so mirror the broker's value there. Set
  too low, the jobs waiting behind a long handler are lost with a deleted queue; set too high, they run
  twice after a timeout.
- **Shutdown budget.** Shutdown spends `ShutdownTimeout` twice — consumer cancel, then channel and
  connection close after the drain — and early-ACK validation sums both plus
  `BackgroundDrainTimeout` against `HostShutdownTimeout`. `ShutdownTimeout` must be positive and
  timer-backed in both ack modes. The package keeps to it itself, because RabbitMQ.Client no longer
  observes a request's token once the request is sent and ignores a channel close's token while the
  channel is open: left to the client, the cancel and the channel close each wait its
  `ContinuationTimeout` (20 s by default). Against an unresponsive broker the cancel is abandoned
  after one `ShutdownTimeout`, and the two closes together after another, each with a Warning; the
  connection is then aborted in the background. The publishing transport's dispose bounds each of its
  closes the same way. A connection or channel still being built when the stop or that dispose comes
  is not waited for: the outstanding request is abandoned, whatever it still creates is disposed in
  the background, and the subscriber goes straight to its drain. In a drain a dead-letter copy gets one
  try of at most `ShutdownTimeout`, and none once another copy has waited that long in vain, so the jobs
  still queued get to run and `OnBackgroundFailure` gets to report. The connection of the copies closes
  beside the consumer's, within the same `ShutdownTimeout`.
- **A host-stop hand-back comes back `redelivered`.** The channel close requeues the unacknowledged
  delivery with `redelivered` set — attempt 2 on the next host (unless `x-death` counts further).
  With `MaxDeliveryAttempts = 1` that is past the cap, so the redelivery is rejected before its
  handler runs and the flow's wake-up is lost; the same happens to any delivery requeued under a
  running handler. On a quorum queue each such return also counts as an attempt of a handler that fails
  later. The worker subscriber therefore warns at startup for `MaxDeliveryAttempts = 1`
  in ack-after-handler mode — use 5 or more (or 0). Deliveries held by the host-stop intake gate
  come back as attempt 2 for the same reason; under early ACK, a delivery waiting for a free
  background slot at `ApplicationStopping` is NACKed back once. Under early ACK a hand-back's
  dead-letter copy carries an `AR-DeadLetter-Reason` starting `handed_back_after_commit:`.
- A correlation id longer than an AMQP short string (255 UTF-8 bytes — as few as ~86 characters
  above U+0800) travels in the `CorrelationIdHeader` header only; the native `correlation-id`
  property is left unset.

### Redis

- **The Redis *channel* (pub/sub) is fire-and-forget, and its per-wait buffer is bounded.** A
  publisher is never backpressured and the StackExchange.Redis subscription queue is unbounded, so
  the channel buffers at most 1,024 responses per correlation id behind the wait's serial
  processing (an `Until` predicate runs one message at a time). A response that finds that buffer
  full faults the wait with the overload form of `AsyncResponseIndeterminateDeliveryException` (a
  terminal response may be among the queued or refused ones), unsubscribes, and counts
  `asyncresponse.channel.overloaded_waits` — never buffered without bound, never silently dropped.
  Durable flows restart the (idempotent) step. Where a backlog must be lossless, use a database
  channel (PostgreSQL, SQL Server, MongoDB), whose backlog stays server-side.
- Requires **Redis 6.2+** (or a compatible server): the reclaim loop uses `XPENDING … IDLE`, and
  on an older server every subscriber attempt fails on it.
- **Delivery and reclaim.** New entries arrive via `XREADGROUP` at attempt 1. A reclaim loop scans
  the pending-entries list every `PendingClaimInterval` (5 s, monotonic clock) and `XCLAIM`s
  entries idle longer than `PendingMessageMinIdleTime` (30 s), so a crashed consumer's in-flight
  work is retried by a peer; the attempt is the PEL delivery count + 1. The ack-after-handler
  reclaim loop re-reads each candidate's pending entry right before claiming it, so the attempt
  reflects claims a peer made meanwhile.
- **One entry at a time in ack-after-handler mode.** Redis counts a delivery when `XREADGROUP` or
  `XCLAIM` hands an entry over, not when a handler starts. So `AckAfterHandlerCompletes` reads one
  entry at a time, and although `XPENDING` lists up to `PendingClaimBatchSize` (16) reclaim
  candidates, each is `XCLAIM`ed only right before it runs: nothing queued behind a
  process-crashing handler has its count bumped without running, and nothing is pinned behind a
  handler that runs for hours. Early ACK keeps `BatchSize` (16) reads and batch claims, clamped to
  the dispatcher's free capacity so backpressure pauses consumption instead of spending attempts
  (Redis has no NACK).
- **Heartbeat.** While an entry is in flight, a heartbeat re-claims it (and, in an early-ACK batch,
  the entries still waiting their turn) with `XCLAIM … JUSTID` every `PendingMessageMinIdleTime`/3,
  resetting the idle clock without bumping the delivery count. It is not tied to the stop signal
  and ends only when the loop lets go of the entry.
- **Stop.** Nothing new starts and nothing more is read or claimed (the stream adapter checks the
  stop before sending a command, since Redis queues a command the moment it is called); the rest
  of a batch, and any reclaim candidate not yet claimed, stays pending for a peer. From
  `ApplicationStopping` the worker subscriber reads, claims and starts nothing (an early-ACK entry
  is never enqueued and ACKed after it). A hand-back leaves the entry pending with no failure log
  of its own; after the first hand-back the subscriber reads and claims nothing more until its own
  stop.
- **Early-ACK drain lapse.** Entries still queued when the handler share lapses are dead-lettered
  with reason `drain_budget_lapsed_after_ack` before any callback. The callbacks then run one after the
  other, off the stop path. One that blocks its thread delays the stop by at most a second past the
  reserve, but the reports behind it start only once it returns: a Warning counts those not made when
  the stop goes on.
- **The dead-letter copy of an early-ACKed job is retried.** Redis will not deliver the job again, so a
  transient fault while the copy is written is retried like a publish (`PublishMaxAttempts` and its
  backoff), under a marker that keeps an attempt whose reply was lost from leaving a second copy. At stop
  the reserve bounds the retries. When the copy cannot be written at all, `OnBackgroundFailure` and an
  Error log are the job's only record.
- **Dead-letter failures leave the entry pending.** A dead-letter `XADD` that fails (MISCONF/OOM, a
  timeout, `WRONGTYPE` on the dead-letter key) is logged and leaves the entry pending for the next
  reclaim cycle on every burial path — at-cap and pre-execution burials of both ACK modes and the
  discard of an unparsable entry — instead of faulting the subscriber. Discarding an unparsable
  entry is a settlement and ignores cancellation. With `DeadLetterEnabled = false` a burial is only
  the `XACK`: the entry is dropped with no copy, logged at Error.
- **`StreamMaxLength` (default `100000`) is a capacity: a full worker stream refuses the publish,
  it never evicts work** (NATS `Discard=New` parity). Settling a worker entry — handled,
  dead-lettered, or ACKed at enqueue under early ACK — deletes it (`XACK` + `XDEL` in one script),
  so the stream holds only unread jobs and jobs pending in a handler. With `StreamMaxLength = null`
  nothing needs the room and settlement is only the `XACK`, so another consumer group reading the
  worker stream keeps the entries it has not read yet. A publish that finds the
  stream at capacity first drops whatever the worker group has already settled (entries an older
  version only ACKed, or an operator ACKed) with `XTRIM … MINID` below both the group's
  last-delivered id (read with `XINFO GROUPS`) and its oldest pending id (read with `XPENDING`
  inside the script, atomically with the trim); when that frees nothing the script answers
  `ASYNCRESPONSE_STREAM_FULL …`, which the publish retries within `PublishMaxAttempts` and then
  throws as a `RedisServerException`. Until the worker group exists nothing counts as settled, so
  the stream fills to the capacity and then refuses. Only the worker group is consulted: another
  consumer group attached to the worker stream does not hold entries back. A publish from inside a
  running worker job may fill the stream up to **twice** `StreamMaxLength`: each job in the stream holds
  a place until it ends, so in a full one a job that has to enqueue another before it can end (a flow's
  wake-up, a follow-up) would otherwise be refused, fail, and in the end be dead-lettered. Earlier versions
  appended with `XADD … MAXLEN ~ N`, which trimmed by length alone and deleted unread and pending
  jobs (a durable flow's wake-up included) with no dead-letter copy; the tombstone handling below
  remains only for entries trimmed or deleted outside the library. On Redis 6.2 `XCLAIM` answers a
  trimmed-while-pending id with a nil entry, which is ACKed by its pending id with a Warning (7.0+
  drops such an id from the pending list itself). `null` leaves the stream unbounded. The library
  bounds only its own worker publishes; producers writing the **response** stream must apply
  `XADD … MAXLEN ~` themselves, and the response ingress only ACKs (never deletes) its entries.
- **Worker publishes are idempotent across their retry window.** `XADD` has no natural identity,
  so each publish runs one same-slot Lua script (the ACL must permit `EVALSHA` and `SCRIPT LOAD`, which
  StackExchange.Redis sends for it):
  it appends with `XADD` and only then writes a TTL-bound success marker
  (`{<worker stream>}:publish:<id>`, hash-tagged to the stream's cluster slot, TTL ≈ 2× the retry
  window) holding the entry id. A failed append — a full stream's refusal included — leaves no
  marker; a retry after a lost reply finds the marker and appends nothing. The capacity check uses
  `XLEN`, `XPENDING` and `XTRIM … MINID` (Redis 6.2+; validated on Redis 6.2, 7, 8, Valkey 8 and
  Dragonfly), and the group's last-delivered id is read with `XINFO GROUPS` outside the script
  (Dragonfly wedges the key on `XINFO` inside a script). Besides connection faults and timeouts,
  the retry covers the replies of a cluster in transition — `TRYAGAIN`, `CLUSTERDOWN`, `LOADING`,
  `MASTERDOWN`, `READONLY` (also as Redis 6.2 words it from inside a script) — and `BUSY`, all of which
  the server raises before anything is written, and the
  `ASYNCRESPONSE_STREAM_FULL` refusal; every other server error fails the publish at once. This is not
  exactly-once execution: handlers must still tolerate redelivery.
- **An acknowledged write is only as durable as your Redis deployment.** A worker publish (a flow
  wake-up included) returns once the primary has run the append script, and the Redis channel's
  recovery registrations once the primary has applied the `SET`; neither waits for a replica
  (`WAIT`) or for the AOF to reach disk. A primary that fails over inside the replication lag — or
  restarts from a snapshot or a non-fsynced AOF — can roll back an acknowledged job or
  registration. Run replicas with AOF persistence (`appendfsync everysec` or `always`) where that
  matters; `WAIT` would narrow the window but not close it. And set `maxmemory-policy noeviction`: a
  stream is one key, and a full Redis that evicts (`allkeys-*`) deletes it with every job in it. (The
  MongoDB transport, by contrast,
  waits for a bounded `w: "majority"` — see [its notes](#postgresql-sql-server-mongodb).)
- Flow timers wait in process on Redis (no delayed delivery), holding one delivery for the whole
  remainder under the heartbeat. For long timers set `DurableFlowOptions.MaxInProcessParkDuration`:
  each hop then continues under a fresh delivery with a fresh delivery count, so repeated heartbeat
  outages over a multi-day wait cannot let peers' reclaims spend the attempts that bury the live
  holder's job.
- A subscriber that stops for good deletes its own generated consumer from the group
  (`XGROUP DELCONSUMER`) — only while that consumer owns no pending entries, checked atomically in
  one script. A crashed process's consumer is left behind; a configured `ConsumerName` is never
  deleted.

### NATS

- **The NATS *channel* never loses a response silently to its client buffer.** NATS.Net buffers
  each wait's inbound responses in a bounded subscription channel (the connection's
  `SubPendingChannelCapacity`, 16,384 by default) and drops the newest once it is full. The channel
  listens for the client's `MessageDropped` event: the wait is faulted with the overload form of
  `AsyncResponseIndeterminateDeliveryException`, ended (registration deleted, subscription closed,
  remaining buffer skipped), and counted in `asyncresponse.channel.overloaded_waits`. Durable flows
  restart the (idempotent) step.
- **Attempts are the broker's `NumDelivered`** for the durable JetStream consumer, so counts survive
  subscriber restarts. The consumer is created with `MaxDeliver = -1` because the dispatcher bounds
  attempts itself — including a delivery whose earlier attempts never settled (process killed
  mid-handler, a failed NAK): past the cap it is dead-lettered and TERMed before the handler runs.
- **Dead-letter republish.** It drops every inbound `Nats-*` header (JetStream publish directives
  and server metadata of the *live* publish — `Nats-Msg-Id` would dedupe a second burial, and
  `Nats-Expected-*`, `Nats-Rollup` or `Nats-TTL` would make the DLQ stream refuse it). The
  `AR-DeadLetter-Reason` header is capped at 512 characters. A copy that is still larger than
  `max_payload`, because the job itself nearly fills it, goes without that header (a warning then
  carries the reason) and, if need be, without the transport's other headers.
- **The dead-letter copy of an early-ACKed job is its only record**, so it is tried again for
  15 seconds while nobody answers, always under one `Nats-Msg-Id`: a stream without a leader gives no
  answer, and an election takes up to about ten seconds. A refusal that does not pass ends it at once:
  the stream is full, does not exist, or the user may not publish there. After 15 seconds in vain the
  copies of further jobs get one attempt each, until one is written. While the connection is down a copy
  waits for the reconnect. During a stop, copies that nobody answers get at most half of the reserve,
  all queued jobs together, so that every queued job is still reported through `OnBackgroundFailure`.
- **A message NATS.Net cannot decode is dead-lettered at its first delivery**, in both ack modes,
  because the client would make the same of it again. One malformed header line is enough (a space
  before the colon, or a header name with a character outside printable ASCII), and the client then
  drops the body. The dead-letter copy has the body, read back from the stream, which needs
  `$JS.API.STREAM.MSG.GET.{stream}`. If the body cannot be read, the copy has the header lines instead,
  and its reason says so. The message leaves the queue either way.
- **The dead-letter stream uses limits retention with evict-oldest discard**, capped at
  `DeadLetterStreamMaxMessages` (100,000; `null` disables) — a bounded archive, unlike the work
  streams' work-queue retention, since nothing consumes it and a full work-queue stream would
  reject every burial. JetStream cannot change an existing stream's retention in place: a DLQ
  stream created with another retention keeps it, with a startup warning explaining how to migrate
  (export its dead letters if needed, delete it, and let the subscriber recreate it).
- **Fetching.** Consumption fetches what is already available (`FetchNoWaitAsync`), or long-polls
  for a single message (`FetchAsync`) when idle, and dispatches serially. In ack-after-handler mode
  every fetch takes exactly **one** message whatever `BatchSize` says (JetStream counts a delivery
  when it hands a message over); early ACK fetches up to `BatchSize` (16).
- **In-progress heartbeat.** While a message is in flight, a heartbeat signals in-progress
  (`ProgressAsync`) for it — and, in early ACK, for every still-unsettled message of the batch —
  every third of the shorter of `AckWait` (30 s) and the live consumer's ack wait, so `AckWait`
  only has to survive one heartbeat round-trip, not the slowest handler. The heartbeat is advisory:
  it carries the batch's cancellation token, and the batch joins it for at most one interval — a
  heartbeat wedged on a dead socket is abandoned with a warning, and unsettled deliveries fall back
  to the server's own `AckWait`. Settlements stay uncancelable.
- **Stop and hand-back.** A stop NAKs a batch's unstarted messages with no delay. From
  `ApplicationStopping` the worker subscriber ends an idle long poll at once and fetches nothing
  more; a batch's unstarted messages — including one waiting for room in the early-ACK queue — are
  NAKed with no delay, and nothing is ACKed at enqueue after that point. A hand-back also stops
  fetching until the subscriber's own stop.
- **Early-ACK backpressure.** A full background queue pauses pulling; a message still waiting for
  room when the subscriber stops is NAKed so JetStream redelivers it — backpressure itself never
  churns redeliveries.
- **A stop that outlasts the handlers says what it leaves behind.** The warning at the end of the
  handlers' share of `BackgroundDrainTimeout` counts the jobs still running and still queued, and an
  Error at the end of the reserve counts those that neither finished nor got a dead-letter copy.
- **Consumers are filtered to the transport's subject** when the transport creates them (the response
  consumer also to the subjects of named reply targets that its stream captures). A consumer from an
  earlier version has no filter and is used as it is. If its stream carries other subjects as well, it
  takes their messages too, and a warning says so once: add the filter, or delete the consumer and let
  the subscriber create it again.
- **Existing consumers are never modified** — whatever `CreateStreams` says — so operator-tuned
  settings (`MaxAckPending`, `BackOff`, metadata) survive every start. An existing consumer this
  transport cannot work with is refused by name: a push consumer, an ack policy other than
  explicit, a finite max deliver at or below `MaxDeliveryAttempts` (any finite one when it is 0), a
  headers-only consumer, or one whose filter subject(s) do not capture the transport's subject. A
  refusal does not fail host startup: every subscriber attempt fails with that error (logged as a
  warning, retried with backoff) until the consumer is fixed or deleted. An existing consumer's own
  ack wait is honored — the heartbeat renews inside the shorter of it and `AckWait`; on a consumer
  with a `BackOff`, the live ack wait is its shortest step (the server reports only `BackOff[0]`).
  The drift is logged once as a warning; apply the new value yourself (`nats consumer edit`) to
  get the longer window.
- Header-first correlation reads NATS headers through NATS.Net's default ASCII header encoding,
  which turns every non-ASCII character into `?`. A header that is exactly the `?`-mangled form of
  the body's correlation id yields the body's id, and the worker transport does not stamp the
  header for a non-ASCII id. Remote producers publishing non-ASCII ids should rely on the body path
  (or configure a UTF-8 header encoding on both connections).
- NATS refuses a message above the server's `max_payload` (1 MiB by default) before sending it;
  the worker publish fails such a job on the first attempt instead of running its retry ladder.
- **A worker publish while the connection is down ends by itself**: each of its `PublishMaxAttempts`
  waits up to 5 seconds longer for the connection than for a reply (the client's `RequestTimeout`,
  5 s), so by default it fails with a `TimeoutException` after about 30 seconds. All attempts of one
  publish carry the same `Nats-Msg-Id`, so they add no copies; a caller that enqueues the job again
  may.
- A worker stream that is deleted while a process runs is created again (`CreateStreams`) by the
  publish after the one that failed.

### SQS

- **Settlement is the visibility timeout.** `VisibilityTimeout = null` uses the queue's setting, and
  it must exceed the slowest handler
  ([troubleshooting](troubleshooting.md#sqs-duplicate-executions-or-fifo-settings-that-dont-apply)).
  `RedeliveryDelay` optionally shortens a *failed* message's remaining invisibility via
  `ChangeMessageVisibility`; accounting stays native either way — every receive increments
  `ApproximateReceiveCount` and the queue's redrive policy dead-letters after `maxReceiveCount`.
- **One message at a time in ack-after-handler mode (worker).** SQS counts — and starts the
  visibility clock of — every message a receive hands over, so a batch would let a
  process-killing handler bump its batch-mates' receive counts, spend the later positions'
  visibility, and on FIFO run a failed message's same-group batch-mates ahead of its redelivery.
  `MaxMessagesPerReceive` (default 10) applies to early ACK and to the response subscriber, whose
  handler can run slow recovery callbacks inline: set `ResponseSubscriber.VisibilityTimeout` and
  `VisibilityRenewalInterval` where they can be slow. `ReceiveWaitTime = 0` (short polling) backs
  off on the subscriber retry schedule between empty receives.
- **Host stop.** From `ApplicationStopping` the worker subscriber stops receiving, and a batch
  received as the stop began is made visible again rather than dispatched (under early ACK, never
  deleted first). A handed-back delivery is not released at once — replicas stopping alongside
  could bounce it — but its visibility is shortened to `HostShutdownTimeout` (30 s when `null`)
  when `VisibilityTimeout` is longer.
- **`VisibilityRenewalInterval` is off by default**, because extending visibility silently overrides
  redrive timing operators tune on the queue, and on FIFO queues an extended message keeps its
  whole message group blocked if the consumer wedges. When enabled it requires `VisibilityTimeout`
  to be set and longer than the renewal interval, and is ignored in early ACK. Renewal and
  failure-path visibility changes serialize per receipt: once the failure path schedules
  `RedeliveryDelay`, that change is applied after any already-started renewal and the sweep stops
  renewing the message, so the shortened redelivery stays the last change. Waiting for a wedged
  renewal is bounded by `ShutdownTimeout` and host cancellation; if it fails, the failure is logged
  and the original visibility timeout governs redelivery. A renewal that fails, or that SQS has not
  answered after one interval (a call on a dead pooled connection takes the AWS SDK 100 s to give up),
  is logged and repeated after about a second, a little later each time, on another connection; an
  attempt and the pause after it each take at most half of what is left of the visibility, so another
  one always fits. One SQS
  refuses because the receipt is no longer valid (the visibility had lapsed) is logged once and not
  tried again for that message, and one racing the handler's own delete is logged at Debug.
  Renewing goes on until the delete has gone through, so a slow one does not let a finished job run
  again; the heartbeat ends with the batch, not at the host stop, and unstarted messages of the
  batch are made visible again at once.
- **A settlement that hangs does not hold the stop.** Once the subscriber is stopping it waits for the
  delete (or the retry delay) of the message in hand and for handing the rest of its batch back for one
  `ShutdownTimeout` in all. A call SQS has not answered by then is left running and logged, and the stop
  goes on: under early ACK to the drain and its reports. If the delete never lands, the message is
  redelivered.
- **12-hour in-flight ceiling.** SQS never keeps a message invisible for more than 12 hours from
  its receive, so the heartbeat clamps its last extension, logs one warning ("reached the 12-hour
  SQS in-flight ceiling") and stops renewing; SQS then redelivers the message regardless. The
  worker transport advertises those 12 hours as its in-flight ceiling to the durable-flow engine
  with renewal on; with renewal off it advertises `VisibilityTimeout` — or, when that is unset too,
  still 12 hours, because the transport never reads the queue's own visibility timeout (30 s unless
  configured). The worker subscriber warns at startup in that last configuration: set
  `WorkerSubscriber.VisibilityTimeout` to the queue's value when durable flows run on SQS.
- **Publish retries** cover throttling (by SQS, or by the KMS key of an encrypted queue), 5xx
  answers, and a connection that is refused, reset or cannot be resolved. `PublishRetryBaseDelay`
  defaults to 500 ms here (50 ms elsewhere) because the AWS SDK makes its own tries only
  milliseconds apart: three attempts ride out an endpoint that is unreachable for one to two
  seconds. A client-side timeout is not retried — the SDK has by then waited 100 s on each try.
- **FIFO worker queues** group jobs by correlation id; every job without one — durable-flow start,
  resume and wake-up jobs among them, unless the flow was started inside a request scope — shares
  the single `FifoMessageGroupIdFallback` group, which SQS delivers strictly one at a time across
  all consumers. FIFO also keeps flow timers in process, so one flow parked on a timer or an awaited
  step holds that group — and every other flow's jobs — for as long as it waits (the worker
  subscriber warns at startup). Prefer a standard worker queue for durable flows. The fallback must
  itself be a valid `MessageGroupId` (startup validates it).
- **`CreateQueues` is the only provisioning default that is off** — production queues and their
  redrive policies are usually owned by infrastructure code. When on, converging an existing
  `.fifo` queue re-applies only its mutable attributes (`FifoQueue` is create-only). Startup
  validates the queue names it would create — dead-letter names derived with
  `DeadLetterQueueSuffix` included — against the SQS name rule (80 characters of letters, digits,
  `-` and `_`, `.fifo` counted). Provisioning retries only what can still succeed (throttling, 5xx,
  an endpoint not yet accepting connections, eventual consistency right after a create, credentials
  or the instance-metadata endpoint not ready, the SDK's client-side timeout); a deterministic
  rejection such as AccessDenied fails startup at once.
- **Queue strings may be names or URLs — not ARNs.** A `WorkerQueue` or `ResponseQueue` that is not
  a URL must pass the SQS name rule at startup whether or not `CreateQueues` is on. The
  worker/response, derived dead-letter and reply-target collision guards compare two names, or two
  normalized URLs, exactly, and fail startup (or `GetReplyTarget`) on a match. A name and a URL
  sharing the queue name may be one queue or two (the URL may be another account's), so the worker
  subscriber only **warns** about such a pair; configure both sides as URLs to make the comparison
  exact.
- `CorrelationIdAttribute` resolution is case-**sensitive**, unlike every other transport's
  case-insensitive inbound header lookup: AWS message attribute names are case-sensitive, so
  `CorrelationId` and `correlationId` can coexist on one message. Startup validates the name
  against the SQS attribute-name rule (at most 256 ASCII letters, digits, `_`, `-` and `.`; no
  leading, trailing or consecutive periods; no `AWS.`/`Amazon.` prefix in any casing).

### PostgreSQL, SQL Server, MongoDB

- **Claims.** The claim is atomic (`FOR UPDATE SKIP LOCKED` / `UPDLOCK, ROWLOCK, READPAST` /
  `findOneAndUpdate`) and increments the attempt counter in the store, so attempts survive
  process restarts and are visible in the queue table/collection.
- **Lease renewal.** While a handler runs in ack-after-handler mode, a heartbeat renews the claim's
  lease every `LockTimeout`/3 (`LockTimeout` default 30 s), fenced by the claim's `lock_id`
  (MongoDB also evaluates the lease against the server clock via `$$NOW`, so client clock skew
  cannot fence messages in or out; on a sharded cluster that clock is the router's, so keep the
  `mongos` hosts synchronized). If the fence no longer matches — the lease lapsed and a peer
  re-claimed the row — renewal stops and the fenced ack/NAK no-ops for the stale claim
  (at-least-once preserved, loss logged). Renewal failures are logged and retried on a backoff
  that starts short (a second, or `LockTimeout`/10 when shorter) and doubles (half-jittered) up to
  the beat interval; while the lease is in hand one retry always lands short of its end. Each
  renew attempt is bounded by the beat interval, so a renew hung on a black-holed pooled connection
  or a failover is abandoned and retried on a fresh connection inside the lease. The heartbeat is
  **not** joined before settlement (every settlement is fenced by `lock_id`) and **not** tied to
  the subscriber's stop: the handler takes no token and runs on through the host's stop budget,
  and the heartbeat keeps its lease until the handler actually ends.
- **Host stop.** A hand-back leaves the delivery **unsettled**: no "failed on attempt" warning, no
  NAK, no dead-letter write of its own; the lease lapses and the row is redelivered as its next
  attempt. From `ApplicationStopping` the worker subscriber claims nothing more — not even the rest
  of the batch in hand — and a claim already in flight when the stop began (or an early-ACK claim
  parked on a full background queue) is released at once (a NAK with no delay; its attempt is
  spent) without being started or early-ACKed.
- **Early-ACK park.** A claim parked on a full background queue keeps its lease renewed; if that
  heartbeat reports the lease **lost** — or its renewals still fail once `LockTimeout` has passed
  since the last one that landed — the park drops the delivery instead of running a job a peer may
  own. The lease's age is judged again when a slot frees, so a GC or VM pause cannot enqueue it
  either.
- **`MaxDeliveryAttempts` is enforced before the handler runs**, not only after it throws. A
  delivery that ends any other way (the process dies mid-handler, the lease lapses while the
  database is unreachable) has already had `attempts + 1` stamped by the claim, so a message that
  arrives past the cap is dead-lettered without executing (and released for retry if the
  dead-letter write itself fails). `MaxDeliveryAttempts = 0` still means unlimited.
- **Dead-lettering is fenced by the same `lock_id`** as the ack and NAK: if a peer re-claimed the
  row, the burial no-ops and reports failure rather than copying a message still live under its
  new owner. MongoDB, with no cross-document transaction, writes the DLQ document first under a
  deterministic id and deliberately **keeps** it when the fenced delete does not match — at worst a
  spurious, retention-prunable DLQ entry.
- **The dead-letter queue** is rows/documents in the same table/collection under the
  `DeadLetterQueue` logical name; nothing consumes it, so set `DeadLetterRetention` if entries
  should be pruned instead of kept for inspection. The prune runs after a publish, at most once a
  minute per process (monotonic clock), in bounded batches of 1,000 (SQL Server
  `DELETE TOP (1000)`, PostgreSQL a `ctid … LIMIT 1000` batch, MongoDB one `deleteMany` over up to
  1,000 ids) so it never escalates to a table lock or outruns the command timeout; it keeps
  draining full batches for up to 2 s and warns when it stops with rows remaining. A prune failure
  (or the publisher's token firing mid-prune) is logged and never fails the already-committed
  publish. DDL is owned by `AutoCreateSchema` (PostgreSQL, SQL Server) / `AutoCreateIndexes`
  (MongoDB) — disable when migrations own it.
- **Publishing in the caller's transaction.** On PostgreSQL and SQL Server a publish inside a
  `TransactionScope` joins it (under the configured `Enlist`), so the job commits or rolls back with
  the caller's own writes, as long as the scope has a single connection: close your own before you
  publish, and use the transport's data source or connection string. A second one needs a two-phase
  commit, which PostgreSQL refuses after the publish's `NOTIFY` and .NET offers for SQL Server on
  Windows only. Inside a scope a publish is tried once, whatever `PublishMaxAttempts` says: its
  failure can mean that the whole transaction is gone already, so the caller gets the error and
  repeats the whole unit of work. With `Enlist=false` a publish is on its own and retried as usual.
  See [postgresql.md](postgresql.md#operational-notes) and
  [sqlserver.md](sqlserver.md#operational-notes).
- **What stays out of the publisher's transaction.** The dead-letter prune and the startup DDL that
  may run with a publish never join it: they use connections of their own, so a failed prune cannot
  abort the caller's transaction and a rollback cannot take the queue table away. The prune does not
  even run during the transaction: it starts in the background once the transaction has ended,
  committed or rolled back, so it cannot wait for locks the transaction holds while the publisher
  waits for the prune. Without an ambient transaction the publish waits for its prune, which skips
  rows another session has locked.
- **The recorded dead-letter reason** (the `AR-DeadLetter-Reason` header and the reason
  column/field) is the exception's message, cut to 4,096 characters, with characters the store
  cannot hold replaced. An exception whose message cannot be read is recorded by its type name.
- **An early-ACKed job's dead-letter copy is retried.** The job's row/document is already gone, so
  the copy is its only durable record: a transient database fault is retried like a publish
  (`PublishMaxAttempts` and its backoff), always under the same id. In ack-after-handler mode a
  failed burial needs no retry: the claim is released and buried at its next delivery.
- **Early-ACK drain reserve.** The already-ACKed entries still queued when the handler share lapses
  have no row/document left to be redelivered from, so the stop routes them itself within the
  reserved quarter, whatever the background workers are doing: every dead-letter copy first (unless
  `DeadLetterEnabled = false`), then every `OnBackgroundFailure` report, one after the other. The
  stop waits for a report only while the reserve lasts; the ones left then are still made in turn,
  only not waited for. A callback that blocks its thread delays the stop by at most a second past
  the reserve and ties up only that one thread, but the reports behind it start only once it
  returns. Entries left with neither a copy nor a completed report are counted in one Error line.
  Jobs whose handler is still running when the stop goes on are counted in another: their rows are
  gone as well, no copy is written for a job that may yet finish, and each is lost if the process
  exits first.
- **Shutdown components.** Only PostgreSQL and MongoDB spend a `ShutdownTimeout` at stop (bounding
  the LISTEN / change-stream task join). SQL Server has no push channel to join and therefore no
  `ShutdownTimeout` option.
- **MongoDB write concerns.** The transport pins its collection handle to the primary (so a
  `secondaryPreferred` client cannot route the change-stream wake to a lagging secondary) and
  writes its inserts — publishes and dead letters — with `w: "majority"` bounded by a `wtimeout`
  (an inherited `wtimeoutMS` or `journal` is kept; 10 s otherwise), so a failover cannot roll back
  a publish the caller saw succeed. A lapsed `wtimeout` means the insert was applied on the primary
  and only the majority acknowledgement timed out: the write counts as done, logs a Warning, and is
  never retried (a retry could re-create a job a subscriber already ran and deleted). Restore the
  replica set's secondaries (or remove the arbiter) rather than lowering the write concern. Lease
  writes (claim, renew, NAK) and deletes (ack, burial, prune) use an explicit `w: 1`, keeping the
  inherited `journal`: rolling one back only makes the document claimable again, like a lapsed
  lease. Index creation (`AutoCreateIndexes = true`) uses `w: 1` as well — so do the MongoDB
  channel's and durable-flow store's: under `w: "majority"` even a `createIndexes` with nothing
  to build waits for majority acknowledgement, so a host started while the set cannot reach a
  majority failed every operation until the set recovered. Index DDL is idempotent; a build a
  failover rolled back reruns at the next start.
- **MongoDB time limits.** The MongoDB driver waits for a reply without a limit unless you configure
  one (`socketTimeoutMS`). On a connection that a firewall dropped without a reset, a call would
  last until the operating system gives up, about 15 minutes on Linux. So the transport limits each
  call itself and drops the connection of one that runs over:

  | Call | Limit |
  |---|---|
  | claim | for the server `LockTimeout`, at least 5 s and at most 5 min; the transport waits 5 s longer |
  | publish, dead-letter copy | for the server 30 s plus the `wtimeout` of the write; the transport waits 5 s longer |
  | ACK, release, removal of a dead-lettered document | a quarter of `LockTimeout` at the first try, half of it at the next ones, at least 5 s and at most 30 s |
  | lease renewal | a third of `LockTimeout` |
  | next batch of the change stream | 10 s; the server answers a quiet stream about once a second |
  | first use | 35 s plus the `wtimeout` to take the collection, 30 s to wait for its indexes |
  | anything else | 30 s |

  The server is told its limit because it goes on with an operation whose client has gone. A claim
  that gets no answer is logged (`MongoDB subscriber failed for queue …`) and made again. Whether
  the server took the first one is unknown; if it did, the document is claimable again when that
  lease ends, one delivery attempt poorer. A publish is repeated under its id and in the same
  session. With retryable writes (the driver's default) on a replica set or a sharded cluster the
  server then refuses an attempt that reaches it after a later one has begun, so it cannot bring
  back a job that has run since. What is left is what every transport has: an attempt may have been
  carried out and only its answer lost, and if the job has run and gone by then, the next attempt
  brings it again. An index build that takes longer than the first use waits for goes on in the
  background, and so do publishing and consuming. A change stream that says nothing is opened again,
  and polling goes on meanwhile.
- **MongoDB claim order and indexes.** The claim takes documents in the claim index's own order
  (`queue, available_at, created_at`); immediate publishes stamp `available_at` with the server's
  `$$NOW`, so a NAKed or delayed document queues by when it became due and a claim walks the index
  instead of sorting the due backlog in memory. With `AutoCreateIndexes = true` an equivalent index
  under another name is accepted — unless it is hidden (`hidden: true`): unhide or drop it. With
  `AutoCreateIndexes = false` a one-time read-only check **warns** when no index leads on `queue`.
  The claim and the dead-letter prune pin the **simple** (binary) collation, so a collection with a
  case- or accent-folding default collation cannot let one subscriber claim another logical queue's
  documents; an index built under a folding collation cannot serve those queries, so the claim scans
  there. Where a scan takes longer than the claim's limit the server ends it, and the next claim
  gets twice the time, up to an hour, with a warning that names the missing index. The queue is then
  consumed only as fast as the collection can be searched.
- **MongoDB foreign documents.** The claim reads the stamped document as raw BSON: a document the
  transport cannot read — a driver-generated `ObjectId` `_id`, a `payload` written as an embedded
  document, any mistyped field — is **dead-lettered on sight** (fenced by `lock_id`,
  payload/headers kept, reason in `AR-DeadLetter-Reason`) and the claim moves on. Foreign producers
  should write a `binData` UUID `_id` (subtype 4), a string `payload`, and the `[{k, v}]` header
  array the transport itself writes. The document's instants (`created_at`, `available_at`, `locked_until`) are
  always read and written as BSON dates, whatever `DateTime` serializer the host registered
  globally (the MongoDB channel's documents are pinned the same way): under a host-wide `String`
  representation or a host's own string serializer, every claimed job used to fail to map and was
  dead-lettered unexecuted, and the channel's sweep never matched a stored response.
