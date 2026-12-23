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
  connection `dropped or stopped answering`, that the publish `found no responders twice`, that the
  server `has lost touch with most of the bucket's replicas`, or that `no waiter did` answer the
  publish; the transport redelivers the response.
- **Cause:** the channel could not tell whether a waiter is still there. For 90 seconds after this
  process's connection reconnects, the waiters may still be reconnecting too, so "no responders"
  proves nothing. A publish whose own connection failed before it was acknowledged may never have
  reached the server. A cluster that is split may elect another leader for the recovery bucket. And
  where a JetStream stream or another service answers on the response subjects, "no responders" never
  comes at all.
- **Fix:** nothing, if it stops by itself: the redelivered response settles once the answer is clear,
  and nothing is dispatched or lost in the meantime. If responses end up dead-lettered, give the
  response transport a redelivery budget that outlasts 90 seconds (see
  [recovery-state durability](recovery.md#recovery-state-durability)). If it keeps happening, find
  what drops the connection: NATS.Net logs it once `NatsOpts.LoggerFactory` is set. If no waiter
  answered, take the response subjects away from the listener that did; the channel's log names it.

### NATS: the host does not start: `JetStream stream '…' captures '…'`

- **Symptom:** the host start fails with an `InvalidOperationException` that names a stream, one of its
  subjects, and the channel's response subjects.
- **Cause:** the stream stores every message published on `{SubjectPrefix}.response.>` and
  acknowledges it, so NATS reports each response as delivered even when its waiter is gone. Such a
  response used to be lost without a trace.
- **Fix:** take these subjects out of the stream, or give the channel a `SubjectPrefix` that no stream
  captures (it is a deployment-wide contract: change it in every publisher and subscriber together).

### NATS: `Nobody acknowledged the response for correlationId …`

- **Symptom:** a warning, once per correlation id, when a response is published.
- **Cause:** somebody listens on the wait's subject, but nobody acknowledged the response within
  `DeliveryConfirmationTimeout`. Most often the waiter is busy in a slow `Until` predicate, and gets the
  response when that returns. Otherwise the waiter's host vanished without closing its connection, or
  another subscriber (`nats sub ">"`, an audit service) listens there. The response is lost then, because
  it counts as delivered.
- **Fix:** raise `DeliveryConfirmationTimeout` above the slowest predicate, shorten the server's
  `ping_interval` so that vanished hosts are noticed sooner, and keep other subscribers off
  `{SubjectPrefix}.response.>`.

### Redis: publishing a response fails with `RecoveryStateUnconfirmedException`

- **Symptom:** the inner exception says that subscriber liveness `could not be probed`, that the
  delivery `found no subscribers twice`, or that the waiters `could not be counted`; the transport
  redelivers the response.
- **Cause:** the channel could not tell whether a waiter is still there. For 90 seconds after this
  process loses a Redis node that waiters may be subscribed on, and for 90 seconds after a primary is
  back, the waiters' clients may still be on their way back to their subscriptions, so a subscriber
  count of zero proves nothing. A primary that does not answer `PUBSUB NUMSUB` has the same effect for
  as long as that lasts, and so does, for up to 90 seconds, a waiter in this very process whose
  subscription Redis does not know, because it closed the pub/sub connection. While a client listens by
  pattern (`PSUBSCRIBE`), a response that was published just as the connection was down is delivered again
  as well.
- **Fix:** nothing, if it stops by itself: the redelivered response settles once the answer is clear,
  and nothing is dispatched or lost in the meantime. If responses end up dead-lettered, give the
  response transport a redelivery budget that outlasts 90 seconds (see
  [recovery-state durability](recovery.md#recovery-state-durability)), and bring the waiters back
  sooner with `sharedSubscriptionConnection=true` (see
  [channel options](configuration.md#channel-options)). If it keeps happening, find what drops the
  connection: StackExchange.Redis logs it once `ConfigurationOptions.LoggerFactory` is set.

### PostgreSQL, SQL Server or MongoDB: publishing a response fails with `RecoveryStateUnconfirmedException`

- **Symptom:** the inner exception says that the channel's store `was away until moments ago`, that
  it `takes no writes at the moment`, or that the response `is no longer in` it; the transport
  redelivers the response.
- **Cause:** the first: no live waiter is registered, but the database was unreachable for so long
  that a live one may have lost its row, and it needs a moment to renew it. The recovery callback is
  not run for up to `SubscriberHeartbeatTimeout` less `SubscriberHeartbeatInterval` (20 s on
  defaults) after the database has answered this process again. The second: the database answers but
  refuses writes (its disk is full, or it is read-only; its own error is inside), so no waiter can
  renew its row, and no callback is run until a write works again. The third: the stored response
  disappeared before a waiter took it, as a failover to a replica without the latest commits can do.
- **Fix:** nothing, if it stops by itself: the redelivered response reaches its waiter or its callback.
  If responses end up dead-lettered, give the response transport a redelivery budget that outlasts the
  outage and those 20 seconds (see [After an outage](postgresql.md#operational-notes)). If it keeps
  happening, find out why the database goes away or takes no writes; the channel logs its failed
  heartbeats, sweeps and listeners. MongoDB throws the same exception for a set without a majority (see
  [above](#mongodb-lost-responses-fail-with-recoverystateunconfirmedexception)).

### PostgreSQL, SQL Server or MongoDB: a recovery callback runs although its waiter is alive

- **Symptom:** the callback of a wait runs while its caller is still waiting, which then times out;
  the log shows no outage.
- **Cause:** the waiter did not take the response within `DeliveryConfirmationTimeout` (5 s), so the
  publisher gave it to the callback. Nearly always its `Until` predicate was still busy with an
  earlier message of the same correlation id, whose responses are delivered one after another.
- **Fix:** raise `DeliveryConfirmationTimeout` above the longest the predicate may take, or do the slow
  work outside it. A wait without a recovery callback has no such limit: its response stays stored
  until the waiter takes it or `MessageRetention` ends.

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
  included), so handler duration alone does not cause eviction; a rebalance from scaling, a deploy or
  a session timeout still redelivers in-flight messages whose partition it moves. The first run is not
  cut off by that, not even when its replica is stopping.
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
  `asyncresponse.flow.own_job_redeliveries`. It is never acknowledged as a duplicate, and does not
  count as a failed attempt: it is tried again until the flow has ended or the lease has lapsed.
- **Cause:** the Kafka client reported an error from a poll — a missing topic, an authorization
  failure, committed offsets it could not fetch, an exceeded `max.poll.interval.ms` — and the
  fault teardown waited `WorkerSubscriber.FaultDrainTimeout` (default 5 s) for the detached
  handlers; this one did not settle in time, so its offset was left unstored and the rebuilt
  consumer re-consumed it. The handler's eventual outcome is logged when it settles
  (`Abandoned Kafka handler for …`). The bound keeps one long step from parking the rebuild. A
  dropped broker connection is not the cause: the client reconnects by itself and the handlers
  run on. The same warning with `still running when the time for the subscriber's stop was over` has
  another cause: a deploy stopped the host while a job was running that took longer than
  `HostOptions.ShutdownTimeout`. A running response handler gets less than that when the worker
  subscriber ACKs early: what the drain of its queue leaves of `HostShutdownTimeout`.
- **Fix:** fix the error named by the `Kafka subscriber failed for topic …` warning that follows, or
  give the host more shutdown time.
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
- **Fix:** make the predicate cheap (no I/O per progress message), publish fewer progress messages,
  or move the wait to a database channel, whose backlog stays server-side and is admitted as
  capacity frees (with a recovery callback, set its `DeliveryConfirmationTimeout` above the longest
  the predicate may take). Durable flows restart the awaiting step on this fault automatically;
  plain waiters should treat the step as indeterminate and restart it rather than re-attach.

### Kafka: one partition stops advancing and `Failed to dead-letter Kafka message …` repeats

- **Symptom:** `Failed to dead-letter Kafka message …@{offset}; trying again in …` at Error, over
  and over for the same message. Its partition stops advancing; the subscriber's other partitions
  keep going. Under early ACK only a message that cannot be parsed does this: it shows as
  `Failed to dead-letter unprocessable Kafka message …` followed by `Kafka subscriber failed for
  topic … retrying in …`, and the whole subscriber restarts until that message is buried.
- **Cause:** a message exhausted `MaxDeliveryAttempts` (or could not be parsed) and its produce to
  the dead-letter topic keeps failing — the topic does not exist and `CreateTopics` is off or not
  permitted, its ACL is missing, its partition is leaderless, the copy exceeds the broker's message
  cap. The library holds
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
  default, but it means poison protection is opt-in. Additionally, a **classic** queue does not
  count requeues, so there `MaxDeliveryAttempts` values above 2 need a TTL-retry dead-letter cycle to
  make attempts countable. Without one the cap is *clamped to 2* — the message is rejected on its
  second delivery rather than requeued forever, which is what the startup warning is telling you (it
  cannot see the queue's type; a quorum queue does count, so there a failing handler gets exactly that
  many attempts). Once a
  message has been dead-lettered from its queue (`x-death`), every further retry below the cap rejects
  **without** requeue so the cycle is what counts it — a plain requeue never advances `x-death`.
- **A job that kills its process** (out of memory, a crash in native code) throws nothing: the broker
  only sees the connection close and requeues it. A quorum queue counts such returns, and after ten of
  them, or as many as a higher cap says, the job is dead-lettered without executing instead of
  crash-looping every replica. (Not at a lower cap: a deploy returns healthy jobs in the same way.) On a
  classic queue the job always comes back as "delivered before", after its first crash as after its
  tenth, so it is started again every time unless the cap is 1.
- **Fix:** for production, make the worker queue a **quorum queue**, set a `MaxDeliveryAttempts` of 5
  or more **and** configure `DeadLetterExchange` (so capped-out messages are preserved, not dropped).
  A quorum queue also counts the deliveries that a deploy or a lost connection returned, so with a lower
  cap a job that fails once after a deploy may get no retry. `DeclareTopology` declares the queues without a type:
  set the virtual host's default queue type to `quorum`, or declare the queues yourself. An existing
  queue keeps its type, and a declaration with another one is refused: move to a new queue name, or
  drain and delete the old queue first. The attempts follow each other at once; to space them out, add
  the retry cycle described next and set `ParkQueue`.
- **Fix on a classic queue:** `DeclareTopology` declares the dead-letter *wiring*
  (`x-dead-letter-exchange` on the worker and response queues), not a retry cycle. To make a cap above
  2 reachable, declare a dead-letter queue with `x-message-ttl` that dead-letters back to the source
  exchange in your own topology. The cap then **terminates** that cycle: a message reaching it with
  `x-death` present is parked — copied to `ParkQueue` (or, without one, `DeadLetterQueue`) through the
  default exchange (bypassing the cycling exchange) and ACKed, or ACKed and dropped with an error log
  when neither is configured — instead of re-entering the cycle at its TTL rate forever. Prefer
  `ParkQueue` with a TTL-retry cycle: it is declared unbound, so it holds only parked messages,
  whereas `DeadLetterQueue` is bound to the dead-letter exchange and also collects a copy of every
  retry hop. Without a cycle keep `MaxDeliveryAttempts` at 2 or below, and the warning does not
  appear. See [transport options](configuration.md#transport-options).
- **`Failed to park capped RabbitMQ delivery` in the log:** the broker cannot route the copy (the queue
  is missing, a `reject-publish` queue is full), did not answer within `PublishTimeout`, or refused it.
  The message is requeued and the park tried again, with a backoff and without running the handler,
  until it works. (During a memory or disk alarm nothing is tried: the message waits for its end, with a
  warning that says so.) A refusal with `403` / `ACCESS_REFUSED` naming `amq.default` means that the broker
  user may not publish through the default exchange, which every park uses: extend the user's `write`
  permission to `amq.default`. The same refusal naming `DeadLetterExchange` concerns the dead-letter
  copies of early-ACKed jobs.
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
- **Dead-lettered with `before its handler ran` in the log:** the message came back ten times (or as often as
  a higher cap says) without being settled, or it did on its last attempt in a retry cycle. Its process was
  killed, `consumer_timeout` passed, or connections were lost and hosts stopped that often while it waited
  its turn behind another job. Look for a job that takes the process down first. If there is none, jobs
  wait too long: lower `PrefetchCount`. The line names the message id and the correlation id.
- **`MaxDeliveryAttempts = 1` in `AckAfterHandlerCompletes`:** a startup warning (durable-flow jobs
  ride the worker queue). Every delivery the broker requeues on its own — a flow handed back at host
  stop, a delivery prefetched but not yet started when host stop began, a channel closed under a
  running handler — comes back `redelivered`, resolves to attempt 2 and is rejected before its
  handler runs, so a flow's wake-up can be lost on a routine deploy. Use 5 or more (or 0).

### RabbitMQ: every job runs twice, once in each of two deployments

- **Symptom:** two applications, or two environments, share a virtual host. Each has queues of its own,
  and still both run every job; a response sent to one is handled by the other as well.
- **Cause:** an exchange copies a message to every queue bound with its routing key. With only
  `WorkerQueue`/`ResponseQueue` renamed, both deployments' queues are bound to the default exchange with
  the default routing key. The subscriber warns about this at startup.
- **Fix:** give each deployment its own `WorkerExchange`, `WorkerRoutingKey` and `WorkerQueue`, and the
  same three for the responses, or a virtual host of its own. Then remove the old bindings: the library
  never deletes one, so a renamed queue stays bound to the default exchange and goes on receiving the other
  deployment's messages until you unbind it.

### RabbitMQ: publishing fails with a `TimeoutException`

- **Symptom:** an enqueue fails after `PublishTimeout` (30 s by default) with a `TimeoutException` that
  names it. `StartAsync` publishes up to four times and then throws a
  `DurableFlowNotDispatchedException` with that exception inside.
- **Cause:** the broker could not be reached, it has a memory or disk alarm, or it did not confirm the
  message. During an alarm the broker stops reading from connections that publish, and the transport holds
  its publishes back until that ends. Look for its warning that the broker has blocked the connection.
- **Fix:** free memory or disk space on the broker (`rabbitmq-diagnostics alarms`). The exception says
  whether the job was not sent, or may have been accepted. In the second case publishing it again can run
  it twice, so repeat it only if the job is idempotent; a flow start is, with the exception's `FlowId`.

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
  Kafka rebalance), and the transport cannot re-publish it delayed past the holder's lease. The Kafka
  transport does not count this last case as a failed attempt, so it never dead-letters it; the
  exception says which case it is (`IsHeldByOwnJob`).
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
  `its reads run at … consistency`, the client's `ReadConsistencyStrategy`, and/or
  `the account accepts writes in N regions`. In a process that does not run the hosted services the
  same exception comes from the store's operations instead — `GetStateAsync`, `ResumeAsync`, every
  worker job — while `StartAsync` still returns a flow id (it publishes first and tolerates store
  faults afterwards): look for its
  `start job is published but the starter could not write the ledger` warning and for start jobs
  in the dead-letter queue.
- **Cause:** the store acknowledges deliveries on reads it needs to be current, and takes
  execution leases through ETag-fenced writes. Neither holds below Session consistency or across
  several write regions, so the store refuses the configuration instead of running without the
  guarantee.
- **Fix:** run the account (or the `CosmosClient`'s `ConsistencyLevel`) at Session or Strong, leave
  the client's `ReadConsistencyStrategy` unset (it wins over both), and use an account with a single
  write region. Against the **emulator**, whose account default is Eventual, set
  `CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration = true` for development and tests only.
  See [account requirements](durable-flow-state-stores.md#account-requirements).

### The host does not start: `The … durable-flow table …`

- **Symptom:** the host fails to start with an `InvalidOperationException` that names the durable-flow
  table (or the EF Core context), a column and a fix.
- **Cause:** the table the store found is not one it can use: created by hand or by an earlier build, or
  taken by another component. Until it is fixed, every flow start would return an id for a job that ends
  in the dead-letter queue, so the host refuses to start instead.
- **Fix:** run the statement the message names, or compare the table with the DDL of your database in
  [durable-flow state stores](durable-flow-state-stores.md#provider-examples). A warning that the store
  `could not check its table while the host started` means only that the database was down or took longer
  than five seconds to answer: the first flow operation checks the table then. If your application creates
  or migrates the table by itself, it has to do so
  [before the library looks at it](durable-flow-state-stores.md#schema-ownership-and-fail-fast-behavior).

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
