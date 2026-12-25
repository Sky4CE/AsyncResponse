*This is the changelog as it was kept on `main` until 25 December 2026, before the first release; its links are relative to the root of the repository, and the current one is [CHANGELOG.md](../../CHANGELOG.md).*

# Changelog

Notable changes to AsyncResponse are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

**[GitHub Releases](https://github.com/Sky4CE/AsyncResponse/releases) are the canonical
release-notes location** — each release carries the full notes for its version. This file tracks
work that has landed on `main` but not yet shipped. Security reporters credited under the
[security policy](../../SECURITY.md) are named in the GitHub Release notes for the fixed version.

## [Unreleased]

### Added

- **Durable timers inside flows** — `IDurableFlowContext.DelayAsync(name, delay)` and
  `DelayUntilAsync(name, instant)`: checkpointed sleeps whose due time anchors at first
  execution, so crashes/redeploys resume the remainder. On transports with native delayed
  delivery a sleeping run *suspends* (the child-flow mechanism) and is woken by a delayed
  worker job — no worker, execution lease, or memory held while sleeping; the ledger TTL is
  extended to cover the sleep. Sub-`TimerInProcessThreshold` (new `DurableFlowOptions` knob,
  default 10 s) remainders — and all timers on non-delayed transports — wait in process under
  the lease, the same footprint as an awaited step. See
  [docs/timers-and-scheduling.md](../timers-and-scheduling.md).
- **Delayed worker jobs** — `EnqueueWorkerAsync(..., TimeSpan delay)` overloads on the fluent
  builder, backed by the new optional `IDelayedWorkerTransport` capability. Native
  implementations: in-memory (TimeProvider timer wheel), Azure Service Bus (scheduled
  messages), SQS (`DelaySeconds`; 15-minute hops, standard queues only), PostgreSQL /
  SQL Server / MongoDB (`available_at` on the queue with database-clock arithmetic).
  `WorkerJobEnvelope` gains additive `NotBeforeUtc` (due-time stamp) and `LastRedelayRemaining`
  (re-publish progress baseline) properties; the shared worker-job executor re-publishes early
  deliveries for the remainder, chunking longer-than-cap delays uniformly, and executes instead
  of re-publishing when consecutive hops stop shrinking the remainder (persistent clock skew
  between the stamping and delivery-gating clocks would otherwise loop forever with fresh
  message ids that never dead-letter). Non-capable transports reject delayed enqueue with
  guidance at the call site; a transport whose configuration cannot honor the capability
  advertises `MaxPublishDelay` = zero and counts as non-capable (an SQS FIFO worker queue), so
  flow timers fall back in process rather than suspending toward a publish that would throw.
- **Cron-scheduled flows** — `WithScheduledFlow<TFlow, TInput>(name, cron, inputFactory,
  options)` starts a flow per occurrence with a deterministic run id
  (`sched:{name}:{occurrenceUtc}`), deduplicated across replicas by the flow store's atomic
  create — no leader election. Public `CronSchedule` parser (five-field Vixie semantics:
  lists/ranges/steps/names, the dom/dow rule with Vixie's star flags — OR only when both day
  fields are explicitly restricted, AND when either is star-shaped like `*/2` — and optional
  `TimeZoneInfo` with honest DST behavior), validated at registration (duplicate schedule
  names too). Occurrences missed while
  no replica ran are skipped by policy.
- **`AsyncResponse.Testing` package** — deterministic testing kit
  ([docs/testing.md](../testing.md)): `VirtualTimeProvider` (stepwise, due-order virtual
  clock), `AsyncResponseTestHarness` (full in-memory engine + hosted services on virtual time,
  `AdvanceAsync`, `SimulateRestartAsync` preserving recovery registrations / ledgers / scheduled
  jobs — with a `whileDown` hook for outage simulation), `FlowTestHarness` (script replies to
  awaited steps, observe timers/steps, `StepExecutions` exactly-once assertions,
  `CrashBeforeStep`/`CrashAfterStep` one-shot `SimulatedCrashException` injection) — all with
  zero instrumentation in the flow classes under test.
- **`IDurableFlowExecutionObserver`** — public execution-observation seam (step
  starting/waiting/completed, run attempt failed, run finished) invoked on the executor path; the
  Testing harness is built on it and it doubles as a lightweight production telemetry hook.
  Observer exceptions fail the current execution attempt like a step failure (that contract is
  the crash-injection mechanism) — except in `OnRunAttemptFailedAsync`, which fires while the
  attempt's own exception is already propagating and therefore swallows observer throws. A throw
  from `OnStepWaitingAsync` (the trigger has already sent) fails the attempt but keeps the step's
  correlation-id breadcrumb, so the redelivered execution re-attaches to the in-flight wait
  rather than restarting the step fresh and re-sending.
- **Engine-wide `TimeProvider` seam** — `AddAsyncResponse()` registers `TimeProvider.System`
  (TryAdd; a host or the test harness can pre-register its own), and every time-driven Core
  component resolves it: waiter timeouts, execution leases and their renewal, the recovery
  watchdog, in-memory retry backoff, timers, and schedules.

### Changed

- **Round-70 review (2026-12-24, whole repository, checked against real servers): other jobs run while a durable flow waits,
  crashes no longer use up the attempts of flows that wait, hosts leave the old primary after a failover, a stop no longer
  hangs on a silent server, and about eighty further fixes.** "The database channels" and "the database transports" are
  the ones on PostgreSQL, SQL Server and MongoDB.
  - *Upgrading: setups that the host start refuses. Each error names the cause and what to do.*
    - **MySQL flow store: a list of hosts is refused.** MySqlConnector does not tell the writer from a replica, whatever
      `Load Balance` says, and a flow that a replica did not have yet lost its only wake-up. Name one host in
      `ConnectionString`: the writer, or an address that follows it (a cluster endpoint, a proxy, one DNS name for
      several proxies). The earlier advice to use `Load Balance=FailOver` was wrong.
    - **Cosmos DB flow store: an unfit container is refused.** It needs the configured partition key and TTL, has to
      exist when `AutoCreateContainer` is `false`, and the `CosmosClient`'s serializer has to keep the ledger's property
      names. Before, such a host started, and every flow ended in the dead-letter queue. If your application creates the
      container itself, do it before the host runs or in `IHostedLifecycleService.StartingAsync`.
    - **MongoDB flow store: indexes that block the TTL index are refused.** That is any other ascending index on
      `expires_at_utc` alone, while there is no complete TTL index. A TTL index with a `partialFilterExpression` is one
      of them: it was accepted, and runs outside its filter were never removed. Drop it. The store then creates the
      right index; with `AutoCreateIndexes = false`, create it yourself.
    - **Flow stores: settings that never worked fail the host start.** They used to fail the first flow. SQL Server,
      SQLite and Oracle refuse a connection string that their client cannot parse. SQLite refuses a database that
      belongs to one connection (`Data Source=:memory:`): use a file, or in a test `Data
      Source=a-name;Mode=Memory;Cache=Shared` with one connection kept open. Oracle refuses reserved words and names
      that do not begin with a letter as table names.
    - **NATS channel: `NatsOpts.Echo = false` is refused.** With it a process never hears the responses it publishes
      itself, so the recovery callback ran beside a live waiter. Leave `Echo` at `true`, its default, and give code that
      needs `false` a connection of its own.
    - **Kafka: consumer settings that skip or repeat messages are refused.** In `ConfigureConsumer` these are an
      `AutoOffsetReset` other than `Earliest`, a `GroupId` other than the configured consumer group, and
      `ConsumeResultFields` without `topic` and `headers`. Name the group in `WorkerConsumerGroup` or
      `ResponseConsumerGroup` instead.
    - **SQL Server transport: early ACK counts five more seconds at a stop.** With `AckAfterEnqueue`, startup adds the
      last acknowledgement of a stopping subscriber (5 s, or a third of `LockTimeout` if that is shorter) to the time
      that has to fit into `HostShutdownTimeout`, once for each such subscriber. If your `BackgroundDrainTimeout` left
      no room for it, shorten it, or raise `HostShutdownTimeout` together with the host's own
      `HostOptions.ShutdownTimeout`.
  - *Upgrading: code that has to change.*
    - **A flow cannot wait inside a predicate or a trigger.** An awaited step, a timer and an unfinished child flow
      throw `InvalidOperationException` in an `until` predicate. They do so in a trigger as well, except for a timer up
      to `TimerInProcessThreshold`. The attempt fails until the flow is corrected. In a predicate it also costs the
      message in hand: if that was the answer, the step waits until its deadline. So give such waits a step of their own
      before you deploy. Local steps (`StepAsync`) work in both.
    - **A payload type's own exception becomes an `InvalidDataException`.** When a constructor, setter or converter
      throws while a payload is read, waiters, recovery, job arguments and stored flow data report
      `InvalidDataException` instead. It names the types, the method that threw and the size. The original exception is
      not attached, because its message can quote the payload. Catch the new type where you caught your own. A fault of
      the type itself, or a type or member that the deployment lacks, is still reported in full.
    - **Stores of your own: two contracts ask for more.** Before a recovery callback runs,
      `IRecoveryStateStore.GetAllAsync` is asked twice, and only a registration that comes back both times with the same
      `RegistrationId` is called. A decorator around a relational flow store has to forward `LoadCurrentAsync` too,
      because these stores now implement it themselves. And every member of `IFlowStateStore` has to end by itself when
      its backend does not answer: the engine limits only the renewal and the release of a lease.
  - *Upgrading: before and during a rolling deploy.*
    - **PostgreSQL channel: the default of `NotificationChannel` follows `SchemaName`.** It stays
      `asyncresponse_channel_notify` in `public` and is `asyncresponse_channel_notify_{SchemaName}` in any other schema,
      so that applications in one database no longer hear each other's correlation ids. Until all hosts of such a schema
      are replaced, a response between an old and a new one can take 5 s longer, and its recovery callback can run
      although the waiter lives. To avoid that, set `NotificationChannel` to the old name.
    - **MongoDB channel: responses are read through a new index.** The first host of this version builds
      `{MessageCollection}_correlation_created_id_idx` on `correlation_id, created_at, _id`. With `AutoCreateIndexes =
      false`, create it before the deploy. A page of a long history then costs what it returns; before, the server read
      and sorted the rest for every page. Drop `{MessageCollection}_correlation_created_idx` once no host runs an
      earlier version.
    - **NATS channel: a waiter acknowledges a response only to an inbox.** That is a subject that begins with `_INBOX`,
      or one below its own `NatsOpts.InboxPrefix`. Before, a sender could name any subject and have it published to with
      the application's rights, for example to purge a stream. If your hosts have different inbox prefixes, begin all of
      them with `_INBOX_`: otherwise each response between them takes about 7 s, and a warning at start says so. Do not
      grant `allow_responses` any more.
    - **NATS transport: waiting flows count against `max_ack_pending`.** This limit holds for all hosts together, and
      once as many flows wait, no job is delivered. New consumers are created without it. An existing consumer is never
      changed: raise its limit (1000 by default) with `nats consumer edit`, -1 for none. A warning names a consumer
      whose limit is enough for fewer than four hosts.
    - **RabbitMQ: older hosts misjudge the copied wake-up of a long flow.** The wake-up of a flow that takes longer than
      three quarters of `BrokerConsumerTimeout` (22.5 minutes by default) is now replaced by a copy. A host of the
      previous version that receives the copy while the flow runs counts failed attempts, and dead-letters it at its
      `MaxDeliveryAttempts`. Finish the rollout within that time, or call `ResumeAsync(flowId)` for such flows
      afterwards.
  - *Upgrading: what behaves differently without a change on your side.*
    - **Other jobs run while a durable flow waits.** A flow that waited in process (for an answer, a timer, its lease)
      held the only worker slot, so a step that waited for a job of the same application waited until its timeout. Now
      the next job runs meanwhile, by default still one at a time. Up to 256 flows per replica wait like this
      (`MaxWaitingJobs`; `0` restores the old order), each with its DI scope: hold no lock or database connection across
      a wait. Kafka and Google Pub/Sub are unchanged.
    - **Test harness: runs interleave at their waits, even with one worker.** As on the in-memory transport, a second
      run no longer stays queued behind one that waits. A test that relies on the old order needs `options.Transport =
      transport => transport.MaxWaitingJobs = 0`.
    - **SQS: a waiting flow's message comes back unless its visibility is renewed.** No step runs twice, but every
      return costs a delivery and a publish, and on a FIFO queue a flow gives its slot away only with renewal on. Where
      flows wait for answers, set `WorkerSubscriber.VisibilityTimeout` and `VisibilityRenewalInterval`.
    - **SQS, Azure Service Bus: a crash costs every waiting flow one delivery.** A flow whose message comes again goes
      on under a fresh one, which takes a second delivery. So allow at least 3 where durable flows run:
      `maxReceiveCount` on SQS, `MaxDeliveryCount` on the Service Bus queue. With 1, a single crash sends the wake-ups
      of all flows that waited in the process to the dead-letter queue.
    - **RabbitMQ: `PrefetchCount` limits how many flows wait on a replica.** Each waiting flow keeps one prefetched
      delivery. With as many as `PrefetchCount` (16 by default) the subscriber receives nothing more, and warns. Make
      `WorkerSubscriber.PrefetchCount` larger than the number of flows that wait on one replica at a time, plus
      `MaxConcurrency` and a few for failed jobs, and `ResponseSubscriber.PrefetchCount` larger than the longest burst
      of responses to one wait.
    - **A response subscriber handles 16 responses at once.** One busy waiter no longer holds up everybody else's
      answer; responses with the same correlation id keep their order. Recovery callbacks run as part of a delivery, so
      those of different ids can now run at the same time in one process. If yours cannot, set
      `ResponseSubscriber.MaxConcurrency = 1`. Kafka has no such option: it handles the responses of different
      partitions side by side. Google Pub/Sub is unchanged.
    - **RabbitMQ: a failed message waits five seconds for its next delivery.** All attempts used to be over within
      milliseconds, and without a dead-letter exchange RabbitMQ 4.0 to 4.2 dropped the message after 20 of them. With
      `MaxDeliveryAttempts = 5` on a quorum queue a job now survives about 20 s without its dependency.
      `RedeliveryDelay` sets the pause for each subscriber; `0` restores the old behaviour.
    - **Kafka: five attempts are spread over 9 to 18 seconds.** `HandlerRetryBaseDelay` is 2.5 s by default (was 100
      ms), so a job survives about 10 s without its dependency; it used to be dead-lettered after about one second. A
      message that always fails holds its partition for as long, or a background worker under early ACK, and other
      partitions go on. Lower the option where that is worse than an outage.
    - **Kafka, Google Pub/Sub: an unanswered publish fails after 30 seconds.** Kafka used to wait five minutes, Google
      Pub/Sub for as long as the outage lasted. Set `MessageTimeoutMs` in `ConfigureProducer`, or `PublishTimeout`, for
      another limit. The job can have arrived all the same, so enqueuing it again may run it twice. On Pub/Sub the
      `TimeoutException` says whether the job was sent, and one that was not is never sent late.
    - **Database channels: a publish right after an outage takes longer.** It waits until a live waiter would have
      renewed its registration (20 s by default, 25 s at most) instead of failing with
      `RecoveryStateUnconfirmedException`, so a job that publishes its own response is not run again. This concerns
      waits with a recovery callback for which no live waiter is counted. The caller's token ends the wait. On SQS, keep
      the visibility timeout of the response queue above that time.
    - **Flow stores: "no such run" counts only from a writable server.** (PostgreSQL, SQL Server, MySQL, Oracle, EF
      Core.) On a server that takes no writes, `GetStateAsync` now throws an `InvalidOperationException` for a run that
      it does not find; it returned `null`. A status page that reads from a replica has to expect that. So does an
      account that counts as read-only on the primary: turn `read_only` off on a MySQL primary, and give a PostgreSQL
      role `SELECT` alone instead of `default_transaction_read_only`.
    - **Recovery gauges have no value until a scan has succeeded.** `asyncresponse.recovery.*` showed zero before the
      first watchdog scan, after a failed one and after the watchdog had stopped, which ended alerts while recovery was
      blind. After a failed scan they now keep their last values, and the new gauge `asyncresponse.recovery.scan_failed`
      is 1. Alert on it, and let other rules look back over the gap of a deploy, for example with `last_over_time`.
  - *New options.*
    - **The defaults need no change, apart from the notes above.** `MaxConcurrency` and `MaxWaitingJobs` apply to
      `AckAfterHandlerCompletes`.

      | Option | Default | Where | What it does |
      | --- | --- | --- | --- |
      | `MaxConcurrency` | 1; 16 on `ResponseSubscriber` | Subscriber options of the database transports, Redis, NATS, RabbitMQ, SQS and Azure Service Bus | Jobs or responses that one subscriber works on at once |
      | `MaxWaitingJobs` | 256 | The same, and `InMemoryWorkerTransportOptions` | Flows that may wait without holding up the next job (`0`: none) |
      | `RedeliveryDelay` | 5 s | `RabbitMqSubscriberOptions` | Pause before a failed message is delivered again (`0`: none) |
      | `PublishTimeout` | 30 s | `GooglePubSubAsyncResponseOptions` | Longest wait for one publish |
      | `NotifyOnPublish` | `true` | `PostgreSqlAsyncResponseTransportOptions` | `false` leaves out the `NOTIFY` of each publish, which limits how many jobs per second PostgreSQL can take; an idle subscriber then finds a job at its next poll |

  - *Added.*
    - **`FlowState.AttemptsWithoutProgress` shows a run that is stuck.** It says how many executions in a row have led
      nowhere: no step, timer or child completed, and no new value stored. Watch it next to `Attempts`, which grows with
      every healthy wake-up as well.
    - **`OnBackgroundFailure` carries the job on the database transports.** `Payload` and `Headers` are new on
      `PostgreSqlBackgroundFailureContext`, `SqlServerBackgroundFailureContext` and `MongoDbBackgroundFailureContext`,
      so that the hook can keep a job for which no dead-letter copy could be written. Both can hold personal data, so
      keep them out of logs.
    - **A subscriber that receives nothing says why.** Kafka: its brokers cannot be reached or refuse the login. Google
      Pub/Sub: no streaming pull has worked for a minute. RabbitMQ: everything it may hold is waiting. NATS: the client
      has given the connection up for good, so the process has to be restarted; `NatsOpts.IgnoreAuthErrorAbort = true`,
      now in the documented examples, avoids that.
    - **A message that is given up leaves a line in the log.** On Azure Service Bus this was missing for a body that
      cannot be read (AMQP Value or Sequence, as JMS clients send), on RabbitMQ for the last attempt of a job. RabbitMQ
      also warns at start when `MaxDeliveryAttempts` is 0 and no `DeadLetterExchange` is set, and reports a stream used
      as a queue: every host gets every message there, and a failed one never comes again.
  - *Changed.*
    - **Database transports: the dead-letter copy of an early-ACKed job outlasts outages.** It is repeated for as long
      as `LockTimeout` (MongoDB: at least 90 s); an outage of more than a fraction of a second used to cost a failed job
      its copy. `PublishMaxAttempts` no longer applies to it. `OnBackgroundFailure` is called once the copy is written
      or given up, so it can come that much later.
    - **A flow that cannot go on for five minutes is requeued.** When the running jobs of a replica leave no room for
      that long, a flow whose wait is over goes back into the queue as a fresh wake-up, which an idle replica can take,
      and a warning names it. So a long job, or a lock held across an awaited step, does not stop it for good. After any
      wait for its turn it reads its ledger again, and stops if somebody has suspended or ended the run.
    - **After a crash a flow can go on 20 seconds later.** (Database transports, SQS, Azure Service Bus.) A wake-up that
      finds the lease of a dead process is put off until one `ExecutionLeaseRenewInterval` (20 s by default) past the
      end of that lease. It used to ask the store until the lease ended. `asyncresponse.flow.own_job_redeliveries` with
      `resolution` = `redelayed` counts these wake-ups as well.
    - **A flow that hands itself over goes on at once in the same process.** A wake-up that arrived before the run had
      given its lease back looked again after two seconds. It is told now.
    - **A flow that returns ends what it has left running.** A local step is waited for and its result is stored. A
      child flow is started, and the run waits for it. An awaited step or a timer that the flow no longer waits for is
      given up at once, with a warning, and leaves no waiter and no recovery registration behind. For a trigger that is
      still running the end waits one minute, and then the attempt fails. Once the run has ended, no call of its context
      runs a step or changes the outcome any more; a call left running could do both.
    - **A trigger that runs again names the local step it skipped.** After a timeout the trigger sends its request
      again, but a local step in it that has completed is answered from its checkpoint. If that step sends the request,
      nothing has been sent, and the new warning says so. Never put the request itself into a step.
    - **A trigger runs under the correlation id of its step.** A job that it enqueues carries that id, so on Kafka it
      can land in another partition, and on an SQS FIFO queue in another message group.
    - **RabbitMQ: durable timers wait longer in process.** The transport advertises half of `BrokerConsumerTimeout` as
      the time for which it can hold a delivery, not a share for each prefetched delivery, so a long timer goes through
      the queue less often.
    - **Kafka: `DetachHandlerAfter` no longer delays other responses.** On the response subscriber it only decides when
      the partition of a slow response is paused. For workers it works as before.
    - **Kafka: a stopping host returns jobs that wait for a retry.** They go back to the consumer group as soon as the
      host begins to stop, so that a live replica runs them; their attempts start afresh there.
    - **Errors about a missing type point to an unfinished deploy.** A host that gets a flow, a worker job or a recovery
      callback whose type, registration or method it does not have now says so: deploy the new version to every replica
      that reads the queue before anything starts or calls it.
  - *Fixed in several areas.*
    - **After a failover the former primary is neither used nor believed.** (PostgreSQL and SQL Server; flow stores on
      MySQL, Oracle and EF Core too.) Pooled connections kept leading to the old server, which still answers reads. A
      host took no more jobs, and a response or the only wake-up of a flow could be acknowledged for nothing. A refused
      write now empties the pool, and "nobody waits" or "no such run" counts only from a server that takes writes. Until
      the address has moved, calls fail and are repeated.
    - **A stop no longer hangs on a server that does not answer.** On the database transports a claim, a lease renewal
      or the `LISTEN` connection held it for up to a minute, and with a long `LockTimeout` an acknowledgement could use
      up the host's whole shutdown time. The PostgreSQL channel, the NATS transport and the Kafka response subscriber
      had the same fault; on Kafka it cost an early-ACK worker its queued jobs. Each of these waits has a limit now.
    - **Early ACK: a stop reports every job it leaves behind.** On SQS, Azure Service Bus and Google Pub/Sub one slow
      `OnBackgroundFailure` cut off the reports of the other jobs. On Redis and NATS jobs went unreported when the
      server did not answer.
    - **Logs and traces no longer quote what a payload type refuses.** A value that a constructor, setter, getter or
      converter objected to could appear there in the text of its exception, when a payload was read as well as when it
      was written, the input of a schedule included. The line now names the exception's type and the method that threw
      it.
    - **Logs: text from others stays on one line and is cut.** Ids and names that come from stored data or from the
      sender of a message (correlation ids, recovery keys, stream names, message ids) could write lines of their own
      into the log. This concerned all channels but the in-memory one, and the MongoDB and Azure Service Bus transports.
    - **SQS and DynamoDB: the clients that the packages create have time limits.** A try waits at most 30 s for an
      answer on SQS and 10 s on DynamoDB, and 5 s for a connection. On a connection that had died silently a call hung
      for up to 100 s per try. A client that you register keeps its own limits: set `Timeout` (on SQS above the 20 s of
      a long poll) and `ConnectTimeout`.
    - **PostgreSQL: a connection closed right after its start counts as an outage.** The channel, the transport and the
      flow store repeat the call now. The driver can report it as a bare socket error, as it does on macOS, and that was
      not recognized.
  - *Fixed in the channels.*
    - **A response is not lost while a wait is handed over.** (Redis, NATS, in-memory.) When a stopping host, or a flow
      that had lost its lease, gave its wait up, a response that arrived at that moment counted as delivered, and nobody
      had it. It now completes that wait, or goes to the next one or to the recovery callback.
    - **Database channels: a busy waiter gets progress and failures meant for it.** Progress, or a failure without a
      failure callback, was lost when it was published while the `Until` predicate was still busy and the wait had
      recovery callbacks. It is stored for the waiter now. Such a publish takes 50 ms longer, and so does one for a
      waiter that is cut off from the database: the next response must not get the same time from the server's clock,
      which SQL Server moves only every few milliseconds, or the waiter could get the last one first.
    - **Database channels: an outage no longer runs a live waiter's callback.** When the database goes away while a
      response waits for its waiter, the waiter gets `DeliveryConfirmationTimeout` again once the database is back, so a
      publish can take up to three times as long. A wait that could not be registered counts as a sign of the outage
      too. The watchdog's probe then answers "unknown" instead of "nobody waits".
    - **Database channels: one silent read no longer delays the other waiters.** It held up their responses for up to 40
      s. Silent reads and heartbeats are repeated on another connection until one answers. Waiters of one process that
      share a correlation id all get a response at once, not one behind the clean-up of the other.
    - **Database channels: a consumed response is not given to a later wait.** It could reach the next waiter with the
      same correlation id when the database answered the insert late.
    - **Database channels: a publish outlasts a restart or failover of the database.** It repeats its count of live
      waiters when that fails, so a job that publishes its own response is not run again for it.
    - **SQL Server channel: hosts no longer deadlock when they renew their waiters.** After an outage, hosts that all
      created their waiters' rows again ended in deadlocks (1205), and a registration waited for another host's
      heartbeat. These statements take no range locks any more, and in a deadlock with the clean-up it is the clean-up
      that gives way.
    - **PostgreSQL and SQL Server channels: waiting operations share one failed connection.** While the database could
      not be reached, operations that waited for the channel's first connection sat out a timeout each, one after the
      other.
    - **PostgreSQL and SQL Server channels: a failover leaves no finished wait behind.** When the clean-up of a wait met
      the former primary, its registration stayed for up to seven days. It was reported as stuck, and a late copy of the
      response could run its callback. The clean-up is repeated on the new primary now.
    - **MongoDB channel: a convention for string ids no longer breaks waits.** Every wait failed when the application
      had a mapping convention that stores string ids as `ObjectId`.
    - **Redis channel: a response reaches waiters on the primary as well.** It missed them when the publishing process
      had its own subscription on a replica.
    - **NATS channel: a refused response is no longer taken for delivered.** When the user may not publish it, the
      publish fails with an error that names the subject, and the transport delivers it again. A wait whose subscription
      is refused, or is over the server's `max_subscriptions`, fails before its trigger runs. When the server ends a
      subscription later, only a wait without callbacks fails; one with callbacks goes on and is recovered.
    - **NATS channel: a silent waiter costs later responses half a second.** After a response that nobody had
      acknowledged, each further one for the same wait took up to 7 s.
  - *Fixed in the transports.*
    - **A crash no longer uses up the attempts of flows that wait.** Every process that died cost the flow that waited
      in it a delivery attempt, so after a few crashes a flow that had never failed was in the dead-letter queue. The
      database transports and Redis do not count a delivery while its flow only waits; on RabbitMQ, NATS, SQS, Azure
      Service Bus and Google Pub/Sub (with a dead-letter policy) the flow goes on under a fresh message. Kafka never
      counted this. A flow that ends its own process, or a step that times out every time, still reaches the limit:
      after five executions in a row that led nowhere a run keeps its message.
    - **A second delivery of a running flow's wake-up is no failure.** Brokers deliver it again when a flow takes longer
      than they hold a message. On RabbitMQ, Redis and NATS that no longer counts as a failed attempt; on Google Pub/Sub
      and SQS FIFO queues it is kept back for some minutes and then goes on as a fresh message. It is not logged as an
      Error, counted as a failed job or marked as an error in traces any more, and the engine's own warning comes once
      per execution.
    - **Redis, NATS: an acknowledgement that does not get through is repeated.** One lost write left a finished job to
      run again, or to be dead-lettered. It is now repeated for as long as the message is held:
      `PendingMessageMinIdleTime` on Redis, `AckWait` on NATS.
    - **Kafka, RabbitMQ: a response outlasts an outage of its channel.** Kafka dead-lettered it after about eight
      seconds, and on RabbitMQ it used up its attempts. It is now kept, without counting attempts, for up to four
      minutes while the channel is away and for up to four more once it is back.
    - **A forged attempt count no longer stops a queue or partition.** On PostgreSQL and SQL Server one row with the
      largest possible count stopped its whole queue, and a negative one escaped `MaxDeliveryAttempts`, on MongoDB as
      well. On Kafka a made-up count or time in the `asyncResponsePutBack` header held the partition.
    - **Database transports: a job does not start on a used-up lease.** A claim that had waited for a lock could start
      its job so late that a second replica ran it as well. Such a claim is renewed first.
    - **SQL Server, MongoDB transports: a stop gives back what it just claimed.** Such a job or response is released at
      once and without a used-up attempt. It could stay locked until `LockTimeout` had passed.
    - **Redis: a running job's failed heartbeat is repeated within seconds.** It used to wait for a whole interval, so a
      short outage could start the job a second time. After a longer outage it is back about a second after Redis.
    - **Redis: a consumer whose ACL forbids scripts can settle its jobs.** It uses `XACK` and `XDEL` as two commands
      then. Without the right to `XDEL` settled jobs stay in the worker stream until it is full, and a warning says so.
    - **SQS, Azure Service Bus: each message is renewed on its own.** That starts with its receive and ends when it is
      settled, so a renewal that hangs no longer costs the rest of its batch their hold. An outage that fails many
      renewals is one warning, repeated every five minutes.
    - **RabbitMQ: a long flow no longer runs into `consumer_timeout`.** When a wait or a single step took longer than
      that, the broker took the wake-up back together with everything else the subscriber held. The subscriber now
      replaces the wake-up by a copy in time. The attempts of a flow that fails count, however long they take.
    - **RabbitMQ: jobs that only wait behind long ones are not given up.** With `MaxDeliveryAttempts` set, a quorum
      queue's job was dead-lettered after ten returns, even if it had never run. The limit follows `PrefetchCount` now.
    - **RabbitMQ: a publish that finds its queue deleted declares it again.** With `DeclareTopology` on, the job is then
      published once more. The publish used to fail, and a flow that slept was not woken up any more.
    - **RabbitMQ: a channel that does not open ends in a `TimeoutException`.** The publish looked as if its caller had
      cancelled it.
    - **Kafka: an unconfirmed copy is waited for, not written twice.** This holds for a response that goes back to the
      end of its partition, and for a dead letter.
    - **NATS: a subscriber notices a moved consumer leader within six seconds.** An idle one took up to 30 s.
    - **In-memory transport: jobs dropped at a stop are reported.** One warning says how many had not started when the
      stop had to end, and `asyncresponse.worker.jobs` counts them as `dropped`; they used to vanish without a trace. A
      flow that waits for an answer takes every stop to that point, so expect the warning at each deploy with one.
    - **In-memory transport: too many jobs at start no longer hang the host.** A hosted service whose `StartAsync`
      publishes more jobs than fit before the workers run gets an `InvalidOperationException` after 30 s that says what
      to change.
  - *Fixed in durable flows.*
    - **A step counts as completed only when its body got through.** A body that swallowed a host stop or a failed call
      of the engine was stored as completed. It runs again now.
    - **A channel that is down does not look like a failed step.** When an awaited step could not register its wait,
      flow code got a step failure, and a compensation ran for a request that had never been sent. The attempt is
      retried instead.
    - **A failed progress report does not send the request again.** When a message met a failed call of the engine, or a
      cancelled wait, inside an `until` predicate, the step started over. The next attempt now goes on waiting for the
      same answer.
    - **A local step inside a predicate runs once per wait.** At the second message of the same wait it failed as a name
      used twice. It is answered from its checkpoint now.
    - **Every call given `ApplicationStopping` hands its delivery back at a stop.** With this token local steps, child
      flows and value writes cost a failed attempt at every deploy; timers and awaited steps already did it right.
    - **A lease renewal without an answer does not cost the lease.** On a connection that a firewall had dropped
      silently a healthy flow lost its lease. A renewal is given up after a third of `ExecutionLeaseDuration` and sent
      again, also on Oracle, where it took 55 s. The end of an execution does not wait for it either.
    - **A run whose ledger is full can still be ended.** At the store's size limit neither `Failed` nor `Succeeded`
      could be stored. The reason is now shortened to what fits, and the log has all of it. A failure that is retried
      reaches the transport as itself, not as a `FlowStateTooLargeException`.
    - **`OnStepCompletedAsync` also reports responses stored after a lost lease.** Such a response is no longer logged
      as discarded.
  - *Fixed in the flow stores.*
    - **PostgreSQL, SQL Server, Oracle: a missing expiry index fails no operation.** Every operation on an existing
      table failed when the login may not create the index, or while the table was busy. It is one warning now, and a
      later clean-up tries again. An index that begins with `expires_at_utc` is accepted under any name. On a large
      table create it before the rollout, because writes wait while it is built.
    - **Clean-up no longer waits behind a locked row.** (PostgreSQL, SQL Server, MySQL, EF Core.) It leaves out a run
      that somebody has open and removes the others; one such row used to hold up the whole batch.
    - **A statement that the server has rolled back is repeated.** A deadlock on PostgreSQL, SQL Server or MySQL, or a
      serialization failure on PostgreSQL under a raised `default_transaction_isolation`, ended the execution of the
      flow. The EF Core store repeats it on these servers too.
    - **SQL Server flow store: a trigger no longer decides on leases.** Rows that a trigger on the flow table changed
      counted as the store's own, so two workers could execute one run. With EF Core such a trigger still has to begin
      with `SET NOCOUNT ON`.
    - **SQL Server flow store: large ledgers load much faster.** The time grew with the square of the size, and 16 MB
      took about 10 s. It now grows with the size. The EF Core store still loads the old way.
    - **A flow id that ends in a space is not found.** (SQL Server and MySQL, also with EF Core.) These servers ignore
      the space, so the id led to the run without it, and the call failed with `FlowStateUnreadableException`.
    - **Oracle flow store: a table behind a PUBLIC synonym is used.** The store created a second, empty one beside it.
    - **MongoDB flow store: every call has a time limit.** It is 30 s, and for writes the `wtimeout` on top. On a
      connection that a firewall had dropped silently, a checkpoint, a lease renewal or `StartAsync` could wait about 15
      minutes.
    - **MongoDB flow store: a long index build no longer holds up flows.** The build of the TTL index goes on in the
      background and is reported in the log.
    - **DynamoDB flow store: a table in status `UPDATING` is used.** While auto scaling, a new index or another change
      of the table was under way, newly started hosts failed every flow operation.
    - **Cosmos DB flow store: a throttled request is repeated for 15 seconds.** A 429 that was left after the SDK's own
      tries failed the checkpoint, and the finished step ran again. The store waits at least as long as the service
      asks.
  - *Fixed in recovery and metrics.*
    - **A resume callback that fails briefly is repeated within its delivery.** When its store or broker was away for a
      moment, it used up all attempts of the response within milliseconds on a broker that redelivers at once. The
      ingress now calls it up to three more times within about two seconds, and then hands the response back. So the
      callback can run several times per delivery, and has to stay idempotent.
    - **A wait that its response completes does not run its callback too.** That happened when the publisher counted
      nobody (Redis, with the subscription on a replica), or when the wait ended while the response was being
      dispatched.
    - **Stored text that is not valid Unicode counts as unreadable.** Half a surrogate pair in a job, a recovery
      registration or a flow ledger threw an `ArgumentException`. Such a job is now acknowledged and counted as
      `rejected`, and one such row no longer fails the whole watchdog scan.
    - **`asyncresponse.lost_subscriber.dispatches` also counts failed callbacks.** Each failed attempt counts, with the
      new tag `failed` set to `true`; every other measurement has it at `false`.
  - *Testing kit.*
    - **`IAsyncResponseIngress` from `harness.Services` moves the virtual clock.** It passes its own short pauses by
      itself, up to 1.75 s in all, as `PublishAsync` does. So a test can await a webhook whose recovery callback fails.
    - **The harness sees runs that a test drives itself.** For runs through `Engine.FlowExecutor` the clock waits for
      their code, and a simulated restart is refused while they work.
    - **`DropAmbientContext` asks the callback authorizer first.** It is asked before the job's own context is restored,
      as on a broker. A test whose authorizer reads ambient state can fail now.
  - *CI and releases.*
    - **Releases are pushed from a job of their own.** `publish.yml` builds and tests in one job and pushes from a
      second one in the GitHub environment `nuget`, after a green CodeQL run of the commit. Maintainers have to move
      `NUGET_API_KEY` into that environment; "Releasing" in docs/operations.md has the steps and the settings that
      protect the key. The benchmark, load-test and coverage workflows publish from jobs of their own as well.
    - **One version never mixes packages of two commits.** The push stops before its first package when nuget.org has
      the version from another commit. A repeated push also sends the symbol packages that had failed. A project that
      was not packed, or not for every framework, fails CI and the release.
    - **CI covers more servers, frameworks and time zones.** Every push runs the stress harness, the Redis tests on
      Redis 6.2 and one unit-test leg outside UTC. A weekly job adds RabbitMQ 4, MariaDB and the packages' .NET 8 build.
    - **The transport contract has seven more facts, 24 in all.** Among them: jobs run while a flow waits, one busy
      waiter does not delay the others, and a sleeping run survives a deploy. New are also a PostgreSQL failover with
      three hosts at work, and two replicas with one cron schedule. `ASYNCRESPONSE_ITEST_TFM=net8.0` runs the
      integration suite on .NET 8; `ASYNCRESPONSE_ITEST_RABBITMQ_IMAGE` and `ASYNCRESPONSE_ITEST_MYSQL_IMAGE` replace
      those servers.
  - *Documentation.*
    - **The compensation sample keeps its decision when the flow runs again.** The old one forgot it, and its exception
      filter took an `HttpClient` time-out for an interruption. If you have copied it, compare it with "Compensation" in
      docs/durable-flows.md: store the decision with `SetValueAsync` before anything is undone, and exclude
      `DurableFlowInterruptedException` and `DurableFlowLeaseLostException`, not every `OperationCanceledException`.
    - **The sample's public `/healthz` route shows the status alone.** Correlation ids, payload types and store errors
      appear only with the test endpoints on. If you have copied the route, check what yours shows.
    - **A remote system can be limited to sending responses.** On the database transports the right to answer is also
      the right to insert jobs. docs/postgresql.md and docs/sqlserver.md have a ready policy against that; MongoDB has
      no such rule.
    - **Redis: trim response streams by age, not by length.** `MAXLEN` deletes responses that nobody has read.
      docs/transport-semantics.md has the command (`XADD … MINID ~`).
    - **Kafka: a new consumer group runs every retained job again.** docs/transport-semantics.md says how to take the
      offsets of the old group along.
    - **Schedules outside UTC need the same time-zone data on every replica.** Otherwise one occurrence can run twice.
      See docs/timers-and-scheduling.md.
    - **The document stores' limits are written down.** The MongoDB flow store does not support Amazon DocumentDB. The
      rights that the DynamoDB and Cosmos DB stores need are listed, and what throttling does on Cosmos DB.
- **Round-69 review (2026-12-23, whole repository, checked against real servers): responses no longer get lost over a
  short database outage or behind a busy waiter, a job no longer outlives the transaction it was published in,
  recovery works on Redis Cluster and next to other listeners, and about ninety further fixes.**
  - *Upgrading: what can need a change on your side.*
    - A value tuple as flow input, child input, job argument or callback argument throws `ArgumentException`, also
      inside a collection or your own type. JSON never stored its items. A schedule with such an input fails the host
      start.
    - Inside a `TransactionScope`, `IDurableFlows.StartAsync` publishes once and leaves the ledger to the worker:
      `GetStateAsync` returns null until a worker has received the job. A publish on the PostgreSQL and SQL Server
      transports is likewise tried once there; repeat the whole unit of work when it fails.
    - Hosts that used to start with a setup that could not work now say so at start: a flow table, collection or
      container the store refuses (all stores), an EF Core ledger column with a length limit (Oracle's default
      `NVARCHAR2(2000)` is one, MySQL's `text` another), a `CosmosClient` whose `ReadConsistencyStrategy` weakens its
      reads, a callback authorizer that refuses the flow engine's own methods, a JetStream stream over the NATS
      channel's response subjects, and Kafka settings that switch off commits or the brokers' confirmation
      (`EnableAutoCommit = false`, `AutoCommitIntervalMs = 0`, `EnableAutoOffsetStore = true`, `EnableDeliveryReports
      = false`, `EnableBackgroundPoll = false`, `Acks = None`). A server that cannot be reached never stops a start.
      If a hosted service of your own migrates the table, do it in `IHostedLifecycleService.StartingAsync`, which runs
      before every `StartAsync`, or register it before `AddAsyncResponse()`.
    - Rights: the Oracle flow store needs `SELECT` on its table (`READ` is no longer enough, because it locks a row
      before it changes it), and a Kafka application should be allowed to write to its response topic (see Kafka).
    - NATS packages always write plain UTF-8. Only if your `NatsConnection` has a JSON serializer registry: stop all
      hosts of the previous version first, they would acknowledge the new messages without running them.
    - A worker job or callback whose method returns `IAsyncEnumerable<T>`, an iterator or an awaitable other than
      `Task`/`ValueTask` is refused; it used to count as done without having run. Work saved only in `Dispose` no
      longer makes a finished job repeat when it fails: save it in the job's method.
    - Callback predicates and custom authorizers are asked twice when a message spells a service other than by its
      full name; both answers must be yes.
    - Flow code: a timer or child flow that would suspend the run from inside the trigger of an awaited step is
      refused (await it in a step of its own before), asking a step that completed without a result for one throws
      (give such a step a new name), and step names with half a surrogate pair are refused.
    - Testing: a crash armed with `CrashBeforeStep`/`CrashAfterStep` that never fires fails the disposal of the
      `FlowTestHarness` and names the step.
  - *Responses and outages.* On the PostgreSQL, SQL Server and MongoDB channels a response for a wait without a
    recovery callback is never taken off the live path any more: it stays stored until its waiter takes it, however
    busy the `Until` predicate is and also when the waiter's row lapsed in an outage. After an outage a publish that
    counts no waiter waits up to 20 s (`RecoveryStateUnconfirmedException`, the transport delivers again) before a
    recovery callback runs. Errors of a server that is failing over, starting, read-only or out of resources
    (PostgreSQL, SQL Server, MongoDB, Redis) hand the response back to the transport instead of failing its waiter,
    and recovery callbacks also wait while a full or read-only database lets nobody renew a registration. A claim or
    page read on a dead connection is repeated, a stored response that vanished in a failover fails its publish, and a
    wait that ends beside an open claim says `AsyncResponseIndeterminateDeliveryException`.
  - *Durable flows.* A response that reaches a step while the flow store is down is kept and stored when it is back;
    one that can never be stored (over `MaxStateBytes`) ends the run with a message that names step, size and limit. A
    step whose request was never sent, because the checkpoint before it failed after the store had applied it, sends
    it on the next delivery. At host stop an awaited step waits a moment longer (at most 5 s) and then hands its wait
    over like a timer, with its deadline and recovery registration, so a wait across many deploys no longer uses up
    the delivery attempts. A failed store call on a child's or parent's ledger is no longer taken for a failed step. A
    restart leaves no registration behind that later looked like a stuck flow. A run executes under the ambient
    context it was started with, also when that was none; the context of whoever wakes it only serves to find it. The
    engine's own wake-ups stay outside a transaction that flow code holds open. The lease is renewed through a store
    instance of its own, a flow class that accepts several inputs runs with each, a start job that claims finished
    steps is refused, and an occurrence older than `StateExpiry` counts as missed instead of running twice.
  - *Transactions.* SQL Server could commit a job, and everything after it, although a deadlock had rolled the
    caller's transaction back. The flow stores no longer join a caller's `TransactionScope`: a failed statement could
    silently undo the caller's writes on PostgreSQL. A publish in an open transaction no longer blocks others on SQL
    Server. In-memory jobs no longer run inside their publisher's transaction.
  - *Flow stores.* DynamoDB, Cosmos DB (gateway mode) and EF Core with retries: a checkpoint that the client library
    sent twice counts as written instead of lost. SQL Server and EF Core pin READ COMMITTED, so a pooled Snapshot
    session no longer breaks a checkpoint (3960). PostgreSQL before 13.23, 14.20, 15.15, 16.11, 17.7 and 18.1 could
    delete a run that had just been created under a reused id. Oracle: a change behind a locked row ends after 25 s
    and is not applied later, and no operation waits longer than 55 s for a server that does not answer (the driver's
    own limit does not work through proxies that drop its signal). Callers behind a failed first connection fail
    together with it. A user with data rights only can use a finished table. MongoDB accepts a host-wide string format
    for `long`; MySQL's one-time `utf8mb4` conversion is no longer cut off after 30 s.
  - *Database channels and transports.* A poll reads what is new instead of all that an id has kept. Clean-up skips
    rows that others have locked and also removes the registrations of crashed hosts. SQL Server caches one plan per
    statement, its channel is back about a second after the server (it could take a minute), and the heartbeat of a
    busy host no longer locks the whole subscriber table. A start on a complete PostgreSQL schema sends no DDL and
    takes no lock, and a missing `GRANT` is reported as one. Several PostgreSQL hosts mean the primary. MongoDB calls
    and change streams have time limits; on a connection that died silently they used to wait for the operating
    system. An index build that takes longer than 30 s goes on in the background instead of holding up the host. A
    finished job is acknowledged for as long as its lease can last, so a database that refused connections for a
    second no longer makes it run again.
  - *Redis.* Recovery works on a cluster without `allowAdmin`; a client that listens by pattern no longer passes for a
    waiter; a process no longer declares its own live waiter lost. Registering a wait takes one command and ending it
    two, instead of transactions that held the shared connection for a round trip each. A running job may fill the
    worker stream up to twice `StreamMaxLength`, so it is not refused by the stream it is part of.
  - *NATS.* A publish or probe during an outage ends (30 s for a response) instead of waiting for the reconnect. A
    deleted recovery bucket is created again. A leader cut off by a partition no longer decides that nothing is
    registered. A message the client cannot decode is dead-lettered instead of acknowledged as empty, and so is a job
    close to `max_payload`. Created consumers filter for the transport's subject.
  - *RabbitMQ.* New `PublishTimeout` (30 s) bounds every publish, and publishes are held back while the broker blocks
    the connection. `MaxDeliveryAttempts` counts exactly on quorum queues; a job that kills its process is given up
    after ten returns there. A classic queue cannot count that, which the docs now say. Parks and dead-letter copies
    have a connection of their own. The background failure report carries the whole message. The docs told deployments
    to separate by queue name alone; they need an exchange and routing key each, and the start warns.
  - *Kafka.* A replica that waits for its last job during shutdown no longer freezes its consumer group and lets the
    job finish. A flow's wake-up that finds the flow running on another replica
    (`DurableFlowLeaseContendedException.IsHeldByOwnJob`, for transports of your own), and a response whose channel
    cannot tell yet whether its waiter lives, no longer use up attempts. Such a response is tried again for up to four
    minutes; after ten seconds it is written to the end of its partition once more (header `asyncResponsePutBack`), so
    that the responses behind it do not wait. A full early-ACK queue no longer downloads its backlog again and again.
    The broker no longer creates missing topics with its own defaults. The docs now say how many jobs one replica
    really runs at once.
  - *Azure Service Bus, SQS, Google Pub/Sub.* New `RedeliveryDelay` (5 s) on Service Bus: a failed message used to
    come back at once, so a one-second outage of a dependency dead-lettered it. The failure reports of SQS and Service
    Bus carry the message. Renewals, settlements at the stop and Service Bus sends have limits of their own. A Pub/Sub
    pull refused with `CANCELLED` is opened again.
  - *Core and security.* A malformed response body no longer appears in logs, traces or the waiter's exception. An
    authorization rule that leaves a service out is no longer bypassed by another spelling of its name. Names from
    messages build no types that nobody registered, and ids from the worker stream are escaped in log lines. A
    callback runs without the publisher's tenant when its registration has none. In-memory: a predicate that enqueues
    a job, or never returns, no longer stops the worker or its publisher for good, and a dispose no longer overtakes
    an accepted response. A service that throws in `Dispose` no longer fails work that is done.
  - *Testing kit.* `DropAmbientContext` runs jobs without their publisher's `AsyncLocal` state, as a broker does. The
    first `AdvanceAsync` no longer skips cron occurrences, unnamed replies find the open wait, and your own hosted
    services get their full time to stop.
  - *Tests and CI.* The container batches can now break connections (`FaultProxy`), share a server with somebody else
    and use a failing caller transaction; the flow-store contract lets owners compete. CI no longer retries an
    application that does not start, judges a dead test host as a failure, checks that every package pins its
    siblings, survives an outage of NuGet's advisory feed, and tests Redis 6.2 weekly.
- **Round-68 review (2026-12-22, whole repository, together with a refresh of every dependency): an
  awaited step no longer waits out its timeout for an answer another process already recovered, an
  outage no longer costs a live waiter its recovery registration, and more than a hundred fixes in all.**
  - *Dependencies — the packages' minimum versions are raised.* Microsoft.Extensions.* and
    Microsoft.Data.Sqlite 10.0.16, EF Core 8.0.34 (net8.0) / 10.0.16 (net10.0), StackExchange.Redis
    3.6.0, NATS.Net 3.4.1, RabbitMQ.Client 7.3.1, Confluent.Kafka 2.16.0, Npgsql 10.0.4,
    Microsoft.Data.SqlClient 7.1.2, MongoDB.Driver 3.14.2, MySqlConnector 3.0.0, Oracle 23.26.401,
    Microsoft.Azure.Cosmos 3.65.0, AWSSDK.SQS 4.0.100.26, AWSSDK.DynamoDBv2 4.0.110.3 and
    Google.Cloud.PubSub.V1 3.40.0. The Azure Service Bus and Oracle packages also pin patched
    `System.Text.Json` / `Microsoft.Bcl.Cryptography` for net8.0. Three client changes reach
    applications: MySqlConnector 3.0 is a major release; RabbitMQ.Client 7.3 checks the host name of
    an `amqps://` connection string against the broker's certificate, so a certificate that does not
    list the alias or IP address in use is now refused; and NATS.Net 3.4 always uses TLS for a
    `tls://` or `wss://` URL — one such URL in a list requires it of every server, `ws://` is refused
    when TLS is required, and custom sockets must declare TLS support.
  - *Behaviour changes to check when upgrading.* With early ACK on **both** subscribers, Azure Service
    Bus, SQS and Google Pub/Sub now sum both stop paths against `HostShutdownTimeout`, as the other
    transports already did (their defaults need 50 seconds). `StepAsync<TResult>` and `SetValueAsync`
    store public fields too: a value tuple used to be stored as `{}`, so a re-run of the flow (for a
    flow value, already the next `GetValue`) went on with default values. A type that keeps something
    large or secret in a public field now writes it to the store, and a tuple with an item that JSON can
    write but not read back, such as an interface, now fails the re-run at its step and throws from
    `GetValue`. A lazy sequence comes back from its JSON on the first run as well, instead of being
    evaluated twice; inside a tuple or a record it still is, so call `ToList()` on it there.
    The Redis and NATS channels throw `RecoveryStateUnconfirmedException` (still an
    `InvalidOperationException`) while they cannot tell whether a waiter is live. SQS
    `PublishRetryBaseDelay` defaults to 500 ms (was 50 ms): a configuration that lowers only
    `PublishRetryMaxDelay` below that must set the base too. The metric
    `asyncresponse.channel.sweep.duration` uses the tag `channel`, like every other channel metric:
    adjust dashboards.
  - *Durable flows.* An awaited step looks at its own ledger while it waits (after one minute, then at
    doubling gaps of up to fifteen) and continues with a response another process recovered; the same
    look frees the worker slot of a run failed or suspended elsewhere. Overlapping ledger writes of one
    execution — progress reports or `SetValueAsync` from parallel work, or during a re-attach — take
    turns: they could fail the delivery, or leave a ledger that never loaded again. A host suspended for
    longer than its lease (sleep, a paused VM), or an observer that outlasts it, is no longer followed
    by the next step's side effect. An awaited step keeps its recovery registration when an execution
    ends without the answer — a lost lease, also when an `until` predicate finds out because its
    progress report is refused, or a failure outside the wait — so a response that lands before the
    re-attach is recovered. A progress report held back is stored before the next local step's body. A
    failure message is cut at 8,192 characters in the ledger, so one larger than the store's limit no
    longer leaves the run `Running`. `OnRunAttemptFailedAsync` reports `Running` when the store refused
    to record a finished run. A flow with a missing dependency fails with the container's message. A
    step result that JSON cannot read back is reported with a warning on the first run, not only by the
    failing re-run, and so is a result or a flow value stored without its public fields because JSON
    cannot write one of them (a delegate, a `NaN`). An awaited step of a child no longer rewrites every
    ancestor's ledger. A scheduled flow no longer skips an occurrence that fell due during a slow start,
    and a clock set back no longer silences schedules or progress reports.
  - *Recovery and messaging.* A response whose channel stays out of reach for the ingress's whole retry
    ladder (a lost connection, a client timeout, a database failing over) goes back to the transport; it
    used to fail its waiter when that failure got through just as the channel came back. A late
    successful response no longer fails its flow because the restarted process has not loaded the
    payload type's assembly yet; an unresolvable payload type is logged as an error. A payload published
    as `IAsyncResponsePayload` keeps its data, and the type discriminator its base type declares, instead
    of arriving as `{}`. A worker job of a newer schema is redelivered instead of acknowledged and lost.
    `SetException` reaches the waiter on every channel even when the exception's `Message` or
    `StackTrace` cannot be read. The in-memory channel keeps a registration for the whole wait and shows
    `Until` the wait's correlation id again. A context propagator's failed cleanup no longer fails a
    finished job.
  - *Redis channel.* The failover grace now also covers an outage the client did not report, and any
    node waiters may have been subscribed on: a replica that carried one, an old primary that is a
    replica by now or no longer listed. Such a node also keeps a zero subscriber count unknown while it
    does not answer the liveness probe. A waiter on another node than the one a publish goes to (a
    replica, after the primary's pub/sub connection was gone for longer than a reconnect takes, or a
    cluster slot owner demoted in place) no longer makes every progress publish fail: the second publish
    goes straight to that node.
  - *NATS channel.* A reconnect is noticed from the answer itself, not only from the client's event. A
    response is no longer reported as delivered when the publisher's own connection dropped or died
    before the acknowledgement, or when the server's "no responders" came back too late to be heard.
    Creating a waiter whose connection is lost meanwhile fails as soon as the client reports it, not up
    to a minute later, and no longer as a cancellation. A step no longer mistakes a response delivered
    during its dispose for none.
  - *Database channels.* A response being claimed while the host stops is delivered instead of lost, and
    a waiter whose claim had been sent but fails at that moment ends with
    `AsyncResponseIndeterminateDeliveryException` instead of a cancellation. A hung heartbeat or read on
    a dead connection no longer routes live waiters to recovery. Bursts for different correlation ids
    are dispatched up to eight at a time, and a waiter that leaves no longer makes the channel re-read
    an id's whole history. Responses claimed for recovery no longer resend their envelope on every
    sweep. A refused waiter leaves no registration behind. **SQL Server** works with a login that has
    only data rights, finds late-committing responses within the confirmation budget
    (`HistoryReconciliationInterval` is capped at half of `DeliveryConfirmationTimeout`), reports
    cancellation as `OperationCanceledException`, and survives a server-wide `NOCOUNT`. **PostgreSQL**
    stamps a response when its row is written, so a large one no longer sorts behind newer ones.
    **MongoDB** components on different clusters may share names again (driver 3.14.1+ made startup fail
    with a false collision), and a host-registered `Guid` serializer or a throwing logger no longer
    breaks it. With `AutoCreateSchema = false` absent tables are named, and both guides carry the full
    script.
  - *Database transports.* A publish inside a `TransactionScope` is no longer rolled back silently by a
    failed dead-letter prune, nor joined by the startup DDL; the prune starts once the transaction has
    ended. A SQL Server subscriber's claims no longer fail with error 650 after a `TransactionScope`, or
    any SERIALIZABLE transaction over the same connection string, left its isolation level on a pooled
    connection. Early-ACK jobs still queued at a stop are dead-lettered and reported even if every worker
    is busy; the dead-letter copy is retried through transient faults, and an unreadable exception
    message no longer prevents it. PostgreSQL and MongoDB push wakes reconnect quickly and pick up jobs
    published while they were down. MongoDB retries a paused connection pool and removes an unreadable
    document without scanning.
  - *RabbitMQ.* Handlers run outside the client's dispatch loop, one at a time as before: jobs waiting
    behind a running handler no longer run twice when the broker cancels the consumer for
    `consumer_timeout` (quorum queues on RabbitMQ 4.3+; a delivery held for about
    `BrokerConsumerTimeout` tells it from a deleted queue, whose waiting jobs still run here), and a
    stop keeps to its budget (it could overrun by more than twenty seconds), also when it lands while a
    connection or channel is still being built against a broker that does not answer. A lost consumer's
    replacement waits at most `BackgroundDrainTimeout`. Disposing the publisher no longer waits for
    reconnecting publishers.
  - *Kafka.* Publishing recovers on a new producer after a fatal client error instead of failing until
    the process restarts. A message that cannot be dead-lettered holds only its own partition; the
    subscriber no longer restarts, so long jobs elsewhere are not run again. A stop commits every handler
    that finished, also behind one still running, and a stopping host leaves the group once nothing it
    could still commit is running. When several replicas stop together, a finished job is committed as
    long as its partition is with its replica, or comes back while that replica is still in the group; a
    job whose partition has gone to another replica for good runs again (at-least-once). Jobs without a
    correlation id spread over the partitions.
  - *Azure Service Bus, SQS and Google Pub/Sub.* Pub/Sub replaces a client after an error the SDK does
    not retry, even while handlers run, and one that ends without an error; its response subscriber
    leaves an early-ACK worker its stop path. A Service Bus message's lock is renewed until its complete
    or dead-letter has gone through, so a slow one no longer lets a finished job run again; closing a
    receiver no longer holds a stop for the SDK's sixty seconds, and a failure whose `Message` throws is
    dead-lettered. SQS retries refused and reset connections and KMS throttling, and warns once when a
    heartbeat outlives its receipt.
  - *Every early-ACK transport.* An `OnBackgroundFailure` callback that works synchronously, or blocks,
    no longer holds a stop past the reserve kept for the reports; the reports it kept from being made
    are counted in the log.
  - *Flow stores.* A MySQL server that accepts connections but never answers no longer holds the host
    start past five seconds; `No Backslash Escapes=true` no longer refuses ledgers that fit; a ledger over
    `max_allowed_packet` is refused in that variable's name. Cosmos DB requests that find no primary
    during a failover (503/21015) are repeated for about fifteen seconds. The DynamoDB client the package
    creates retries at least ten times again (AWSSDK.Core 4.0.103 had cut the default to three).
  - *Startup and hosting.* A `StateExpiry` at or below the channel's default wait timeout is a startup
    warning now, not a refusal: an awaited step keeps its ledger for the whole wait whatever its timeout,
    and only a wait made through `IAsyncResponseBuilder` inside a step can outlast it. A host without a
    response channel, or with a scheduled flow but no flow store, fails with the setup guidance even when
    a hosted service needs the missing part, instead of a container error about an internal type. A
    recovery scan that fails with an exception whose `Message` cannot be read no longer stops the host;
    the health check reports it as Degraded.
  - *Testing package.* `AdvanceAsync` no longer moves the virtual clock under running code: a trigger, or
    one run working while another one parked, could see it jump, so steps timed out, requests were sent
    twice and timers started 20–30 seconds late. A step whose failure the flow catches, or one still
    saving its answer, no longer counts as parked, `ReplyAsync` no longer returns the correlation id of a
    wait the flow has given up, and a simulated restart no longer cuts that save off. Starting a flow
    under the id of an expired or deleted run no longer answers with the old run's result. The harness
    validates `ValidateOnStart` options, calls `IHostedLifecycleService`, runs the watchdog without
    random jitter, and reports a background service that failed: in its timeout messages, and by throwing
    when it is disposed. `RealTimeGuard` accepts `Timeout.InfiniteTimeSpan`.
  - *Tests and CI.* The load-test gate fails a scenario that completed no request. The watchdog tests no
    longer wait out a random start delay of up to 30 seconds, and several unit tests no longer fail when
    the machine is slow. The automatic re-run of a failed run on `main` also restarts a job that no
    hosted runner picked up, and no longer takes a job that ran out of time along with one that may be
    retried. CI artifacts expire after 14 days (on the 90-day default they filled the storage quota, and
    every job failed at its upload). `coverlet`, ReportGenerator and the pinned GitHub Actions are
    current, and Dependabot no longer proposes the majors `Directory.Packages.props` holds back on
    purpose.
- **Round-67 review (2026-10-08, second pass over the round-66 fixes): a stale reconnect no longer
  ends the Redis failover grace, and RabbitMQ's park-at-cap path closes two gaps.**
  - *Redis channel.* A `ConnectionRestored` for an earlier blip that is handled after a newer
    failure of the same node no longer marks that node connected, so the failover grace the newer
    failure started still covers the liveness probe.
  - *RabbitMQ.* Parking a delivery at the attempt cap skips a recovered channel object whose
    delivery token was cancelled (the round-65 "channel gone" check had not reached that path), and
    a handler exception whose `Message` getter throws no longer fails the dead-letter properties —
    on the park path or on the early-ACK burial, where it lost the only copy of an ACKed job.
- **Round-66 review (2026-10-08, fixpoint re-review of the round-65 changes): a renamed child flow
  no longer fails its parent, and three more fixes.**
  - *Durable flows.* A parent woken after its child finished no longer fails terminally when the
    child class was renamed or its input edited since the child was created; the settled child
    outcome is returned (the breadcrumb already proves the child is this step's).
  - *RabbitMQ.* An ack-after-handler subscriber's stop-time in-flight wait now reserves the other,
    early-ACK subscriber's whole stop path (cancel, `BackgroundDrainTimeout`, close) out of
    `HostShutdownTimeout`, so a mixed worker/response pair no longer cuts the early-ACK
    subscriber's drain short.
  - *Database channels.* A dispatch pass that resets for a registration change also consumes a
    pending local-dispatch-failure rewind, so the next pass no longer resets a second time and
    re-admits rows that are still queued.
  - *NATS channel.* A throwing logging provider no longer replaces the retryable "found no
    responders twice" liveness-contradiction exception or skips its span tag, nor the "could not be
    probed" outcome of a subscriber probe that faulted.
- **Round-65 review (2026-10-07, whole-repository seven-perspective review of `6d7e1ae`): the Redis
  worker stream no longer evicts unprocessed jobs, and 32 further findings are fixed.**
  - *Redis transport — behaviour change.* `StreamMaxLength` is now a capacity enforced by refusal,
    not an `XADD … MAXLEN` trim: past the cap Redis deleted the oldest entries whatever the worker
    group had read, so jobs never read and jobs pending in a handler (durable-flow wake-ups
    included) vanished with no dead-letter copy. A full worker stream now first drops only entries
    the worker group has settled (`XTRIM … MINID` below its last-delivered and oldest pending ids),
    then refuses the publish (`RedisServerException` `ASYNCRESPONSE_STREAM_FULL`, retried within
    `PublishMaxAttempts`). With a capacity set, worker settlement is `XACK` + `XDEL` in one script, so
    settled entries no longer occupy the stream (`StreamMaxLength = null` keeps `XACK` only). The ACL must also allow `XINFO`, `XLEN`, `XTRIM` and `XDEL`.
    `UseApproximateStreamTrimming` now applies only to the dead-letter stream. A handler exception
    whose `Message` getter throws no longer loses an early-ACKed job's dead-letter copy.
  - *Durable flows.* A late failure or response for an awaited step that already faulted on its
    correlation id is ignored: a crashed worker's surviving recovery registration no longer fails a
    run that caught the timeout and moved on, nor a run backing off before restarting the step, and
    a late response is not checkpointed into the faulted step. A lost execution lease now reaches
    flow code as the new `DurableFlowLeaseLostException` (derives from `InvalidOperationException`);
    compensation filters should exclude it next to `OperationCanceledException`. The lease's local
    deadline is measured on the monotonic clock. Every executor and scheduler log line is guarded,
    so a throwing logging provider no longer rewrites a Succeeded ledger, fails a committed park,
    doubles a same-JobId copy, dead-letters a start that created its ledger, loses an undispatched
    scheduled occurrence or stops the host.
  - *Recovery.* A resume callback that can never be wired up (unauthorized, unresolvable, not
    registered) fails only its own registration through that registration's failure callback; the
    ingress no longer escalates it through `SetException` for the whole correlation id, which also
    failed and deleted a sibling registration whose payload said `KeepWaiting`. Callback targets can
    no longer name `Dispose`/`DisposeAsync`. Recovery payload type names are checked against their
    generic definition before any closed type is constructed (arrays refused). The health check
    bounds and escapes stale-entry ids and type names. The recovery watchdog's logging is guarded.
  - *Core.* `For<T>()` with a generated correlation id no longer writes it into the caller's
    ambient context, so a worker handler that awaits a nested request still stamps follow-up jobs
    and `Placeholder.CorrelationId()` with its own job's id. In-memory channel: an exception whose
    `Message` getter throws no longer hangs the waiter, and a throwing logging provider no longer
    reports a delivered publish as failed or skips the timeout metric.
  - *Redis and NATS channels.* For 90 s after this process's connection comes back from an outage,
    a zero `PUBSUB NUMSUB` / NATS "no responders" is no longer proof that no waiter is live (waiters
    dropped by the same outage may still be re-subscribing); the lost-subscriber publish throws and
    the response survives through redelivery. A Redis waiter whose timeout exceeds
    `RecoveryStateExpiry` keeps its registration for the whole wait. On NATS, whose bucket `MaxAge`
    caps every entry, such a wait still runs without recovery for its tail and is now reported by
    a warning.
  - *PostgreSQL and SQL Server channels.* Channel statements never join an ambient
    `TransactionScope` (a response published inside one was invisible to other processes until
    commit, so its own publisher claimed it for recovery under a live waiter; SQL Server promoted
    to a distributed transaction), and the background loops no longer run in the execution context
    of the request that created the first waiter (trace parent, log scope). A delivery-carrying
    sweep cadence above half of `DeliveryConfirmationTimeout` is warned at construction (MongoDB
    too); a waiter whose timeout exceeds `RecoveryStateExpiry` keeps its registration for the whole
    wait. The recovery-state reader's outcomes survive a throwing logging provider.
  - *Database transports.* PostgreSQL, SQL Server and MongoDB retry a transient fault on the fenced
    ACK/NAK (at most four attempts, within a third of `LockTimeout`), so one lost round trip no
    longer re-runs a completed job.
  - *MongoDB.* The channel and transport pin every stored instant to a BSON date whatever `DateTime`
    serializer the host registered (a host-wide string representation sent every response to
    recovery; a host string serializer made the transport dead-letter every job unexecuted). The
    channel and flow store create indexes with `w: 1`, and the transport's change-stream wake
    projects events down to `available_at`.
  - *RabbitMQ.* Deliveries the client buffered when their channel died are neither started nor
    settled (they ran a second time after the broker's requeue); an early-ACK delivery parked on a
    full queue is handed back when its channel dies. Stop and the publishing transport's dispose
    keep to `ShutdownTimeout` against an unresponsive broker (abandoned close, background abort).
  - *Google Pub/Sub, Kafka, Azure Service Bus, SQS.* The Pub/Sub subscriber stop is bounded by
    `ShutdownTimeout` (the SDK's stop waits for every running handler). A Kafka dead-letter produce
    abandoned at its bound is reported as unconfirmed, not lost, and its real outcome is logged. The
    Service Bus and Pub/Sub early-ACK dispatchers survive a throwing logging provider at
    construction. **SQS** rejects a half-configured static credential pair at startup instead of
    silently using the ambient credential chain.
  - *Startup validation — behaviour change.* With early ACK on **both** subscribers, Redis, Kafka and
    RabbitMQ now sum both stop paths against `HostShutdownTimeout`, as NATS and the database
    transports already did. MySQL `UseAffectedRows=true` and an EF Core context that does not map
    the ledger (or leaves `flow_id` case-folding) fail the host start. The MySQL store learns the
    server's `max_allowed_packet` at host start and refuses a ledger whose escaped size exceeds it
    with `FlowStateTooLargeException`, instead of failing every redelivery with error 1153.
  - *Testing package.* `AdvanceAsync` no longer moves the virtual clock under a job still running
    engine code (the lease's renew and deadline timers counted as "a wait began", so a just-started
    flow's first pass ran 20 s late and parks could be refused). New
    `AsyncResponseTestHarnessOptions.MaxStateBytes` gives the harness store a production store's
    ledger budget.
  - *Build and CI.* `publish.yml` publishes a tag only after the commit's `ci.yml` run on `main`
    concluded `success`. CI runs the package-dependency pin check. The retry classifier treats
    SQLite "database is locked" as a flake only in the EF Core storm tests. Integration-test,
    sample AppHost and docker-compose images are pinned by multi-arch digest.
- **Round-64 review (2026-10-07): a throwing logging provider no longer fails a committed
  checkpoint.** The ledger-size warning and the step-completed debug line both ran after the
  durable save, so a provider that threw there failed a step whose result was already persisted
  (and the warning band never advanced, so every later save repeated it); the store-outage log in
  the ancestor-retention extension could replace the store's own exception that the caller
  classifies; and an awaited step's re-attach debug line and its in-flight-ceiling warning, both
  logged after its wait was checkpointed (and, for the warning, after the request was sent),
  faulted the step. All of these are now guarded.
- **Round-63 review (2026-10-07): a throwing logging provider no longer skips the lease-less
  checkpoint of a claimed response.** When the fenced save of an already-claimed step response
  failed, the rescue logged through the unguarded logger before falling back to the lease-less
  checkpoint; a provider that threw there dropped the claimed response with the breadcrumb still
  pointing at a consumed id, and the checkpoint's own warning and error logs could replace the
  lost-lease signal that hands the flow to its takeover. These log calls are now guarded like the
  engine's other failure paths.
- **Round-62 review (2026-10-01): the in-process park is reported for every timer that waits in
  process.** The hook fired only when the remainder after the first-pass checkpoint was still above
  `TimerInProcessThreshold`, while the harness predicted suspend-or-park from the remainder before
  that save; a timer whose save took it under the threshold parked with neither signal, and settle
  again spent its real-time grace on it. The engine now reports every in-process wait.
- **Testing package: a skew-forced in-process timer wait counts as parked.** A wake-up released
  early by clock skew waits out a remainder above `TimerInProcessThreshold` in process (so it keeps
  its skew proof), but the harness predicted every such remainder would suspend and counted the
  job as still running user code, so each step of an `AdvanceAsync` over it spent the settle's
  whole 500 ms real-time grace. The engine now reports that park to the harness through an
  internal hook; the regression test that covers it went from ~46 s to ~2 s.
- **Round-61 review (2026-09-30, re-review of every file changed since `1fc2b20`): a Cosmos DB ledger
  no longer disappears up to a second before it expires, and three documentation gaps are closed.**
  - *Durable flows — Cosmos DB.* Cosmos counts a document's TTL from `_ts`, which it truncates to
    whole seconds, and the store set the TTL to the rounded-up window alone, so a ledger could vanish
    from reads up to a second before its logical expiry: under Session consistency it read as absent
    while still live, below Session as unreadable, and its id could not be re-created until the
    purge. The server TTL now includes that second. This was the intermittent failure of the
    `oracle-cosmos` store-contract test.
  - *Docs.* `IDurableFlows.GetStateAsync` documents `FlowStateUnreadableException` for a ledger that
    exists but cannot be read, like its `ResumeAsync` sibling.
    `StartAsync` names the flow-id portability rules its `ArgumentException` enforces, and
    `ResumeAsync`'s "no flow state" message no longer suggests the run may be unreadable.
- **Round-60 review (2026-09-30, whole-repository review of `21da56a`, completing the first full pass
  over every source file): a blank-id exception publish can no longer throw from its own guard, and
  the package-dependency check reads every dependency.**
  - *Core.* The guard that drops an exception publish with a blank correlation id no longer throws
    when the exception's message getter or the logger throws.
  - *Docs.* `IDurableFlows.ResumeAsync` names `FlowStateUnreadableException` for an unreadable
    ledger instead of folding it into "no ledger".
  - *Build scripts.* `verify-package-dependencies.sh` split its dependency list on a `tr` that
    never inserted the newline, so only the first dependency of a line was checked.
  - *Benchmarks.* The recovery health-check benchmark evaluates its snapshots at the instant they
    were stamped instead of the wall clock, which sent later iterations down the early-return path.
- **Round-59 review (2026-09-30, whole-repository review of `7449425`): startup refuses two
  configurations that silently misbehaved, the Azure Service Bus renewal heartbeat runs on the
  injected clock, and a pull request's CI can no longer cancel main's coverage publish.**
  - *NATS transport.* A `CorrelationIdHeader` naming a reserved JetStream publish header
    (`Nats-Msg-Id`, `Nats-Expected-*`, `Nats-Rollup`, `Nats-TTL`, `Nats-Incr`, `Nats-Schedule*`,
    `Nats-Batch-*`, case-insensitive) is refused at startup: `Nats-Msg-Id` silently replaced the
    dedup id, so a second job for one correlation id inside the duplicate window was dropped as a
    duplicate. No wire change for valid settings.
  - *RabbitMQ transport.* Options validation at construction rejects a blank host name, virtual
    host or user name and a port outside 1–65535 (the default sentinel stays allowed) when no
    connection string is set; such settings already failed every connect, and subscribers retried
    them forever.
  - *Azure Service Bus transport.* The lock-renewal heartbeat waits on the injected `TimeProvider`
    like the join that bounds it.
  - *Durable flows.* Comparing a ledger or input whose JSON repeats a property name reads as "not
    equivalent" instead of throwing `ArgumentException`.
  - *Redis channel.* The receive and subscribe Debug logs no longer allocate per message.
  - *CI.* Only a main push joins the shared gh-pages publish concurrency group; a pull request's
    coverage job queued there cancelled main's pending one.
- **Round-58 review (2026-09-30, whole-repository review of `14962a2`): the Azure Service Bus stop
  path is bounded on the injected clock, and the Testing package's virtual timers match the system
  timer's millisecond truncation.**
  - *Azure Service Bus transport.* The lock-renewal join on the stop path waited on the wall clock
    while its sibling bounds use the injected `TimeProvider`; it now uses the provider too.
  - *Redis channel.* The "found no subscribers twice" warning before the retryable publish failure
    is guarded, so a throwing logger no longer replaces that exception.
  - *Testing package.* `VirtualTimeProvider` timers truncate sub-millisecond due times and periods
    to whole milliseconds, like `TimeProvider.System`, instead of validating one value and arming
    another.
  - *Benchmarks.* The durable-flow stress run no longer reports flows as unfinished when its drain
    signal fires before their final checkpoint lands.
- **Round-57 review (2026-09-30, whole-repository review of `392f225`): a throwing logging provider
  can no longer stop a subscriber, fail a delivered publish or replace a real publish failure,
  closed as a class across every transport.**
  - *Transports — Redis, PostgreSQL, MongoDB, SQL Server, Azure Service Bus.* The "subscriber
    started" lines ran before the first claim, so a throwing provider failed every supervised
    attempt and the queue was never consumed. The Azure Service Bus startup advisories failed host
    startup; the PostgreSQL LISTEN-helper retry warning faulted its loop; the Redis claim-renewal
    heartbeat, tombstone acknowledgement and consumer retirement faulted their attempt or the stop.
    Every subscriber lifecycle log is now guarded (Kafka, RabbitMQ, NATS, SQS and Pub/Sub already
    were, and the supervisor's retry logs run guarded).
  - *Channels — Redis, NATS.* A Debug "published" line that throws no longer turns a delivered
    publish into a failure; a throwing logger in a publish failure path no longer replaces the real
    exception, nor fails `CreateResponseWaiter` on its "waiting" line. The Redis publish-path guards
    no longer allocate a closure per publish.
  - *Sample app.* `/lost-subscriber-flow` fails fast when its waiter faults and refuses a channel
    that cannot drop a local subscription (NATS) before arming a waiter.
- **Round-56 review (2026-09-30, whole-repository review of `0cfbe20`): a PostgreSQL DDL step that
  outruns its client timeout backs off like any other failed step, and more subscriber lifecycle
  logs and failure paths are guarded.**
  - *Schema — PostgreSQL (every package sharing the DDL guard).* A long-running DDL step that
    outran `LongRunningDdlCommandTimeoutSeconds` surfaced as Npgsql's command-timeout exception,
    which the guard did not recognise, so it never latched the retry-after window and every start
    retried the step at once. It now latches.
  - *Schema — SQL Server verifier.* A NOT NULL `rowversion` or temporal period column is no longer
    reported as an extra column that breaks inserts.
  - *NATS, SQS and Google Pub/Sub transports.* The "subscriber started" logs (and the Pub/Sub and
    SQS startup warnings and the NATS fast-empty back-off log) are guarded, so a throwing logging
    provider can no longer rebuild the subscriber in a loop. A NATS delivery still parked on a full
    early-ACK queue when the subscriber stops was never started, so it is NAKed for immediate
    redelivery instead of after `RedeliveryDelay`.
  - *Redis, NATS and DB channels.* A registration failure whose exception message getter throws no
    longer skips the waiter's cleanup, and the Redis subscriber-count probe's logs no longer fault
    it.
  - *Sample app.* The early-ACK opt-in for durable flows is parsed like the subscriber's own ack
    mode (trimmed, numeric values accepted).
- **Round-55 review (2026-09-30, whole-repository review of `a715b18`): NATS dead-letters a failure
  whatever its exception message does, the Oracle and EF Core MySQL flow stores refuse flow-id
  columns that do not compare ordinally, and the sample app wires its crash route and shutdown
  budgets for every provider.**
  - *NATS transport.* Dead-lettering read the failed handler's `Exception.Message` unguarded, so a
    message getter that threw (or returned null) skipped the burial and faulted the early-ACK
    worker. The subscriber's heartbeat, hand-back and abandon logs are guarded against a throwing
    logger, which stopped the heartbeat or aborted the release loop.
  - *SQS transport.* The visibility-renewal heartbeat waited on the wall clock while the 12-hour
    ceiling it clamps against is measured on the injected `TimeProvider`; both now use the
    provider. The queued dispatcher's creation log can no longer abort construction with its
    workers already running.
  - *Durable flows — Oracle.* The startup verifier checked only the session's `NLS_COMP`/`NLS_SORT`;
    a `flow_id` column with its own case-folding collation (12.2+, e.g. `BINARY_CI`) passed. It is
    now refused; `USING_NLS_SORT` is accepted only while the session's `NLS_SORT` is `BINARY`, and
    the message says to recreate the column with `COLLATE BINARY`.
  - *Durable flows — EF Core on MySQL.* The collation guard accepted any `_bin` collation;
    `latin1_bin` and `utf8mb3_bin` are refused like the MySQL store does (utf8mb4 `_bin` only).
  - *Resilience — Redis channel, core.* Post-delivery publish logs (and the exception publish's
    Debug-level check) no longer fail a publish that was delivered when the logger throws. Span
    error status no longer reads `Exception.Message` unguarded: an exception whose message getter
    throws is recorded under its type name and its handler failure is still settled (every
    provider). A `new` re-declaration of an interface member no longer reads
    as two ambiguous callback overloads.
  - *Sample app.* `/crash` and the lost-subscriber drop picked the Redis path whenever a Redis
    connection was registered (also for the Redis transport); the PostgreSQL, SQL Server, MongoDB
    and NATS transports now honour `<Transport>:HostShutdownTimeoutSeconds`; the Npgsql tuning
    (`No Reset On Close`, `Max Auto Prepare`) is applied again unless the caller's connection string
    sets those keys — `NpgsqlConnectionStringBuilder.ContainsKey` is true for every known keyword,
    so it had never been applied.
- **Round-54 review (2026-09-30, whole-repository review of `ce3a5a6`): the NATS dispatcher settles
  poison messages even when logging throws, and the round-52/53 recovery-registration fixes stop
  issuing a compensating delete for a save they skipped.**
  - *Durable flows — docs.* `IDurableFlows.ResumeAsync` documents its `InvalidOperationException`
    for an unknown or expired id and the no-op for a suspended run.
  - *NATS transport.* An inline handler cancelled by the subscriber's own stopping token no longer
    marks the receive span as an error (an early-ACK job the drain lapse cancels still does). The
    attempt-cap, TERM/NAK/ACK, failure-callback, early-ACK shutdown and disposal-drain log calls are
    guarded, so a throwing logging provider can no longer leave a poison message unburied, skip
    the NAK or escape disposal.
  - *Recovery — Redis and NATS channels.* When the recovery save was skipped because the wait had
    already settled, the post-save compensating delete (and its error log) still ran; it now runs
    only when the save did.
  - *Resilience — Redis and NATS channels, watchdog.* The NATS compensation and abandoned-subscribe
    logs and the Redis executor-retirement and waiter-timeout logs no longer let a throwing logger
    fault the wait or disposal. The watchdog's probe-failure log escapes and bounds the correlation
    id like its other logs.
- **Round-53 review (2026-09-30, whole-repository review of `b50e93f`): the NATS channel gets the
  round-52 settlement fixes, and two durable-flow start/failure paths no longer act on a stale view.**
  - *Durable flows — start.* `StartAsync` with an explicit flow id decided that the id was bound to
    different work from a plain `LoadAsync`, so a lagging store read showing an older run under the
    id refused a valid start. It now re-reads the ledger with `LoadCurrentAsync` before refusing; a
    current read that finds no ledger is treated as gone (before the publish the start proceeds,
    after it the caller gets the id the executor runs).
  - *Durable flows — terminal failure.* A `DurableFlowFailedException` whose terminal save was
    rejected skipped the run-attempt-failed notification and the span error; both now run, and the
    event reports `Running` (the ledger's actual status), not `Failed`.
  - *Observability — NATS channel.* A waiter timeout or drain lapse that lost the race to an
    in-flight delivery still logged, traced and counted a timeout (or an indeterminate delivery);
    they are now reported only when they settle the wait. A publish cancelled by the caller's token
    is no longer logged as a failure.
  - *Recovery — NATS channel.* A delivery that settled the wait before the recovery registration was
    saved no longer leaves that registration behind.
  - *Resilience — NATS and Redis channels.* A throwing Debug logger after the waiter registered no
    longer fails the wait.
  - *Shutdown — PostgreSQL, SQL Server and MongoDB channels* (deferred in round 52). Disposal drained
    waiters one after another, so each waiter wedged in its `Until` predicate added a full
    `DisposalDrainTimeout` to host stop. All waiters now drain at once, bounded by one
    `DisposalDrainTimeout`; the subscriber-row deletes then run at most eight at a time under one
    further `DisposalDrainTimeout` deadline, so a host with more waiters than its connection pool
    holds neither exhausts the pool nor waits per waiter on a dead database. A delete not finished by
    the deadline is skipped and counted in one warning; its row expires after
    `SubscriberHeartbeatTimeout`. Every waiter is still settled, unlinked and its executor retired.
- **Round-52 review (2026-09-30, whole-repository review of `1fc2b20`): a DB-channel waiter
  timeout that lost to a delivery is no longer reported as a timeout, and three narrow settlement
  windows are closed.**
  - *Observability — PostgreSQL, SQL Server and MongoDB channels.* A waiter timeout that lost the
    race to an in-flight delivery still logged the timeout warning, marked the wait span as a
    `timeout` error and counted a waiter timeout. Those now happen only when the timeout actually
    settles the wait.
  - *Recovery — Redis channel.* A response delivered while `SubscribeAsync` was still arming the
    wait settled and cleaned up the waiter, and the create path then wrote a callback-armed recovery
    registration for a wait that no longer existed. It is now skipped; the post-save compensation
    for the save race stays.
  - *Durable flows — child flows.* After a lost compare-and-swap, the ancestor-ledger extension
    retried with the possibly lagging `LoadAsync` view and rewrote the same stale revision on every
    attempt, exhausting its retries. The retry now re-reads the ancestor with `LoadCurrentAsync`
    (once per attempt).
  - *Shutdown — RabbitMQ transport.* A background-failure callback that faulted just as the
    shutdown reserve lapsed was logged as a cancellation; it now logs its own fault.
- **Round-51 review (2026-09-29, external review of `93c3ba4`): a MongoDB recovery lookup can no
  longer settle on a deposed primary's view, fan-out on Redis and NATS is bounded and survives a
  concurrent burst, and a Redis or NATS registration whose expiry cannot be established is refused
  instead of read as expired.**
  - *Recovery — MongoDB channel.* The lost-subscriber lookup read the recovery collection on the
    primary at its default read concern. A primary that a partition has deposed keeps answering
    until it notices, and a publisher that could reach only it saw none — or only some — of the
    registrations the new primary had taken: the dispatcher ran no callback for the missing ones,
    the publish returned, and the transport acknowledged the response while those registrations
    stayed armed. The lookup now first makes a small majority write (an `$inc` upsert on a
    `recovery_read_barrier_*` document in `{MessageCollection}_counters`, bounded by the channel's
    `wtimeout`) and then reads the registrations at `majority` read concern in the same causally
    consistent session, bounded by `maxTimeMS` 10 s. A deposed primary cannot acknowledge the write,
    so the lookup fails with the new public `RecoveryStateUnconfirmedException` (the driver's error
    inside) and nothing is dispatched; every other step of the lookup (the session, the majority read
    behind an acknowledged barrier, first-use setup) fails the same way. Reproduced and verified on a partitioned three-node replica
    set: the old lookup on the deposed primary returned 0 registrations while the new primary held
    one; the new lookup fails there after the 10 s `wtimeout`, and both read it on the real primary.
    The broker ingress retries the exception on its ladder and then propagates it **without**
    `SetException` escalation — like `RecoveryStateUnreadableException` — because the escalation's
    own lookup, on a set that had just recovered, would run the failure callback for a response the
    worker produced successfully (the pre-commit critic's catch); the transport redelivers the
    original response. **Cost:** one majority write per lost-subscriber lookup (about 2.3 ms instead
    of 0.4 ms on a local three-node set); while the set has no majority (a deposed primary, or a
    primary-secondary-arbiter set with its secondary down) lookups fail after the `wtimeout` and are
    redelivered rather than answered, holding a delivery for up to about 40 s per ladder. Watchdog
    scans read as before.
  - *Recovery — Redis and NATS fan-out — behaviour change.* Both channels keep every registration
    of a correlation id in one stored value that each new waiter reads and rewrites whole, so
    registering N waiters writes 1 + 2 + … + N registrations (with ~750-byte registrations, 64
    waiters write 1.5 MB in total and allocate 8 MB; 256 write 24 MB and allocate 124 MB, with
    eleven gen-2 collections per fan-out).
    New `MaxRecoveryRegistrationsPerCorrelationId` on `RedisAsyncResponseOptions` and
    `NatsAsyncResponseChannelOptions` (default **64**, at least 1) bounds how many live
    registrations an id may hold: a waiter that would exceed it fails at creation — before its
    trigger runs — with an `InvalidOperationException` naming the option. Expired registrations and
    a re-save of the same registration do not count. A new `RecoveryRegistrationGrowthBenchmarks`
    measures the registration cost (the deletion benchmarks did not show it). And a writer that
    loses the optimistic race now pauses for a randomized, growing interval (full jitter, 2 ms
    doubling to 250 ms, up to 30 attempts — at most about 6 s of pauses — on the real clock) instead
    of retrying at once: with four immediate attempts only about four writers of a burst ever
    committed — 25 to 28 of 32 concurrent registrations on one id failed against Redis 7 and NATS
    2.15 — and concurrent completions of a fan-out left their registrations armed until expiry.
    Bursts of 64 and 128 now all commit against local servers, and an event simulation at 5–20 ms
    per read-to-commit (TLS, replicated NATS) loses no writer of a 64-way burst (the first cut, 16
    attempts under a 100 ms ceiling, lost writers from 5 ms on).
    **Upgrading:** a design with more than 64 recoverable waiters on one correlation id must raise
    the option (its cost is quadratic) or move to a database channel, which stores one row per
    registration.
  - *Recovery — Redis and NATS expiry metadata.* The stored expiries were non-nullable, so a missing
    field deserialized to `DateTimeOffset.MinValue` and was treated as long expired: a Redis entry
    without its stamp was dropped from the lookup (the response was acknowledged) and from the next
    save's rewrite, and a NATS envelope without its shared stamp read as expired — the lookup, and
    the watchdog scan, deleted the key while every registration's own expiry was still in the
    future. Structure is now checked before expiry: a Redis entry (or null entry) without a stamp, a
    Redis value with no registration list or a JSON `null`, a NATS envelope without its stamp or its
    registration list, a NATS per-registration expiry list whose length does not match, and a NATS
    shared stamp earlier than one of its registrations' own are refused as unreadable (so is a
    Redis value holding one bare registration object, the shape the first pre-release builds wrote,
    which used to read as empty)
    (`RecoveryStateUnreadableException` on lookup, counted by the scan so health goes `Degraded`);
    no save, delete or scan rewrites or deletes them. Legacy shapes (a Redis bare array, a NATS
    envelope without per-registration expiries) read as before, and well-formed records whose
    stamps have lapsed are still absence.
- **Round-50 review (2026-09-28, external review of `8e7420f`): NATS recovery reads come from
  the bucket's leader, a DynamoDB ledger is warned about before its cap refuses it, and a
  telemetry listener's stopped callback can no longer fail work that already happened.**
  - *Recovery — NATS channel.* NATS.Net creates every KV bucket with Direct Get enabled and its
    `GetEntryAsync` reads through it, and on a replicated bucket any replica may answer a Direct
    Get — including a follower that has not applied a registration the leader already
    acknowledged. Recovery reads decide whether a response is acknowledged: a lagging follower's
    "not found" read as "no recovery callback was armed", the dispatcher ran nothing, the transport
    acknowledged the response, and the registration stayed armed with no payload left to deliver.
    Every registration read (the lookup, a save's read-modify-write, the conflict check of a create)
    now goes through JetStream's message-get API, which only the stream leader answers, with the
    client's interpretation of the entry kept: the revision is the message's stream sequence, and
    a `KV-Operation` of `DEL`/`PURGE` or a server `Nats-Marker-Reason` is a deleted key. A read
    that cannot reach the leader fails, so the delivery is retried instead of acknowledged; a
    present but empty value is refused as unreadable rather than read as absent.
    **Upgrading:** a NATS user with restricted permissions needs
    `$JS.API.STREAM.MSG.GET.KV_{RecoveryBucket}` (Direct Get's `$JS.API.DIRECT.GET.…` is no longer
    used); without it every registration read times out. Recovery reads now all land on the
    bucket's leader.
  - *Durable flows — ledger growth warning — behaviour change.* `LedgerSizeWarningBytes` defaulted
    to 512 KiB for every store, above the DynamoDB store's 350 000-byte `MaxStateBytes`, so a
    gradually growing DynamoDB ledger was refused before its first warning. And the warning judged
    a character count of the strings the ledger carries, while the cap judges the UTF-8 bytes of
    the serialized ledger — JSON escaping of step results made the stored size several times the
    estimate. `DynamoDbDurableFlowOptions` now defaults `LedgerSizeWarningBytes` to 256 KiB; every
    bundled store records the UTF-8 size of each ledger it reads or serializes for a write, and the
    warning judges that measurement (a custom store that measures nothing is still judged by the
    estimate). A threshold at or above a store's `MaxStateBytes` could never fire before the cap:
    left at its default it is now lowered to three quarters of the cap (so a small
    `MaxStateBytes` on any store keeps a working warning), and set explicitly it is refused when
    the store validates its options. **Upgrading:** an application that sets
    `LedgerSizeWarningBytes` at or above its store's `MaxStateBytes` now fails validation at
    startup — lower it below the cap, leave it unset, or set it to `null`. Warnings now report, and
    are triggered by, stored bytes, so a ledger heavy in escaped text warns earlier than before.
  - *Telemetry.* Operation spans were ended by a raw `Activity.Dispose()`, which runs every
    `ActivityListener`'s stopped callback inline, after the work the span describes: a callback
    that threw turned a worker job that ran, a response that was published, an enqueue that was
    queued, or a recovery callback that was invoked into a failure — the transport redelivered and
    the work ran again (for a recovery dispatch, the registration was kept and its callback invoked
    a second time). Every operation span — the transports' publish and receive spans, the ingress,
    worker execution, recovery dispatch, the channels' publish spans, flow execution and the
    watchdog scan — now ends through the same guarded stop as the waiter's span, which swallows the
    callback's exception and restores the ambient span the operation started under.
- **Round-49 review (2026-09-28, external review of `b483b65`): a parent no longer settles on a
  stale child outcome, a response is not acknowledged while any of its recovery registrations is
  unreadable, and a recovery fan-out on Redis or NATS removes what it consumed in one write.**
  - *Durable flows — child flows.* `AwaitChildFlowAsync` read the child's ledger with a plain
    `LoadAsync`, which may return an older copy of a present ledger. Under a reused child id that
    copy is the previous run, and the parent memoized its outcome into its own ledger — a write
    whose revision and lease fences cover the parent, not the child: a previous `Failed` failed
    the parent for good (every replay answered from the memo) while the current child was still
    running, a previous `Succeeded` let the parent continue on the old result, and a copy bound to
    another parent failed the ownership check as an id collision. Both child reads — the lookup,
    and the read-back after a create that lost to a concurrent creator — now go through
    `LoadCurrentAsync`. A parked child's ancestor walk, which stopped without writing at an
    ancestor that read finished or already covered, confirms that read the same way first: an
    older copy of a reused ancestor id left the current run to expire under the park.
  - *Recovery — behaviour change.* A recovery store that found a live registration this build
    cannot interpret (malformed, an incomplete identity, a newer schema version) beside readable
    ones returned the readable ones: the dispatcher invoked and consumed them, the transport
    acknowledged the response, and the unreadable registration stayed armed with no payload left
    to deliver — a compatible build or an operator's repair then recovered nothing. Every store
    (PostgreSQL, SQL Server, MongoDB, Redis, NATS) now throws `RecoveryStateUnreadableException`
    for any live unreadable registration, before a callback runs, so the delivery is redelivered
    or dead-lettered with its payload until a build that can read every registration settles all
    of them. On the database channels and NATS a registration carrying another correlation id
    still counts as absent (a legacy collation's match); Redis keys are exact, so there such an
    entry was already corrupt and counts as unreadable.
    **Upgrading:** during a rolling upgrade that raises the recovery-state schema version, a
    response whose correlation id has registrations from both versions is now refused by
    old-version hosts instead of being delivered to the registrations they can read; it is
    settled once a new-version host receives it. The watchdog's `unreadable` count and health
    degradation are unchanged. A custom `IRecoveryStateStore` should adopt the same rule (now
    documented on `GetAllAsync`).
  - *Recovery — Redis and NATS.* The dispatcher deleted each consumed registration on its own,
    and these stores keep a correlation id's registrations in one value, so every delete read,
    parsed, filtered and rewrote the whole remainder: N registrations cost N + (N−1) + … + 1
    entries rewritten and N + 1 round trips while the delivery stayed open (64 registrations
    rewrote about 0.75 M characters, 256 about 12 M). The registrations one fan-out consumed are
    now removed together in one conditional rewrite, after every registration has been dispatched
    and before the dispatch settles (a transient sibling failure still redelivers to the failed
    registration alone), keeping concurrently added and unreadable registrations and every
    survivor's own expiry. Consumed registrations therefore stay stored until the fan-out ends —
    across a sibling's failure-callback retries too — so a concurrent redelivery or a racing
    publisher in that window can re-invoke a callback that already ran (callbacks are
    at-least-once; they must already be idempotent). A lookup the store refuses as unreadable
    still yields to a live subscriber that appeared in the snapshot race. The database and in-memory stores, and application-owned stores, keep
    one delete per registration.
- **Round-48 review (2026-09-27, external review of `ba8e8e7`): the Cosmos DB flow store refuses
  an account it cannot keep its contract on, a recovered response is no longer consumed against a
  previous run's ledger, telemetry that throws no longer changes an outcome, and checkpoint sizes
  are measured.**
  - *Cosmos DB flow store — behaviour change.* `LoadCurrentAsync` promises every acknowledged
    write, which the store cannot deliver when reads run below Session consistency (a read then
    carries no session token, so the read behind the write-path round trip can still lag) or when
    the account has several write regions (an ETag-fenced lease write in one region excludes
    nobody in another). Provisioning only warned — and only when the store had a logger with
    warnings enabled; with none, the check was skipped. The store's first operation now reads the
    account, before it creates a database or container on it, and throws
    `InvalidOperationException` for Bounded Staleness, Consistent Prefix or
    Eventual reads (the client's own `ConsistencyLevel` override, else the account default), for
    more than one write region, and for an account whose properties cannot be established; an
    account read that fails surfaces its own exception and is asked again by the next operation.
    The startup validator asks the store the same question, so the refusal **fails the host
    start** — `StartAsync` alone would not have shown it, since it publishes first and tolerates
    store faults after the publish. Only the refusal does: an account that cannot be read within
    ten seconds is logged and left to the first operation.
    **Upgrading:** a host whose store started with a warning — or silently — on such an account
    no longer starts. Run the account or the client at Session or Strong, with one write region.
    For the emulator (account default Eventual) and tests, the new
    `CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration` restores the warn-only behaviour.
  - *Durable flows.* The authoritative second look behind a decision that writes nothing was
    taken only when the first one read `Running` or `Suspended`. When a finished run's ledger is
    deleted and its id reused, a lagging copy still shows the previous run as `Succeeded` or
    `Failed`: `RecoverAsync` returned on that copy, the dispatcher deleted the registration, and
    the new run's response was gone with its step still pending. `RecoverAsync` now confirms every
    outcome that checkpointed nothing, `FailAsync` every signal that failed nothing (it had also
    re-notified observers and the parent of the previous run's outcome), and a wake-up that reads
    a run as not `Running` — under the lease or waiting for it — looks again before it is
    acknowledged. When the ledger is gone by the second look, a finished first look stands for
    `FailAsync` (the at-least-once re-notify) and for a wake-up; `RecoverAsync` reports "no state".
  - *Telemetry.* A `MeterListener` callback that throws came out of `Counter.Add` into code that
    had just decided something: a worker job that had run was reported failed and redelivered, and
    a non-terminal (`KeepWaiting`) response was escalated through `SetException` to the failure
    callback, consuming the registration its terminal response needed. Every measurement is now
    recorded through a guarded recorder in `AsyncResponseDiagnostics` (the database channels'
    sweep histogram included), and a span whose listener throws while it starts is skipped instead
    of failing the operation. The recovery dispatcher's log lines *before* a decision were
    unguarded (the ones after a callback already were): a logging provider that threw on the
    `KeepWaiting` line had the same effect as the throwing metrics listener. All of them go
    through `SafeLog` now. `IDurableFlows.StartAsync` returns the id of the run it published
    when the logging provider throws — it used to surface the provider's exception, with no id
    for the caller to dedupe a retry against — and a publish that fails still surfaces
    `DurableFlowNotDispatchedException` / `WorkerJobTooLargeException` rather than the logger's.
  - *Ledger cost.* Every write serializes the whole ledger, so cumulative serialization grows with
    the square of a run's retained steps (36 MB for 256 steps of 1 KiB). That stays the design; it
    is now measurable: every store records `asyncresponse.flow_state.checkpoint.size` (histogram,
    bytes, tagged by provider) for each ledger it serializes for a write. `docs/durable-flows.md`
    carries the measured table.
- **Round-47 review (2026-09-26, fixpoint-light round 2 of `8ab4d04`): Redis message dispatch settles
  despite a throwing logger, a timeout that loses the drain race no longer reports a timeout, and the
  in-memory channel and RabbitMQ lapse burials match their twins.**
  - *Redis channel.* `ProcessMessageAsync` logged before settling in every terminal branch, so a
    throwing logger left the waiter unsettled and uncleaned; the waiter timeout logged, tagged and
    counted a timeout before the drain, so a delivery that won the drain still produced a timeout
    diagnostic; and `UnsubscribeQuietlyAsync`, documented as never faulting, logged unguarded. All
    three now settle first and log through `SafeLog`, and the timeout is reported only when it wins.
  - *In-memory channel.* The publish paths no longer mark the activity as an error for the caller's
    own cancellation, and the recovery-delete failure log goes through `SafeLog` (the twins of the
    round-46 Redis fixes).
  - *RabbitMQ transport.* A never-started delivery buried by the drain lapse now carries the same
    `drain_budget_lapsed_after_commit` reason on its dead-letter copy as a mid-handler lapse.
- **Round-46 review (2026-09-26, fixpoint-light round 1 of `4ee3ad8`): a throwing logger or metrics
  listener can no longer leave a Redis waiter unsettled, caller cancellation is no longer logged as a
  publish failure, a DB-channel waiter created during disposal no longer leaves its subscription behind, a RabbitMQ handler cut
  short by the drain lapse is no longer a handler failure, and in-process durable-flow timers no longer
  oversleep by the checkpoint save.**
  - *Redis channel.* The waiter-timeout, lapsed-drain, recovery-delete and overload paths logged,
    tagged and recorded metrics before settling, faulting or cleaning up, so an exception from a
    logger or metrics listener skipped the settlement. Those calls now go through `SafeLog`, and
    settlement always runs. The three publish paths rethrow the caller's cancellation instead of
    logging it at Error as "Failed to publish".
  - *DB channels (PostgreSQL, SQL Server, MongoDB).* A `DisposeAsync` that ran
    during a waiter's registration round trips left a live subscription behind; the registration now
    re-checks disposal after subscribing, drains and cleans up, and throws `ObjectDisposedException`.
    `SetResponse`, `SetRawResponseJson` and `SetException` let the caller's cancellation propagate
    instead of logging it as a failure.
  - *RabbitMQ transport.* A background handler cancelled by the drain lapse after its commit is
    settled with a Warning and the drain-lapse reason (as Kafka does), not recorded as a handler
    failure.
  - *Durable flows.* The in-process timer now measures the remaining wait after its checkpoint save
    rather than before it, so a slow save no longer lengthens the sleep (and a save that outlasts a
    near-due remainder completes the timer instead of handing `Task.Delay` a negative span).
- **Round-45 review (2026-09-26, external review of `7142832`): a stale MongoDB read can no longer
  consume a recovered response, Redis recovery writes that Redis rejects no longer report success,
  unreadable recovery registrations degrade the health check, and the NATS recovery scan reads in
  parallel.**
  - *MongoDB flow store.* `LoadAsync` answered "absent" from a plain primary read, and a primary
    that a partition had deposed without noticing still served those — missing a ledger the new
    primary created or extended. The engine acknowledges on that answer: a lost subscriber's
    response reached `RecoverAsync`, which logged "no state found" and returned, the dispatcher
    deleted the registration, and the response was gone with the run still `Running` and its step
    never checkpointed. A plain load that finds no live ledger now repeats the read with the same
    bounded `linearizable` read concern `LoadCurrentAsync` uses (10 s `maxTimeMS`), and a set that
    cannot confirm the absence fails the load, so the delivery is retried. A server that refuses the
    read concern itself — a standalone, or a Mongo-compatible service without linearizable reads
    such as Amazon DocumentDB (previously only a standalone was recognized) — makes the store read
    plainly from then on, for `LoadCurrentAsync` as well; timeouts, step-downs and recovering nodes
    never count as a refusal (the store logs the fallback once). A load that finds its ledger costs
    nothing extra; one that finds none costs one linearizable read (a majority-confirmed round trip)
    — every child flow's first start, `GetStateAsync` or `ResumeAsync` for an unknown id, the
    explicit-id pre-publish check in `StartAsync`, the scheduler's startup probe of occurrences that
    never ran. While the set cannot confirm a majority those fail after up to 10 s instead of
    answering `null` (the scheduler's best-effort startup probe then stops, as on any failed load).
    The `IFlowStateStore.LoadAsync` contract now states that `null` must be authoritative (the Cosmos DB
    store already confirmed absence on its write path).
  - *Redis recovery store.* A committed transaction was taken as proof that its write landed, but
    Redis runs every queued command and reports each one's own error in the `EXEC` reply. A key
    lifetime under 1 ms — a sub-millisecond `ttl`, or a surviving sibling about to lapse when a
    registration was removed — went out as `PX 0`, which Redis rejects: `SaveAsync` reported a
    registration persisted that was never written, and `TryDeleteAsync` reported a consumed
    registration removed while it stayed armed. The queued command's outcome is now awaited after a
    committed `EXEC` (a rejected write throws; the dispatcher logs a failed delete and leaves the
    registration to its TTL), and the key TTL is rounded up to a whole millisecond.
  - *Watchdog and health (operator-visible).* The recovery scanners (Redis, NATS, PostgreSQL, SQL
    Server, MongoDB) skipped registrations they could not read — malformed, an incomplete identity,
    or a newer schema version — so a store whose only registrations were unreadable scanned as
    empty and the health check read `Healthy` while delivery refused every response for them. They
    now yield everything readable and then throw the new
    `RecoveryStateScanUnreadableException` with the count; the watchdog keeps the readable results
    and reports `AsyncResponseWatchdogReport.UnreadableEntries`, the check reports **Degraded**
    (stats `unreadable`), and the new `asyncresponse.recovery.unreadable` gauge carries the count.
    Expect a brief `Degraded` on replicas still running the older build during a rolling upgrade
    that raises the recovery schema version. A custom `IRecoveryStateScanner` should follow the
    same contract; any other caller of `ScanAsync` sees such a scan fail.
  - *NATS recovery scan.* Each envelope was awaited before the next read was issued — one KV round
    trip per key, over eight minutes of latency alone for 100,000 registrations at 5 ms. Values
    are now read in concurrent batches of 128 while the key listing streams; a failed read still
    fails the scan.
  - *NATS channel (found by CI on macOS).* Disposing a waiter while its timeout was still waiting on
    the recovery-registration delete (during a NATS outage, up to `DisposalDrainTimeout`) issued a
    second delete beside the first: the disposal drain is not latched, and only the cleanup core
    reused an in-flight attempt. Every path now joins the one delete in flight.
- **Round-44 review (2026-09-26, whole repository): worker intake stops at host stop, a MongoDB
  replication timeout no longer duplicates or strands a response, a rebalance can no longer park
  Kafka partitions for good, and a throwing logging provider no longer changes an outcome.**
  - *Breaking or operator-visible.* Every broker and database worker subscriber — except Google
    Pub/Sub in `AckAfterHandlerCompletes` — takes no new delivery from `ApplicationStopping` on
    (when the host registers `IHostApplicationLifetime`; response subscribers are never gated): a
    delivery received but not yet started is handed back without running (left unacknowledged on
    RabbitMQ, Kafka and Redis, made visible again on SQS, abandoned on Service Bus, NAKed with no
    delay on NATS and the database transports, NACKed at client stop on Pub/Sub), and the wake-ups a
    stopping host's hand-overs publish are left to a live replica. On a single replica, or when the
    whole fleet stops at once, worker jobs still queued behind the stop are therefore not run on the
    stopping host: they stay queued and run on the next start, a request waiting on one times out,
    and a recoverable waiter's response is recovered. The PostgreSQL channel counts a `LISTEN` as
    established only once a `NOTIFY` it sends itself comes back (the 10 s liveness check is the same
    probe), so behind a transaction- or statement-mode pooler it now logs `PostgreSQL LISTEN loop
    failed` each reconnect cycle and sweeps at the wake-down cadence — give the channel a
    session-pooled or direct data source. The MongoDB flow store refuses a collection whose `_id`
    index carries a folding collation (a new startup failure), and its `LoadCurrentAsync` reads
    linearizably (falling back to a plain read on a standalone; some Mongo-compatible services may
    reject it). The MongoDB transport pins `w: 1` on lease writes and deletes, stamps immediate
    publishes `available_at = $$NOW` and claims in `(available_at, created_at)` order. SQS fails
    startup on a `WorkerQueue`/`ResponseQueue` string that is neither a URL nor a valid name (ARNs
    included) and on a `CorrelationIdAttribute` the broker would reject; Pub/Sub on an attribute key
    over 256 bytes or starting with `goog`. RabbitMQ validates `ShutdownTimeout` in both ack modes,
    and its worker's `MaxDeliveryAttempts = 1` and prefetch-share startup warnings now fire in every
    `AckAfterHandlerCompletes` deployment (the "durable flows registered" check they depended on was
    always true). Kafka refuses at publish a worker job whose dead-letter copy could never fit
    `message.max.bytes` (while `DeadLetterEnabled`); a durable-flow start refused this way surfaces
    as `DurableFlowNotDispatchedException` and must not be retried — raise the producer's
    `message.max.bytes`. On every transport, the producer budgets each job as its largest
    re-published hop (up to 50 characters of `MaxInboundMessageChars` for an immediate job, 32 for a
    delayed one). `AsyncResponseReplyTarget.Properties` is never null. The in-memory recovery store
    snapshots primitive and enum arguments like any other (an `object`-typed parameter gets a
    `JsonElement`, as from a durable store; `NaN`/`IntPtr` throw at save). SQL Server pool
    exhaustion surfaces as a transient `TimeoutException` from the channel and the transport.
    Early-ACK hand-backs on SQS, Service Bus and Pub/Sub log at Error; the Service Bus worker
    subscriber warns at startup for `WorkerSubscriber.LockRenewalInterval = null` in
    ack-after-handler mode, and both subscribers for `PrefetchCount > 0` under early ACK. A caller
    cancellation during `StartAsync`'s publish surfaces as `OperationCanceledException` carrying the
    flow id (the job may have been published: retry with that id).
  - *Durable flows.* A park whose lease renewal does not stop within 30 s fails as a retriable
    attempt before it publishes its wake-up. A host-stop hand-back is no longer run through the
    executor's failure path (no failure checkpoint, no error span, and no save that could replace
    its type), and a timer given a token host stop also cancels is handed over or back instead of
    ending as a cancellation. A suspended timer's wake-up delay is measured when it is published. A
    checkpoint its caller cancels mid-write is recognised by the token (SqlClient and ODP.NET raise
    their own exceptions), surfaces as `OperationCanceledException` without marking the lease lost,
    and whether it committed is settled with one `LoadCurrentAsync` before the next step. Failed
    lease renewals back off (half-jittered, capped by the renew interval and half the time the lease
    has left). `IDurableFlows.ResumeAsync` and the re-attach short-circuit re-read through
    `LoadCurrentAsync` before deciding not to act, a checkpoint whose settle read fails marks the
    lease lost like any failed checkpoint, and a retried failure's message that crosses
    `LedgerSizeWarningBytes` is warned once.
  - *Request/response core.* A waiter that re-attaches while a departed waiter's executor is still
    draining gets its own executor (Redis faulted it as overloaded; the database channels routed its
    response to recovery). The ingress drop paths record the drop before logging, and
    `RecoveryStateUnreadableException` passes through without the `SetException` escalation (the
    retry ladder still paces its redelivery). `AsyncResponseDomainFailureException.PayloadJson` is
    the wire JSON, the lost-subscriber span tags the payload's real type, and a typed publish with
    no registration no longer serializes twice. The correlation-id and reply-target activity tags
    and the watchdog's stale-entry warning are bounded and escaped. The in-memory channel honours a
    publish's cancellation token at each waiter's dispatch gate and returns the waiter a delivery
    completed while a registration step failed; the builder's descriptor overloads register a copy;
    a store that cannot scan resolves to a non-scanning sentinel instead of `null`.
  - *Type resolution and startup.* Type identity and the callback allowlist ignore `Culture` and
    `PublicKeyToken` inside generic type names, as resolution does, so a strong-naming or re-signing
    deploy no longer refuses in-flight runs; a type moved behind a forwarder still is. A type name
    the runtime parses but cannot build (constraint or arity mismatch) resolves to "not found" and
    is negatively cached instead of being treated as transient. A scoped
    `IAsyncResponseCallbackAuthorizer` no longer fails the startup validator under `ValidateScopes`
    (the in-memory channel and the Testing harness; with a broker transport the singleton ingress
    still takes the authorizer), and the package-version gate compares an isolated plugin's Core
    copy with the Abstractions it binds to.
  - *Database channels.* An id whose pass failed without tripping the outage breaker is rescanned
    after `min(FullSweepInterval, DeliveryConfirmationTimeout / 4)` (while the full-sweep throttle
    is longer than that floor), and a requested full sweep the breaker cut short is retried at that
    floor, never sooner. Ids with no live subscription no longer count toward the breaker; the
    late-commit lookback window is re-read at most once per poll interval (capped at the lookback)
    per id; a sweep with any failure is not recorded as a sweep duration. A failed `UNLISTEN` is
    retried once before the pool is cleared, and clears are logged.
  - *Relational startup DDL.* The PostgreSQL channel and flow store run their DDL under the
    transport's bounds through one shared guard: `lock_timeout` set before the schema's advisory
    lock, only missing columns and indexes altered or built, the one-time `jsonb` conversions under
    an hour-long command timeout, and a jittered 30–60 s retry-after window. The one-time table work
    of all three PostgreSQL stores and the SQL Server transport's index builds run after the schema
    lock is released, under a table-scoped lock; any non-transient server error from the
    long-running DDL except a name collision latches the retry-after window (SQL Server's table-lock
    step latches only on a lock wait); and the transports run startup DDL as one attempt shared by
    every waiter, so a cancelled caller no longer rolls it back. SQL Server builds `_created_idx` in
    the lock-bounded batch and warns about an operator table carrying only the old `_claim_idx`;
    PostgreSQL warns about an Optional index that is not valid and ready instead of failing every
    operation. Delayed publishes no longer wake subscribers.
  - *Database transports.* A failed lease renewal backs off instead of retrying every second, a
    parked early-ACK claim is dropped once renewals kept failing for `LockTimeout`, and with
    `DeadLetterEnabled = false` no log line claims a dead-letter copy.
  - *MongoDB.* A write whose bounded-majority `wtimeout` lapsed is applied on the primary: the
    channel reads back its response insert, delivery claim, sequence draw and recovery claim by id
    on the primary at `local` read concern (a delivery claim judged by the stamp it left) instead of
    failing (the ingress re-published under new ids and claims stayed acknowledged but undelivered),
    and the transport treats such a publish or dead-letter insert as written. The dead-letter prune
    deletes in bounded batches, inserts due more than a second out no longer wake change-stream
    watchers, an equivalent index under another name is accepted unless it is hidden, the channel
    warns about a folding default collation, and the ownership-ledger claim uses the bounded
    majority and reads back the same way.
  - *Kafka.* A rebalance during early-ACK backpressure no longer leaves the returned partitions
    paused for good. Poll-gap validation and the dead-letter budget use the effective
    `max.poll.interval.ms`; a record that leaves no room for the burial headers fails its burial
    naming the size and `ConfigureProducer`; held malformed messages are buried off the poll thread.
    Early-ACK hand-backs, cap failures and drain lapses are dead-lettered before
    `OnBackgroundFailure` runs, logs claim a copy only when one was written, and a hand-back after
    the drain lapsed keeps its `handed_back_after_commit` reason.
  - *RabbitMQ.* Under early ACK the dead-letter copy is written before `OnBackgroundFailure`, a
    returned copy that is handed back or lapses goes to the exchange again (only a handler failure
    is parked or dropped), and the stop's reserve buries every queued entry before any callback.
  - *SQS, Service Bus, Pub/Sub.* SQS shortens a handed-back delivery's visibility to
    `HostShutdownTimeout` (30 s when null) when `VisibilityTimeout` is longer. A Service Bus renewal
    racing the handler's own settle no longer logs a false "lock is lost" Warning.
  - *Redis.* The early-ACK stop splits `BackgroundDrainTimeout` 3/4 drain + 1/4 reserve: entries
    still queued are dead-lettered (`drain_budget_lapsed_after_ack`) and reported from the stop
    itself — every queued entry buried before any is reported — instead of vanishing at process
    exit. Failure arms write the dead-letter copy before `OnBackgroundFailure`, and with
    `DeadLetterEnabled = false` a burial logs the drop at Error. A stop no longer sends
    `XREADGROUP`/`XCLAIM` with a cancelled token. The channel removes the queue a failed
    `SubscribeAsync` leaves registered in the multiplexer (it was re-subscribed on every reconnect
    and kept `NUMSUB` above zero for a reused correlation id), cleans up before logging on a failed
    registration, and counts the 90 s failover grace from the multiplexer's `ConnectionFailed`
    (reset by `ConnectionRestored`), so an endpoint never seen connected gets none.
  - *NATS.* Disposing a waiter during an outage no longer blocks until the reconnect, a failed
    registration is no longer reported as an indeterminate delivery, a received response no longer
    waits behind its acknowledgement publish, and a message NATS.Net's bounded subscription buffer
    drops faults the wait as overloaded (counted in `overloaded_waits{channel=nats}`) instead of
    being lost silently. Real JetStream KV errors are thrown instead of being retried as conflicts;
    `RecoveryBucket` over 252 characters fails startup. The transport NAKs a flow hand-back with no
    delay instead of waiting out `AckWait`, keeps its heartbeat through SDK cancellations that are
    not its own and follows the shortest `BackOff` step, refuses an existing headers-only consumer
    or one filtered to another subject by name, and buries every queued entry of an early-ACK stop
    before calling `OnBackgroundFailure`; an early-ACK hand-back writes its dead-letter copy before
    it logs, and a failed write is logged at Error as a lost wake-up.
  - *In-memory transport and Testing.* A flow that parks on a timer while the in-memory transport
    drains parks once (it failed, replayed through the whole retry ladder and ended `dropped`), and
    a stop that interrupts a retry backoff no longer drops a job with attempts left (the Testing
    harness's `SimulateRestartAsync` keeps its crash-then-restart semantics). The worker executor
    records `redelayed` only once the next hop is published. The harness's publishes drive the
    virtual clock to their own retry backoffs due within a few seconds instead of hanging (never to
    the timers of work a callback enqueues); a delivery polling for a lease or a job in a retry
    backoff is waiting on the clock, not running user code; carried-over scheduled jobs keep their
    publisher's context; a zombie's failed attempt no longer erases the new incarnation's state;
    `ReplyAsync` waits for the retry after a faulted attempt; and teardown after a failed start or
    rebuild stops what started without throwing `ObjectDisposedException`, and a hosted service
    whose `StopAsync` throws no longer skips the others' stops (its failure is rethrown once all
    have stopped; several surface as one `AggregateException`). Every transport's reconnect
    supervisor judges a healthy run against the longest delay its backoff can actually produce.
  - *Flow stores.* A Cosmos lease renewal whose conditional patches all lose their ETag race to the
    holder's own checkpoints throws (the engine retries it) instead of returning `false`, which
    abandoned a healthy execution; the store warns once at provisioning when its effective
    consistency is neither Session nor Strong (`CosmosFlowStateStore`'s constructor takes an
    optional logger). The EF Core store ignores the application's global query filters and names
    `revision` in every create's INSERT. The Oracle docs ask for a connection string of the store's
    own.
  - *Throwing logging providers.* Across Core, the channels, the transports and the stores, a log
    call on a decision, settlement, cleanup, drain or loop path runs after the outcome it reports
    and through a guard, so a provider that throws can no longer turn an acknowledge into a
    redelivery, a successful job into a failure, end a worker or dispatch loop, or skip a disposal.
- **Round-43 review (2026-09-25, whole repository): round 42's "every transport" fixes finished,
  host stop reaches in-process timers, and the database channels no longer lose a response behind
  their dispatch cursor.**
  - *Breaking or operator-visible.* The PostgreSQL transport's `payload_json`/`headers_json` columns
    are now `text`: an existing auto-created table converts once at startup in a single `ALTER
    TABLE` (one rewrite under `ACCESS EXCLUSIVE` with an hour-long command timeout and a 5 s
    `lock_timeout`: on a busy table it fails fast, and that host fails its transport operations at
    once, naming the lock wait, until it retries after a jittered 30–60 s); managed schemas get the
    migration SQL in the startup error. The conversion is one-way — a previous-build host that
    restarts afterwards fails its schema check, a rollback needs a manual reverse `ALTER` that fails
    once a payload holding `\u0000` exists, and operator-owned objects that depend on the jsonb
    columns (GIN or expression indexes, views) must be dropped before the upgrade. The PostgreSQL
    and SQL Server transports build a `{table}_ready_idx` dequeue index over `(queue, available_at,
    created_at)` when it is absent, under an hour-long command timeout (the same lock-wait bound and
    retry window apply) — pre-create it on a large table (SQL Server `WITH (ONLINE = ON)`; on
    PostgreSQL once the columns are `text` — the one-time conversion itself waits behind a running
    `CONCURRENTLY` build and rebuilds every index — then `CONCURRENTLY`); on PostgreSQL an invalid
    or not-yet-ready index is a warning. Enabling `AckAfterEnqueue` on both the worker and the
    response subscriber of the NATS, PostgreSQL, SQL Server or MongoDB transport validates the sum
    of both roles' shutdown spends against `HostShutdownTimeout` — with stock timeouts that now
    fails startup on all four (NATS and SQL Server 40 s, PostgreSQL and MongoDB 50 s against 30 s).
    The NATS channel needs `$JS.API.STREAM.INFO.KV_<RecoveryBucket>` permission (the bucket is
    looked up before it would be created; without it every registration times out). NATS durable
    consumers are created when missing and never modified: a changed `AckWait` no longer reaches an
    existing consumer (the drift is logged once), and a consumer whose finite max deliver the old
    code silently reset (one at or below the cap — any finite one when `MaxDeliveryAttempts` is 0)
    now leaves its subscriber (worker or response) consuming nothing, with warnings, until it is
    fixed by hand; a push or non-explicit-ack consumer, on which the old update was refused, now
    fails by name. The MongoDB channel requires MongoDB 4.4 or newer. A response envelope without
    `Success` is rejected ("Success is required."), so a foreign producer must always send it.
    Registering more than one `IAsyncResponseCallbackAuthorizer` fails startup, Service Bus
    `LockRenewalInterval` must be under 5 minutes, and Pub/Sub validates `ShutdownTimeout` in both
    ack modes. SQS and Service Bus worker subscribers, and both Redis subscribers, receive one
    message at a time in ack-after-handler mode, and RabbitMQ's advertised in-flight ceiling is
    divided by `PrefetchCount` (floored at one minute, or the whole consumer timeout when shorter),
    so in-process timers hop more often. A MongoDB flow-store ledger whose `expires_at_utc` is not a
    BSON date (written under a host-wide String/Document/Int64 `DateTime` serializer) now reads as
    unreadable instead of absent; once no run needs them, remove such documents with `deleteMany({
    expires_at_utc: { $not: { $type: "date" } } })` — the exception carries the command.
    `IFlowStateStore` gains `LoadCurrentAsync` (a default interface member), and
    `DurableFlowStateRecord` is no longer sealed, so a context using lazy-loading proxies can map
    it. Not recorded when round 21 added them: Kafka fails startup when `WorkerTopic` and
    `ResponseTopic` resolve to the same topic or a dead-letter topic resolves to a live one, and
    NATS when worker, response or dead-letter subjects or streams collide, including after name
    sanitizing (`a.b` versus `a_b`), or when an explicit subject contains whitespace or a `*`/`>`
    wildcard. The Oracle flow store verifies its table at first use and refuses one that is not a
    table with the expected columns and `flow_id` key, that has an extra `NOT NULL` column without a
    default, or that is reached through a session with linguistic (non-binary) comparison.
  - *A park lets go of its run.* Lease renewal stops (an in-flight renewal is joined) before the
    wake-up is published, and the lease is released right after, so a child that finishes at once,
    or a timer hand-over, is no longer acknowledged as a "duplicate" of a holder still unwinding its
    `finally` blocks. Flow code that turns the park's cancellation into another exception no longer
    fails or retries a parked run.
  - *Host stop reaches in-process timers.* Round 42 said in-process waits observe host shutdown;
    that was never wired. An in-process timer at host stop is now handed over to a fresh delivery
    (checkpoint, immediate wake-up, acknowledge), so a long sleep across many deploys no longer
    burns broker delivery attempts until the run is dead-lettered. If that publish fails, or the
    timer is reached on a host already stopping, the delivery is handed back with
    `DurableFlowInterruptedException`, and the interruption is sticky. Awaited responses are
    deliberately not interrupted, so their recovery registration survives until the channel shuts
    down. The lease-contention wait throws `DurableFlowInterruptedException` too when the stop cuts
    it short, so every transport recognises the hand-back by type. In ack-after-handler mode the
    database and broker dispatchers leave such a delivery unsettled (the in-memory transport
    abandons it with a warning that the flow must be resumed explicitly) and never count it `failed`
    (the ingress no longer logs it at Error, nor any transport's receive span as an error), Kafka
    never skips past its offset, and the Redis, NATS, SQS and Service Bus subscribers read nothing
    more until they stop; where the broker or store counts attempts the redelivery still spends one
    (not Kafka; on RabbitMQ only a first delivery moves to attempt 2), so a hand-back at the cap is
    dead-lettered on redelivery (on Service Bus only against the entity's own `MaxDeliveryCount`).
    Under early ACK, where the broker already forgot the message, it is reported through
    `OnBackgroundFailure` and logged as a warning, and on Kafka, RabbitMQ, Redis, NATS and the
    database transports (with `DeadLetterEnabled`, the default) it is dead-lettered with a reason
    starting `handed_back_after_commit` — Kafka, RabbitMQ, Redis and NATS log the loss as an error
    instead when no dead-letter destination is configured (round 44 brings the database transports'
    `DeadLetterEnabled = false` in line). Flow code that converts the interruption into another
    exception (`DurableFlowFailedException` included) is overruled like a converted park.
  - *Timer hops fit the delivery.* In-process timer hops are capped at what the delivery has left of
    the broker's in-flight ceiling; timers longer than ~49.7 days on a transport with neither
    delayed delivery nor a ceiling wait in hops instead of failing. `MaxInProcessParkDuration` and
    every other `DurableFlowOptions` bound are validated at host start and by the executor.
  - *Replay survives type drift.* Completed child steps answer from their memo despite a renamed
    child class or an input type whose constructor rejects old JSON. Root and scheduled starts
    compare input by value — also for flows executed by reflection (in DI without
    `WithDurableFlow`), after the flow-contract and DI checks. Flow and input type identity — and
    the callback allowlist — ignore a well-formed `Version` of the assemblies inside generic type
    names (round 44 extends this to `Culture` and `PublicKeyToken`, which resolution ignores too).
  - *Leases and starts.* A failed lease renewal retries on a short backoff; a caller-cancelled save
    is no longer read as a lost lease; a won response whose settle save fails is checkpointed
    without the lease. A lost create against an already-expired ledger is retried instead of
    acknowledged, a caller-chosen id bound to other work is refused before publishing, and no store
    failure after the publish costs the caller the id (a conflict found only by the post-publish
    create, or a size/argument rejection a store's preflight missed, still throws — the doc names
    them). A failure signal that reads a lagging `Suspended` copy re-checks the current ledger, the
    lost-create re-read uses `LoadCurrentAsync`, and renewal resumed after a failed park publish
    renews at once. A late scheduler wake starts the latest due occurrence, and the re-drive pass
    yields to the next occurrence.
  - *Flow hygiene.* The step guard refuses parallel context calls inside a step body (timers take
    the guard first). Retention floors are anchored to the wait's end, so ancestors are no longer
    rewritten twice per park. The contention poll re-reads the ledger about every 30 s instead of
    every 2 s. The redundant end-of-body progress write is gone, the ledger-size warning no longer
    repeats on every wake-up (and fires at once for a run whose first execution starts past the
    threshold, and for a crossing made between executions by the write that makes it — a recovered
    response or a won response checkpointed without the lease), and flow ids and persisted type
    names are escaped in messages.
  - *Failure callbacks: one policy on both routes.* The exception route (`SetException` with no live
    waiter) now applies the Fail route's failure-callback policy — four in-process attempts for a
    transient fault, log-and-acknowledge with the registration kept for a deterministic one — where
    a failure callback nothing could wire up made the transport redeliver forever. A malformed
    recovery descriptor (null `Params`, a null entry, a null or blank name) and a persisted argument
    that no longer converts to its parameter type are deterministic wiring faults, and
    `EnqueueWorkerAsync(ReflectionCallDto)`/`OnLostSubscriber*(ReflectionCallDto)` reject a
    malformed descriptor with `ArgumentException` in the caller's stack. The broker ingress
    escalates a deterministic resume fault on the first attempt instead of after its retry ladder.
  - *Ingress and authorization.* The worker ingress drops and acknowledges an envelope whose reply
    target has a null or blank member. A worker job refused by the callback authorizer is counted as
    worker outcome `rejected` (still thrown, so the transport's redelivery or dead-letter policy
    decides). The authorizer never receives a null name or one past the type-name limits, and
    registering more than one `IAsyncResponseCallbackAuthorizer` (two `AuthorizeCallbacks` calls)
    fails startup instead of silently discarding the earlier allowlist. The positive type-resolution
    caches are bounded to 1,024 entries.
  - *Shared executors are retired only when idle.* The Redis and database channels no longer retire
    a per-correlation executor while a sibling waiter on the same id is still registered (on Redis
    the survivor could be faulted as "overloaded"), and executor tombstones expire on the monotonic
    clock.
  - *Hosting.* The durable-flow store probe disposes its scope asynchronously, so a scoped store
    that implements only `IAsyncDisposable` no longer fails host start. Keyed registrations are
    ignored by the lifetime audits. The one-version package check runs from a gate registered as the
    first hosted service, compares against the executing Core, and skips load contexts carrying
    their own Core. The recovery health check's freshness budget includes `IntervalJitter`, and a
    throwing logging provider can no longer end the watchdog's scan loop (under the default
    `StopHost` behaviour that took the host down).
  - *Producer budget and wire contract.* A delayed worker job is measured as its largest
    re-published hop, so a job the consuming ingress would drop on its re-delay hop throws
    `WorkerJobTooLargeException` at the producer. A reply target whose `Properties` is `null` no
    longer makes every enqueue inside the job throw, and `WithReplyTarget()` resolves the target
    before subscribing. A response envelope without `Success` is rejected ("Success is required.")
    instead of reading as a message-less failure.
  - *Diagnostics.* Escaped excerpts also escape `\` and bidirectional formatting controls; worker
    target activity tags, executor logs and stream-written names in the ingress Debug routing log
    are bounded and escaped; the remote failure message reaches a waiter's activity status only as a
    capped, escaped excerpt. Register-your-type guidance raised while a channel reads a response
    reaches the waiter, and JIT metadata errors no longer claim the app is trimmed.
  - *The in-memory channel matches the durable ones more closely.* An unserializable payload throws
    to the publisher, `error.type` is `remote_failure`, captured callback arguments are snapshotted
    on save, the watchdog scans the recovery store actually in use, waiters settle before they log,
    and the indeterminate diagnostic appears only when the fault actually won.
  - *In-memory worker transport and executor.* A chain of follow-ups no longer starves the queue: a
    worker runs only the overflow present when its job finished before reading the queue again. A
    throwing logging provider can no longer stop the only worker loop, leak the outstanding count,
    or abort the shutdown drain. A host-stop interruption is abandoned without a retry or a
    `dropped` outcome, and the shared executor no longer counts `DurableFlowInterruptedException` as
    `failed`; any other cancellation a job throws (an `HttpClient` timeout) is an ordinary failure
    and is retried, during the drain too. A publish from code that outlived its job after the drain
    completed throws `ChannelClosedException` instead of being reported published and never run, and
    `StartAsync` no longer runs a pre-start backlog inline — the workers start on the thread pool,
    never on the caller's `SynchronizationContext`. Re-delay hops are copies (stall counters stamped
    on the delivered envelope could "prove" clock skew and fire a timer early), the skew marker is
    cleared per job, and a `NotBeforeUtc` written with an offset compares as UTC.
  - *Testing kit.* `SimulateRestartAsync` no longer waits out its real-time guard for a job queued
    behind a park or a crashed attempt, no longer hangs re-publishing retained wake-ups beyond
    `DelayedJobCapacity`, and reads the retention list under its lock. It carries over jobs still
    queued behind a park (they never started; they run under their enqueuer's ambient context), and
    an ordinary retry backoff no longer cuts its graceful stop short. After a restart, barriers skip
    only in-process parks (awaited steps, timers at or below `TimerInProcessThreshold`) —
    `WaitForStepCompletedAsync` still sees checkpoints persisted before the restart and
    `WaitForTimerStepAsync` a suspended timer's carried-over wait — and a timer's wait is classified
    at the moment the engine decided, not when it is recorded; settle/quiesce counters no longer go
    stale or negative, and the clock guard and `NullLogger<>` fallback also see registrations made
    in `ConfigureAsyncResponse`.
  - *Database channels no longer lose a response behind the cursor.* A response whose insert
    committed after a later row had been read is found by a short lookback window (half of
    `DeliveryConfirmationTimeout`, at most 2 s) instead of waiting for history reconciliation, which
    — with seen-message aging — runs on the real monotonic clock. The lookback no longer re-queues
    rows still waiting in the executor, and a refused revisit page no longer leaves the cursor
    behind (and keeps the late-commit window open while refusals last). PostgreSQL applies the full
    `FullSweepInterval` throttle only while its `LISTEN` is established and MongoDB only while a
    change stream is open — while the wake is down the sweep runs every `min(FullSweepInterval,
    DeliveryConfirmationTimeout / 4)` (MongoDB without change streams still sweeps every tick), the
    reconnect backoff starts over only after a listener stayed up at least 5 s (a connection
    accepted and dropped at once keeps backing off), and each re-established wake triggers one full
    sweep; and a silent PostgreSQL listen connection is pinged after 10 s so a half-open socket
    reconnects. Wakes for ids with no local waiter are dropped, and an overflowing signal queue
    requests a full sweep instead of evicting an older wake. When the first 8 ids of a dispatch pass
    all fail with a transient store fault (an outage), the rest of the pass is skipped instead of
    costing one failing store call per waiter; the logged exception carries the first 3 failures and
    counts the others.
  - *Database channel publishes.* A publish from the waiter's own process treats its live local
    subscription as live even after the subscriber row lapsed, and failed heartbeat rounds retry
    within about a second (warning on the first failure, then at most once per heartbeat interval).
    A transient fault in the delivery-confirmation poll or the recovery claim no longer fails a
    publish whose row is already stored (a retry duplicated the response). The same-process fast
    path no longer blocks on executor capacity and runs on the channel's own token. The full sweep
    dispatches up to 8 ids concurrently, one failing id no longer stops the rest, and it records
    `asyncresponse.channel.sweep.duration`. SQL Server hydrates acknowledged rows in chunks of 1,000
    ids (error 8003 at 2,100). The MongoDB channel stores `$`-prefixed ids correctly, ignores
    unknown elements, and stops shipping the envelope in change-stream events and claims. PostgreSQL
    channel and transport `LISTEN` connections run `UNLISTEN *` before returning to the pool,
    waiting at most 1 s; a connection whose `UNLISTEN` fails after an established `LISTEN` is kept
    out of the pool by clearing the data source's pool.
  - *Database transports keep their lease through the stop.* The lease heartbeat is no longer
    cancelled when the subscriber stops, so a running handler keeps its lease through the host's
    stop budget; each renew attempt is bounded by the beat interval, and SQL Server reads the
    renewal row count from `@@ROWCOUNT`. A host-stop hand-back leaves the claim unsettled (and no
    longer marks the receive span as an error), and an early-ACK park that loses its lease drops the
    delivery instead of running it again. Retention prunes (PostgreSQL and SQL Server in bounded
    1,000-row batches for up to 2 s, MongoDB in one `deleteMany` — round 44 bounds it too) run on a
    monotonic throttle and never fail the operation they ride on, and SQL Server's dead-letter and
    channel prunes drain past the first batch under a server-wide `NOCOUNT`; the PostgreSQL/SQL
    Server channels also prune expired subscriber rows table-wide.
  - *MongoDB writes are bounded.* The channel and flow store, and the transport's publishes, dead
    letters and deletes, write with `w:"majority"` and a `wtimeout` (an inherited
    `wtimeoutMS`/`journal` is kept, otherwise 10 s), ending the unbounded block on a
    primary-secondary-arbiter set with its secondary down. The transport's lease writes (claim,
    renew, NAK) and index creation keep the connection's own write concern (round 44 pins `w: 1` on
    them and moves the ack and burial deletes onto them): a claim that applied but hit the
    `wtimeout` would have burned an attempt of a job that never ran. A transport document it cannot
    read is dead-lettered on sight, and a non-numeric `attempts` no longer fails the claim.
  - *PostgreSQL and SQL Server transport claims.* The PostgreSQL LISTEN wake is scoped to the
    subscriber's own queue, an invalid or not-yet-ready dequeue index is a warning, and only an
    absent index is created (so, once the columns are `text`, a host starting during a
    `CONCURRENTLY` build no longer queues behind it). Both claim in `available_at, created_at`
    order; operator-managed SQL Server tables warn when no index leads on `queue`, and a NAK no
    longer raises an in-process wake. The SQL Server collision diagnosis rolls back the failed DDL
    transaction first and never replaces the original error, and a raw lone surrogate in a response
    body or `headers_json` is unresolvable instead of throwing.
  - *Durable-flow stores.* The EF Core prune filters on expiry inside the `DELETE` and deletes in
    expiry order, so a ledger a concurrent create just replaced in place is no longer deleted;
    create makes two attempts and judges expiry after the prune, and a negative row count
    (`NOCOUNT`) throws an actionable error. SQL Server runs `SET NOCOUNT OFF` wherever a row count
    is read. The executor reads through `LoadCurrentAsync` before acknowledging a recovered
    response, a correlation-scoped failure or a no-write resume, and, when a start job's plain load
    finds no ledger or one bound to different work, before it retries the create or drops the job (a
    normal start still decides on the plain load) (Cosmos confirms on the write path first). Cosmos
    normalizes document times to UTC, reads a ledger its write path still sees but Session or Strong
    reads hide (expired by its server ttl, not yet purged) as absent instead of unreadable, treats a
    missing `expiresAtUtc` as unreadable, and sets `EnableScanInQuery`. MongoDB pins dates to BSON
    dates on the members themselves (a host-registered custom `IBsonSerializer<DateTime>` neither
    rewrites them nor breaks the class map), treats a missing or non-date expiry as unreadable,
    accepts an equivalent TTL index under another name, and retries once more on a duplicate key;
    MySQL re-inserts after a 1062 whose colliding row a peer's prune removed. PostgreSQL manual
    schemas verify the expiry index when present and no longer need `revision DEFAULT 0`; SQL Server
    `nvarchar` widths are minimums. Opportunistic prunes take the create's token and measure their
    throttle on the monotonic clock.
  - *Redis.* The round-42 transport claims now hold here: ack-after-handler reads one entry at a
    time and claims each reclaim candidate right before it runs, the early-ACK queue belongs to the
    hosted service (a failed read no longer drains a host that is not stopping), and on stop nothing
    new starts while the idle-reset heartbeat lasts until the running handler lets go. In
    ack-after-handler mode a host-stop hand-back stays pending instead of being dead-lettered (its
    redelivery still counts), after it the subscriber reads and claims nothing more until it stops,
    and the attempt number comes from each candidate's own pending entry re-read just before its
    claim. Every burial of a still-pending entry is guarded, publish retries treat
    `TRYAGAIN`/`CLUSTERDOWN`/`LOADING`/ `MASTERDOWN`/`READONLY` as transient, the claim schedule
    runs on the monotonic clock, abandoned commands are observed, and a stopping subscriber deletes
    its own generated consumer when it has no pending entries. The channel's liveness probe follows
    the recovery scan's rules — a disconnected old primary outside a cluster, a replica that never
    connected, or a seed endpoint the cluster no longer lists no longer makes every lost-subscriber
    publish throw, endpoints are asked concurrently, and a disconnected primary is excused only
    after 90 s down, counted from the first probe in this process that sees it disconnected (a
    reconnection no probe saw does not restart the count) — inside that window a zero is "unknown"
    and the publish throws for redelivery, so the response transport's redelivery budget should
    outlast 90 s during a failover — and the cluster scan excuses endpoints the node table proves
    own no slot (a single-node cluster whose own line has no address is complete). A recovery-routed
    publish no longer retires a shared executor a live waiter still uses. Docs: the transport
    requires Redis 6.2+, `StreamMaxLength` trimming evicts unprocessed and pending jobs (no longer:
    since round 65 a full stream refuses the publish instead), response producers must trim their
    own stream, and the channel's `KeyPrefix` should not be hash-tagged.
  - *NATS.* A host-stop hand-back is left unsettled for redelivery instead of being NAKed or, at the
    cap, dead-lettered and terminated; after it the fetch loop starts nothing more until the
    subscriber stops, and a message waiting for room in a full early-ACK queue at that moment is
    NAKed with no delay instead of being enqueued. Waiter registration is bounded by the waiter
    timeout, so a reconnecting connection no longer hangs subscribe, flush or the recovery save; the
    recovery registration is deleted before unsubscribing, and the subscription no longer dies with
    the timeout (a response in that window fired a recovery callback while the waiter reported a
    timeout), and a waiter timeout during an outage settles within `DisposalDrainTimeout` (as
    indeterminate) instead of waiting for the registration delete. The recovery bucket is opened,
    not re-created, so a changed `RecoveryStateExpiry`/`RecoveryBucketReplicas` or an
    operator-provisioned bucket no longer fails every operation with 10058 (drift is logged when the
    channel first opens it), and the watchdog scan purges delete markers older than 30 minutes, each
    purge bounded by the marker's own sequence. Durable consumers are created when missing and never
    rewritten; an existing consumer the transport cannot work with (push, non-explicit acks, a
    finite max deliver at or below `MaxDeliveryAttempts` — any finite one when it is 0) fails every
    subscriber attempt by name at Warning until it is fixed, while an ack-wait drift is only logged
    once and the in-progress heartbeat follows the shorter of the two ack waits. The early-ACK drain
    reserves a quarter of `BackgroundDrainTimeout` for burying already-acknowledged jobs, and early
    ACK on both roles validates the sum of both drains (stock 20 s + 20 s against 30 s now fails
    startup). The dead-letter republish drops every `Nats-*` header (a producer's `Nats-Expected-*`
    made the burial NAK-loop forever) and caps the reason at 512 characters. Payloads above the
    server's `max_payload` fail at once instead of running the retry ladder; a correlation header
    that is the `?`-mangled form of a non-ASCII body id yields the body id; invalid explicit
    stream/consumer names, an invalid `CorrelationIdHeader` and `RecoveryBucketReplicas` outside 1–5
    fail startup; a non-default `SubjectPrefix` with the default `RecoveryBucket` warns that
    registrations are shared.
  - *RabbitMQ.* The early-ACK queue belongs to the hosted subscriber, so a channel fault no longer
    runs the stop-time drain and dead-letter copies ride the next attempt's channel; the drain is
    split 3/4 + 1/4 and the stop itself dead-letters and reports what is still queued. A graceful
    stop in ack-after-handler mode starts no buffered delivery and waits for the running handler (up
    to `BackgroundDrainTimeout`, shortened to fit `HostShutdownTimeout`) so its ACK lands before the
    channel closes. Publisher confirms are on whenever `DeadLetterExchange`, `DeadLetterQueue` or
    `ParkQueue` is set, and an early-ACK copy that comes back through the dead-letter exchange and
    fails again is parked instead of cycling. `MaxInFlightDuration` is now `BrokerConsumerTimeout /
    WorkerSubscriber.PrefetchCount` (prefetched deliveries share the consumer timeout), never below
    one minute or the whole consumer timeout when that is shorter (in ack-after-handler mode a
    startup warning names the largest safe prefetch when the share falls below it), so at the
    default prefetch in-process timers hop about every minute — `PrefetchCount = 1` restores the
    full timeout. A worker `MaxDeliveryAttempts` of 1 in ack-after-handler mode warns at startup (a
    handed-back wake-up returns as attempt 2 and is rejected unrun). A consumer cancel that fails at
    stop no longer skips the drain, and a delivery arriving after the early-ACK drain began is left
    for the channel close to requeue instead of being NACKed back to the same consumer. Correlation
    ids over 255 UTF-8 bytes travel in the header only, a reply target collides with the dead-letter
    route only on (DLX, routing key), reply targets carry `correlationIdHeader`, the pre-execution
    cap reject is logged, and a malformed `ConnectionString` or a negative `MaxDeliveryAttempts`
    fails startup (the error never echoes the connection string).
  - *Kafka.* The early-ACK queue belongs to the hosted subscriber (a poll-loop fault neither drains
    nor buries queued work), its drain is split 3/4 + 1/4, and a message whose retry backoff the
    drain cut short is dead-lettered, not only reported. Detached handlers are revocation-aware: a
    revoke or loss lifts the pause a partition had behind a detached handler (librdkafka keeps it
    across re-assignment, so a partition re-assigned to the same member stayed parked for the
    consumer's life); a partition handed straight back by an eager rebalance keeps its still-running
    handler and the re-fetched copy waits behind it; a handler whose partition moved on while it ran
    is orphaned — its offset is never stored (no group rewind), nothing of the new assignment waits
    behind it, and a stop does not wait for it; a store refused for a revoked partition is logged at
    Information. `MaxPollInterval` below the consumer's `session.timeout.ms` (classic group
    protocol) fails startup. Publishing no longer retries `Local_MsgTimedOut`, message/record-size
    or authorization errors, and dead-letter copies replace a replayed record's earlier burial
    headers (only when it carries a previous burial set, so user headers of the same names survive)
    and shorten the exception headers to fit the producer's `message.max.bytes`.
  - *Azure Service Bus, SQS and Google Pub/Sub.* Service Bus's early-ACK queue now outlives a
    reconnect as well (a receive fault on a healthy host refused already-completed work as "drain
    budget lapsed"). Service Bus lock renewal lasts the batch instead of ending at the stop, both of
    its loops stop starting new work once the host is stopping, unstarted messages are abandoned for
    a peer, the receiver close is budgeted on every stop path, and a lock reported lost is no longer
    renewed or warned about on every beat; without renewal, handing back unstarted messages and the
    receiver close share one `ShutdownTimeout`. SQS and Service Bus worker subscribers read one
    message per receive in ack-after-handler mode (the broker counts every received message, so a
    process-killing handler took its batch-mates' receive counts with it; this also removes SQS's
    stacked visibility windows and FIFO reordering) — `MaxMessagesPerReceive` now applies to early
    ACK and to the response subscribers, at the cost of more worker receive calls. In
    ack-after-handler mode Pub/Sub drains running handlers before stopping the client (the SDK's
    stop handed every leased message back at once, so each in-flight job was redelivered to a peer
    mid-run on every deploy), waiting up to `BackgroundDrainTimeout`, cut to what the host budget
    still leaves after `ShutdownTimeout` measured from `ApplicationStopping`, and holding new
    deliveries until the client stop instead of Nacking them into the live pull (a Nack storm that
    spent a `DeadLetterPolicy`'s attempts) — a handler parked on an awaited flow response therefore
    costs a stop up to `BackgroundDrainTimeout` (20 s by default) — and `ShutdownTimeout` is
    validated in both ack modes. All three hand back a host-stop interruption instead of treating it
    as a failure (SQS and Service Bus then stop receiving; Pub/Sub holds it for the client stop;
    under early ACK it is a warning reported through `OnBackgroundFailure`), split the early-ACK
    drain 3/4 + 1/4 with the dispose itself reporting every entry still queued, and throw the
    transport-named `ObjectDisposedException` for a publish after dispose even once the first
    publish cached its sender. Startup validation: SQS collision guards compare two names or two
    URLs exactly and warn for a name and a URL that share it, Service Bus guards ignore case,
    `FifoMessageGroupIdFallback` must be a valid group id, names `CreateQueues` would create must
    pass the SQS name rule, SQS provisioning retries transient failures (client-side ones included —
    credentials or instance metadata not ready, the SDK's own HTTP timeout) and fails fast on
    deterministic rejections, and Service Bus `LockRenewalInterval` must be under 5 minutes. SQS
    short polling backs off between empty receives; SQS and Pub/Sub publish without the correlation
    attribute when the broker would reject it; Service Bus advertises its 5-minute maximum lock as
    the in-flight ceiling when renewal is off and warns about `PrefetchCount > 0` in
    ack-after-handler mode; Pub/Sub reply targets name `correlationIdAttribute` and the
    subscriber-client build honours the host stop. With durable flows registered, SQS warns at
    startup that a FIFO worker queue does not order per flow (uncorrelated jobs share one group) and
    that without `VisibilityTimeout` it advertises the 12-hour maximum rather than the queue's own
    timeout. SQS's payload limit is 1 MiB since August 2025.
  - *Subscriber restarts back off as designed.* The supervisor's "a healthy run starts the failure
    streak over" threshold was drawn once from the half-jittered backoff policy — a random value
    between half and all of `SubscriberRetryMaxDelay` — so runs that died well short of the maximum
    reset the streak and reconnected at the base delay up to twice as often as designed, on all ten
    transports. The threshold is now `SubscriberRetryMaxDelay` itself.
  - *Test harness and docs.* The delayed-delivery transport contract settles before counting, the
    batch guards see nested test classes and pin each matrix shard class to its own cells,
    real-broker tests cover a Kafka rebalance under a detached handler, a RabbitMQ graceful stop
    during a running job, the NATS delete-marker purge and the Pub/Sub emulator's stop drain, and
    the integration emulator images are pinned (NATS `2.15`, Service Bus emulator `2.0.1`, Cosmos
    `vnext-EN20260907`). Docs brought in line with the code: round-42 lease contention and child
    replay, Redis `CLUSTER NODES`, conformance and batch test counts, the AOT SUT set, `worker.jobs`
    outcomes, the DynamoDB 400 KB item cap versus the 350 KB `MaxStateBytes` default, Mongo's
    `$$NOW` due time, the per-table ack sequence, single-row claims, and older `[Unreleased]`
    entries that later changes had overtaken.
- **Round-42 review (2026-09-21, whole repository): a live holder is not proof that a second
  delivery is redundant.**
  - *A wake-up is never acknowledged as a duplicate of the job it IS.* Round 40 acknowledged a
    contended wake-up once the store showed the lease being renewed or taken over, on the premise
    that the holder's own job stays unacknowledged at the broker and comes back if the holder
    dies. That premise fails when the contending delivery is the holder's **own** job, redelivered
    because a broker in-flight ceiling lapsed under a handler that is still running: Google
    Pub/Sub stops extending at `MaxTotalAckExtension` (60 min), RabbitMQ closes a channel whose
    delivery outlives `consumer_timeout` (30 min), SQS never keeps a message invisible past 12
    hours, and a Kafka rebalance re-fetches an unstored offset. That delivery was the last copy of
    the wake-up: acknowledging it left nothing to redeliver, and the run stayed `Running` for ever
    with no queued job and no dead letter — the exact stranding round 40 set out to fix, reached by
    a different road. Jobs now carry an identity (`WorkerJobEnvelope.JobId`, additive, minted once
    and preserved by every redelivery and re-publish hop), the execution lease records the job that
    drives it inside the lease id (no store or schema change), and a contended delivery carrying
    the holder's own id is never acknowledged: where the transport can delay it is re-published as
    the same job just past the holder's lease, and otherwise it is handed back with
    `DurableFlowLeaseContendedException`. Counted on `asyncresponse.flow.own_job_redeliveries`.
  - *In-process timer waits are bounded by what the broker allows.* A transport can now advertise
    its ceiling (`IWorkerTransportInFlightLimit`; Google Pub/Sub, RabbitMQ and SQS do), and a timer
    that must wait in process parks in hops inside it — park, checkpoint, publish an immediate
    wake-up, end the delivery — instead of holding one delivery for the whole sleep. New
    `DurableFlowOptions.MaxInProcessParkDuration` shortens the hop or supplies one for a transport
    that advertises no ceiling. (Round 42 also claimed in-process waits observed host shutdown; that
    was wired only in round 43, above.)
  - *Persisted type names are bounded in shape before they are resolved.* Length, generic nesting
    and bracket count are checked — and by-ref/pointer decorations refused — ahead of the resolvers
    and the caches in front of them. The runtime's type-name parser recurses per generic argument,
    so a few hundred kilobytes of `A\`1[[A\`1[[…` (well inside the message budget) overflowed the
    parsing thread's stack; `StackOverflowException` cannot be caught, so the process exited with
    the message still unacknowledged and every worker it was redelivered to exited the same way.
    The recovery path resolves the payload type name before any callback is chosen, so no
    authorizer stood in front of it.
  - *The Redis channel reports "no live waiter" only when it could have seen one.* `PUBSUB NUMSUB`
    is node-local and the response channels are key-routed, so the subscription lives on one slot
    owner. A probe that skipped an unreachable node and collected its siblings' node-local zeros
    returned a definitive `0`, which consumed a live waiter's recovery registration (a double
    resume) or dropped its response. Zero is now conclusive only when every node that could hold
    the subscription answered; otherwise the probe reports unknown and the publish is retried.
  - *The early-ACK background queue outlives a reconnect.* It belonged to a single supervised
    attempt in every transport, so a routine receive-loop fault on a healthy host ran the
    *stop-time* drain: consumption paused for the whole budget and already-acknowledged work was
    dead-lettered as "drain budget lapsed". It now belongs to the hosted service, and only host
    shutdown drains it.
  - *A stopping host stops starting new work.* The batch loops kept handing prefetched messages to
    handlers after the stop, while the visibility/lock/AckWait heartbeat had already been cancelled
    by the same token — so those handlers outlived their own invisibility and a peer ran them a
    second time on every rolling deploy. The loops now break between messages and hand back what
    never started; the heartbeat ends with the batch, not with the stop.
  - *A database transport's lease survives one failed renewal.* The beat ran at `LockTimeout / 2`
    and a failed beat waited another full interval, so the retry always landed after the lease had
    expired: one transient fault (a timeout, a broken pooled connection, a deadlock victim) handed
    a healthy long handler's row to a peer. Renewal now beats at a third of the timeout and retries
    a failed beat on a short backoff until it succeeds or the fence is lost.
  - *Ack-after-handler modes read one message at a time (Redis, NATS).* A fetch consumes the
    delivery count of every message it returns, so a message that killed the process took its
    prefetched batch-mates with it — they were dead-lettered as "max delivery attempts exceeded"
    without ever being executed.
  - *In-memory follow-up work no longer starves.* A bounded channel hands a slot freed by a read
    straight to a producer already parked in `PublishAsync`, so pumping the in-job overflow through
    the queue never drained it under sustained external load: child starts and parent wake-ups were
    eventually rejected at the overflow bound. A worker now runs what is waiting in the overflow
    before taking anything new off the queue.
  - *A completed child step answers from its memo.* Comparing the requested child input against the
    persisted one failed the **parent** terminally whenever the two differed — including when they
    differed only in serializer shape, so adding a nullable member to a child input killed every
    parent already past that step. Input equality is now compared by value, and a mismatch on an
    already-completed child is a warning: a settled outcome is not thrown away. A child that is
    still running still fails fast.
  - *Reusing a step name in one execution is rejected.* Checkpoints are keyed by name, so a second
    step under a name that already returned was handed the first one's result — a step inside a
    loop ran its first iteration and silently skipped the rest.
  - *`DurableFlowInterruptedException` separates "interrupted" from "failed".* A parked run and a
    stopping host no longer look like a step failure to a `catch (Exception)`, which was running
    compensation — and terminally failing runs — because of a deploy. It derives from
    `OperationCanceledException`, so the usual filter already excludes it.
  - *NATS streams are created, never overwritten.* `CreateOrUpdateStream` re-applied a minimal
    configuration on every start, which could revert an operator's replicas or limits; an existing
    stream is now verified (subject capture, retention) and left alone, with a new `StreamReplicas`
    option for the create path.
  - *RabbitMQ: a failed park releases its prefetch credit.* A delivery left un-acknowledged on a
    live channel is not redelivered — it pins a credit — so 16 failed parks stalled the consumer
    outright; a failed park now nacks with requeue after a bounded backoff. Publisher confirms are
    keyed on either dead-letter setting, and `ParkQueue` names a park queue that is not bound to
    the retry exchange.
  - *SQS FIFO accepts portable correlation ids.* An id with spaces, non-ASCII, or over 128
    characters is hashed into a conforming `MessageGroupId` instead of failing every publish;
    conforming ids pass through unchanged so existing group ordering is preserved.
  - *Google Pub/Sub concurrency and ack extension are configurable.* `ClientCount`,
    `MaxOutstandingMessages`, `MaxOutstandingBytes` and `MaxTotalAckExtension` are exposed and
    validated instead of inheriting SDK defaults the library neither bounded nor documented.
  - *Mongo and Cosmos durable-flow stores read and write authoritatively.* The Mongo store pins
    majority write concern (an inherited `w=1` let a failover roll back a lease or a checkpoint),
    and the Cosmos store no longer treats a session-consistent read as proof that a ledger is
    absent or a lease unchanged.
  - *Smaller fixes.* Dead-letter headers are capped (Kafka), lone-surrogate JSON no longer escapes
    the header/correlation extractors as an uncatchable poison message, the subscriber retry
    backoff resets after a healthy run instead of climbing to its maximum over the process's
    lifetime, a start job older than the ledger lifetime is dropped instead of re-running a
    finished run, and the test harness no longer spends its full real-time guard stopping a run
    that is merely parked.
- Recovery preserves broker redelivery for transient callback failures even when no callback
  succeeded. A checkpointed response whose resume publish fails keeps its recovery registration.
- All durable stores preflight initial state before start publication. The shared public
  `FlowStateTooLargeException` reports deterministic rejection to the caller; transient store
  outages retain publish-first recovery semantics.
- Awaited-step completion observers run outside response-settlement catches. Crash-after-step
  and cancellation failures end the attempt without duplicate completion events or downstream work.
- Database response channels retain forward scan cursors and reconcile late commits in bounded
  historical pages (`HistoryReconciliationInterval`, default 5 seconds), preserving fan-out while
  avoiding a complete history read on each normal poll. Regression coverage includes cursor
  reset, claim failure, late acknowledged commits, and the existing default ledger-step budget.
- Redis worker publication records deduplication only after a successful append; a lost error
  reply cannot acknowledge missing work. The Redis Streams transport now requires Lua execution
  (`EVAL`/`EVALSHA`) in broker ACLs. Successful retries still append only once.
- JSON diagnostics also sanitize serializer `NotSupportedException` paths. SQS retry visibility
  changes wait for in-flight renewals, with bounded cleanup. Redis test acknowledgments use
  concurrent snapshots. Cosmos document sizing no longer uses reflection-based serialization.
- Durable flows enforce `MaxRetainedSteps = 256` before starting a new step. Existing steps still
  replay; larger workloads must use bounded child flows or explicitly raise/disable the limit.
  Added fault, concurrency, serializer-parity, and checkpoint-cost regressions and guidance.
- **Round-41 review (2026-09-21, whole repository): values the process does not control get a bound.**
  - *A contended flow wake-up no longer follows a persisted lease expiry without limit.* Round 40
    moved the contended wake-up's deadline to the lease's persisted expiry plus one lease window —
    with no ceiling. That expiry is data: a store clock hours ahead of the waiting host, or an
    expiry column read back shifted, moved the deadline as far out as the value said (saturating at
    `DateTime.MaxValue`, i.e. never). The delivery then polled the store every two seconds for
    good, holding its worker slot, and the exception whose message says "check for clock skew" was
    unreachable in exactly that case. New option `DurableFlowOptions.MaxLeaseContentionWait`
    (default 1 hour, must be positive) bounds the store-driven extension; past it the wake-up fails
    with `DurableFlowLeaseContendedException` — naming the budget and both causes — and the
    transport redelivers it. This host's own lease window is always waited. **Deployments that
    issue leases longer than an hour** should raise the budget in step, or a wake-up behind a
    crashed owner's lease spends delivery attempts from the one-hour mark until the lease lapses.
  - *Redis transport: the generated consumer name keeps its unique part.* The name is
    `{machine}-{pid}-{guid}`, and the 64-character cut kept its HEAD — so a 63-character host name
    (a Kubernetes pod name, any host at Linux's `HOST_NAME_MAX`) lost the process id and the whole
    GUID, and every process on that host joined its consumer groups under one identity, sharing a
    pending-entry list: each could claim and acknowledge entries another was still handling. The
    machine name gives up the characters now; the process id and GUID are never cut.
  - *Database channels: the delivery-confirmation budget is monotonic.* It was a wall-clock
    deadline (`GetUtcNow() + DeliveryConfirmationTimeout`). A system clock stepped forward while a
    publish waited — an NTP correction, a resumed or migrated VM — made the remaining budget
    negative before the first wait, and the publisher went straight on to claim the message for
    lost-subscriber recovery under a live waiter that was about to be handed it. The budget runs on
    the injected clock's monotonic timestamp, the rule the poll deadlines already followed (and
    still drivable by a virtual clock). The heartbeat and poll loops stay on the real clock on
    purpose — they keep pace with database-side state — and now say why.
  - *Scheduled flows: the startup probe's cost follows what it keeps, not its window.* The probe
    keeps the 64 most recent occurrences inside `StartupRedriveWindow`, but found them by walking
    the whole window forward from its far end, and the window has no ceiling: a per-minute schedule
    with a one-year window evaluated the cron expression 525,600 times at every startup (31 million
    times when the window reached the epoch clamp), synchronously, ahead of the schedule's first
    occurrence. The look-back now starts at one hour and doubles until it holds 64 occurrences or
    covers the window; the result is identical.
  - *Redis recovery scan: a replica that never connected is not an unreachable primary.* The
    client's view of a node's role is only as good as its last handshake, so a replica that was
    down when the process started read as "not a replica" and failed every scan of a cluster whose
    slot owners were all reachable — the recovery health check sat at `Degraded` for as long as the
    replica stayed down. Before failing a cluster scan the scanner now reads the cluster's own
    node table (`CLUSTER NODES`, on the failing path only) and ignores unreachable nodes it lists
    as replicas or as owning no slots; a failed-over cluster therefore scans again as soon as the
    old primary's slots have moved. Every unknown — an unlisted node, an unreadable table — still
    fails the scan.
  - *In-memory worker transport: a delayed publish that cannot be armed gives its slot back.* The
    `DelayedJobCapacity` slot is reserved before the timer is created, and only the shutdown branch
    released it. A timer that could not be armed left the slot held by a job nothing would ever
    fire or drain; enough of those and every delayed publish was rejected or blocked forever.
  - *Length-capped text is cut between characters, never inside one.* The id excerpt quoted in
    flow-id and correlation-id rejections, the Azure Service Bus dead-letter description (4,096)
    and the RabbitMQ `AR-DeadLetter-Reason` header (512) were cut at a fixed UTF-16 index. With a
    non-BMP character straddling the cut that kept a lone high surrogate, which every UTF-8 encoder
    replaces with U+FFFD — so the helper that reports "this id contains an unpaired surrogate" could
    mint one, and dead-letter forensics were corrupted exactly where they were cut. All four go
    through one surrogate-aware cut (`PortableText.TruncateWellFormed`).
  - *Ingress: the correlation-id body walk allocates a fifth of what it did.* The duplicate-key
    scan built a fresh `HashSet` for every segment of every configured path of every message, and
    read `JsonProperty.Name` — a new string per read — three times per property. One set per thread
    and one read per property: ~51 KB → ~10 KB per message on a three-level, hundred-property body.
  - *In-memory channel:* the typed and raw-ingress deliveries shared two hand-synchronized copies
    of the completion semantics; they run one.
  - Regression tests: 15 red-on-old proofs against `dc1a2569` in a worktree (the scheduler probe
    ran 39 s there against a 5 s budget), plus new-API and parity pins — 46 new test cases in all.
- **Round-40 review (2026-09-19): incomplete evidence is not completion — lease proof, sweep deadlines, and scan coverage.**
  - *A contended flow wake-up is acknowledged on evidence from the store, never on the waiting
    host's own lease window.* The executor polled a held lease for ITS `ExecutionLeaseDuration +
    ExecutionLeaseRenewInterval` and then acknowledged the delivery as "executing on another live
    worker". A lease written by a previous deployment with a longer duration outlives that window
    without anyone renewing it, so a successor configured with a shorter lease acknowledged the
    crashed owner's only redelivery and the run stayed `Running`, `Attempts` unchanged, forever —
    even after the old lease expired. New optional store member
    `IFlowStateStore.ObserveLeaseAsync` returns the persisted owner and expiry
    (`FlowLeaseObservation`, raw — the store still judges expiry in `TryAcquireLeaseAsync`). The
    executor compares observations with each other: a different owner, or the same owner with a
    later expiry, proves a worker acquired or renewed in the meantime and the delivery is
    acknowledged — typically within one renewal interval instead of a full lease window; a lease
    that never changes is a dead owner's and is waited out to its *persisted* expiry, then taken
    over. If neither happens within one local lease window past that expiry the delivery fails
    with the new `DurableFlowLeaseContendedException` and the transport redelivers it. All ten
    built-in stores implement the member. **Application-owned stores:** the interface default
    returns `null` ("cannot report leases"); such a store still takes over a dead owner's lease
    inside its own window, but a wake-up that stays contended through it now throws instead of
    being acknowledged — implement the member (one read of two columns) and forward it from any
    decorator. Changing `ExecutionLeaseDuration` between deployments is now safe and documented.
  - *Database channels: targeted signals no longer starve the sweep.* Every dispatch pass armed a
    fresh poll delay and honoured it only when the delay beat the signal channel, so a process
    with steady local traffic (each publish and each new waiter is a targeted signal) never ran a
    full sweep — the only thing that delivers a response nobody signalled: every cross-process
    response on SQL Server, a missed or dropped notification on PostgreSQL and MongoDB (the signal
    queue itself drops its oldest entry when full). Remote publishers' delivery confirmations
    lapsed and live waiters' responses were routed into lost-subscriber recovery. The poll deadline
    is now absolute and judged after either wake source, on a monotonic clock; a due sweep runs
    and leaves queued signals for the next pass; a pass folds at most 1,024 signals.
  - *Redis: an outage is a failed scan, not an empty one.* The recovery scanner filtered
    disconnected servers out before scanning, so with Redis down it enumerated nothing and
    completed: the watchdog published "0 registrations, no error" and the recovery health check
    went from `Degraded` to `Healthy` because of the outage. The scan now fails
    (`RedisConnectionException`, reported as `Degraded: scan failed`) when no primary is connected,
    and on a cluster when any primary is disconnected — its slots hold registrations no other node
    has. Outside a cluster one connected primary is the whole keyspace, and a disconnected replica
    never matters. `IRecoveryStateScanner.ScanAsync` documents the rule for custom scanners: best
    effort covers consistency, not coverage.
  - *Redis: the recovery scan is asynchronous and pipelined.* Keys came from the synchronous
    `SCAN` enumerator (a blocked thread per page) and each registration blob was awaited before the
    next `GET` was sent — one round trip per key, minutes of pure latency on a large keyspace
    before the first liveness probe. The scan uses `KeysAsync` and reads values in pipelined
    batches of 128 individual `GET`s (cluster-routable, bounded memory); a failed read fails the
    scan rather than skipping the key.
  - *Tests now kill a process.* The restart harness stops gracefully and expires leases by hand,
    and the sample's `/crash` endpoint drops subscriptions in a live process — neither exercises an
    unexpired persisted lease behind a dead owner, which is where the first finding lived.
    `DurableFlowAbruptCrashRecoveryTests` (batch `data`) launches the new
    `tests/AsyncResponse.IntegrationTests.CrashWorker` as a subprocess on the PostgreSQL transport
    and flow store, and the worker SIGKILLs itself at an armed point — after lease acquisition,
    after a step checkpoint, after a publish but before its checkpoint, after a child checkpoint
    but before the child is published. A successor process then runs against the unchanged
    database, in one scenario with a much shorter `ExecutionLeaseDuration` than the dead owner's,
    on the transport's default retry budget. The suite only reads the database: it asserts the
    ledger is `Running` behind a persisted, unexpired lease after the kill, that the run and its
    child reach `Succeeded` with nothing dead-lettered, and — from a lease journal on the database
    clock — that the successor was refused before the owner's expiry, took over only after it, and
    never handed the wake-up back to the queue. No lease deletion, no `ResumeAsync`, no extra
    wake-up. Against `ca58de0` the shorter-lease scenario fails in five seconds with the run
    stranded. The worker is launched from its own build output (its path is stamped into the test
    assembly at build time): the copy next to the test assembly lost
    `Microsoft.Extensions.Hosting.Abstractions` to framework conflict resolution on CI's newer SDK
    and died at startup there, and only there.
  - *Redis scan cost is measured.* New `RedisRecoveryScanBenchmarks` injects a round-trip latency
    into fake `IServer`/`IDatabase` commands (the existing recovery benchmark measures the
    in-memory store): at 1 ms per round trip, 8,192 registrations scan in ≈0.2 s against ≈10.4 s
    for one round trip per key, and 1,024 in ≈67 ms against ≈1.3 s (one dry iteration on an Apple
    Silicon laptop — latency-bound, so indicative rather than statistical).
  - Tests: red-on-old proofs against `ca58de0` — 16 unit pins (the shorter-lease successor, five
    sustained-signal rows and three queued-signal rows across the three database channels, seven
    Redis scan pins including the watchdog-to-health-check reproduction) and three against real
    infrastructure (a cross-process SQL Server response under sustained local traffic, a real
    multiplexer with Redis unreachable, the killed-process shorter-lease takeover) — plus new-API
    pins for the lease contract, a lease-observation section in the shared store contract run
    against every built-in store's real backend, and a real-Redis scan over 300 registrations.
    `MongoDbChannelCoverageTests.CollectDispatchScopeAsync_CoversAllBranches` lost its 20-attempt
    retry loop: it papered over the racy poll delay this round removed.
- **Round-39 review (2026-09-14): settlement over the whole failure set, storage-side history costs, and honest test claims.**
  - *A transient sibling failure keeps the message for redelivery whatever precedes it.* The
    lost-subscriber dispatcher settled a shared-correlation fan-out on the FIRST failure it saw:
    with a deterministic fault (an unresolvable target) ahead of a transient one (a resume whose
    dependency was briefly down) and a sibling that succeeded, the residual was classified as
    deterministic, the message was acknowledged, and the transient registration — a valid waiter
    — lost the only copy of its payload; the opposite order propagated for redelivery. The verdict
    is now taken over every failed registration, on the response and the exception route alike:
    deterministic failures are logged and their registrations kept for the watchdog, any transient
    failure in the set propagates as `RecoveryCallbackFailedException` so the transport redelivers
    to the registrations still armed, and the message is acknowledged only when every failure was
    deterministic. With no success at all, a sibling whose failure-callback ladder was exhausted
    propagates ahead of an earlier sibling's fault, so the ingress no longer burns its own retry
    ladder and escalates through `SetException` into the callback that just gave up.
  - *Typed in-memory delivery is body-free.* Each waiter re-materializes the published payload
    from its wire bytes through the raw reader; a payload that did not fit the waiter's type failed
    inside the payload with the reader's own `JsonException`, whose `Path` named the offending
    dictionary key — into the waiter's task and, through `SetError`, the wait activity's status.
    The materialization now goes through `JsonSafety`: the waiter faults with the same position-only
    `InvalidDataException` every broker channel uses.
  - *MySQL: a duplicate create no longer needs a second pooled connection.* The 1062 handling
    confirmed "this flow id exists" on a freshly opened connection while the create still held its
    own, so on a pool of one a single duplicate start timed out with "All pooled connections are in
    use", and concurrent idempotent starts starved any pool waiting on each other. The check runs
    on the connection the create holds.
  - *Database channels: acknowledged history no longer travels with every sweep.* The sweep
    re-reads a subscribed correlation id's retained rows on every tick and every targeted signal,
    acknowledged rows included (a fan-out waiter in another process still needs them), and every
    row came back with its body only to be dropped by the pre-filter — a long-lived progress
    subscription's sweep cost grew with its whole retained history. The PostgreSQL, SQL Server, and
    MongoDB page queries now ship `envelope_json` only for rows nobody has acknowledged;
    acknowledged rows come back header-only and the sweep hydrates, in one by-id read
    (`LoadMessagesByIdAsync`), only the rare acknowledged row a live subscription has not seen,
    then admits the page in order as before. Same delivery semantics, same watermark, no schema
    change.
  - *Cosmos: the size budget is enforced on the document Cosmos receives.* `MaxStateBytes`
    measured the ledger JSON, but the document embeds it as a string and escapes it again, so a
    1.2 MB ledger of escaped characters was a 2.4 MB document — accepted by the guard, refused by
    the 2 MB item cap on every retry. Creates and checkpoints now measure the complete document
    through the registered client's serializer (or the SDK default's shape) and fail with
    `FlowStateTooLargeException` naming the document size; the ledger-only check stays as the
    cheap pre-check.
  - *Testing: a simulated restart refuses to overstate what it proved.* `SimulateRestartAsync`
    proceeded past user code that outlived the graceful stop — the "dead" execution kept running
    beside the new incarnation and performed its side effect after the restart had returned. The
    restart is cooperative (there is no process to kill), so it now fails with
    `InvalidOperationException` when user code is still executing after the stop lapsed; the new
    `AsyncResponseTestHarnessOptions.AbandonLingeringExecutionsOnRestart` accepts the overlap
    explicitly. Engine-owned parks (awaited steps, in-process timers) are unaffected. The
    testing guide documents what a restart can and cannot claim and points crash-at-checkpoint
    assertions at `CrashBeforeStep`/`CrashAfterStep`.
  - *NATS: a stalled in-progress heartbeat cannot strand the subscriber loop.* The heartbeat ran
    with `CancellationToken.None` and the batch joined the renewal loop without a bound, so one
    heartbeat wedged on a dead socket held the batch after every message in it had settled — no
    further batch was fetched, a stop never completed, and the supervisor had nothing to restart.
    The heartbeat now carries the batch's cancellation token into the SDK call and the join is
    bounded by one heartbeat interval (`AckWait`/3), after which the loop is abandoned with a
    warning and unsettled deliveries fall back to the server's `AckWait`.
  - *Durable flows: the ledger cost curve is benchmarked.* Every checkpoint rewrites the whole
    ledger (about N²/2 step-results over an N-step run — documented under "Supported ledger
    budgets"); the new `LedgerGrowthBenchmarks` measures a complete run at 50/200/400 steps so the
    curve is checked, not inferred. Incremental checkpoint persistence stays on the roadmap.
  - Tests: red-on-old proofs against f92f1e7 for every code change — six orderings × two routes
    of the settlement verdict plus the exhausted-sibling precedence, the typed in-memory leak
    probe, the escaped-Cosmos-document guard, the header-only sweep hydration (Mongo harness) and
    the three providers' direct integration tests, the MySQL pool-of-one duplicate create, the
    stalled-heartbeat NATS batch, and the harness refusing a lingering execution — plus new-API
    pins.
- **Round-38 review (2026-09-11): recovery invariants enforced consistently across persistence and settlement.**
  - *A parked child can no longer lose its parent to a concurrent checkpoint.* Round 36 made a
    descendant's long park extend every ancestor's ledger, but a lost revision race was treated
    as success ("a concurrent writer means the ancestor is alive and re-stamping its own
    expiry"). The competing write was computed without the park in view — the parent replaying
    its child-await from a snapshot taken before the child persisted its sleep, or the executor's
    per-attempt save — and stamped the plain `StateExpiry`, so the parent expired under an
    hour-long wait with the child's wake-up already published, and every step past the parent's
    child-await was lost. The ledger now carries a **retention floor**, `FlowState.RetainUntilUtc`
    (additive wire property, omitted when unset): a park stamps it on the run and on every
    `Running` ancestor, and every ledger write of a non-terminal run — checkpoint, per-attempt
    save, recovery or operator mutation — raises the TTL it stamps to reach the floor, so no
    write that knows nothing about a wait can shrink the retention under it. The ancestor
    extension re-reads after a lost race: a write that already carries a floor reaching the park
    proves the retention and ends the walk step; otherwise the extension is retried against the
    new revision, up to four times, and losing every attempt abandons the park with nothing
    published (the delivery retries it later) instead of parking on unproven retention.
  - *Kafka: a malformed message behind a detached handler is settled in partition order.* A
    message that could not be parsed into a delivery was dead-lettered and its offset stored the
    moment it was consumed. Consumed behind a detached handler of the same partition (a rebalance
    handing the partition back with its pause reset delivers the next record), that stored the
    partition **past** the unfinished message, the auto-committer committed it, and a crash
    skipped the valid job for good — with only the malformed record's copy in the dead-letter
    topic. Such a message is now held behind the partition's detached handler, exactly like a
    valid delivery, and buried with its offset stored in its turn once the handler settles. With
    nothing detached on the partition it is discarded at once, as before.
  - *Kafka: a poll-loop failure no longer waits without limit for unrelated handlers.* When a
    consume failed, the fault teardown awaited every detached handler before closing the
    consumer, so a transient broker failure disabled the subscriber for as long as a durable-flow
    step awaiting a remote response took — and the configured reconnect policy never ran. The new
    `KafkaSubscriberOptions.FaultDrainTimeout` (default 5 s; `0` abandons at once) bounds it:
    handlers that settle within the budget get their offsets stored and committed by the close;
    the rest are abandoned — offsets unstored, messages redelivered on the rebuilt consumer while
    the abandoned handler may still be running (handlers are at-least-once), each one's eventual
    outcome logged — and the session's cancellation token stops their retry ladders. A graceful
    stop is unchanged (the host's shutdown budget bounds it).
  - *In-memory transport: delayed jobs are bounded.* Neither `QueueCapacity` nor
    `InJobOverflowCapacity` covered delayed jobs: every scheduled publish retained its envelope
    and captured execution context against no limit, and when a burst's timers fired each started
    a channel write that pended outside the bounded queue. The new
    `InMemoryWorkerTransportOptions.DelayedJobCapacity` (default 4096) reserves a slot per delayed
    job from acceptance until the fired job has entered the queue: a delayed publish from outside
    a job waits for a slot (honoring its cancellation token); one made from inside a running job —
    a flow parking on a timer — is rejected with `InvalidOperationException` (the publishing job
    fails and is redelivered), never parked. New gauge `asyncresponse.worker.inmemory_delayed_jobs`
    and counter `asyncresponse.worker.inmemory_delayed_rejections`.
  - *Recovery-state readers are body-free.* The Redis, NATS, PostgreSQL, SQL Server, and MongoDB
    recovery-state stores deserialized stored registrations with the raw reader and logged its
    `JsonException`, whose `Path` is built from the registration's `Context` keys — tenant and
    auth baggage — so a malformed blob copied them into the application log. They now go through
    `JsonSafety` like every other reader of a body the library did not write; the logged failure
    carries size and position only, and unreadable-state behavior (skip, count, refuse to
    overwrite) is unchanged.
  - *A ledger inconsistent with itself is unreadable, not absent.* Every built-in store reads the
    JSON and the revision from one row or document, so a revision inside the JSON that disagrees
    with the stored one, or a flow id inside the JSON that is not the key, is a corrupt or
    mis-restored row that is physically present. Loading it as `null` told the executor to
    acknowledge the wake-up as belonging to a deleted flow, and the run behind the row lost its
    only wake-up. `DurableFlowStoreShared.ReadState` and the in-memory store now throw
    `FlowStateUnreadableException` naming both revisions (or the identity mismatch), which rides
    the transport's retry and dead-letter path; the `IFlowStateStore.LoadAsync` contract and the
    custom-store checklist say so.
  - Tests: 9 red-on-old proofs against 94c3ddb (the lost extension race, the inconsistent
    in-memory ledger through the store and the executor, five recovery-reader leak probes, the
    delayed-job bound, the malformed message behind a detached Kafka handler), plus new-API pins
    for the floor's wire shape and arithmetic, the lease and mutation write paths, the floor on
    every ancestor, the proven-by-re-read and losing-every-attempt outcomes, the delayed-job
    capacity (rejection, counter, gauge, drain, validation), and the Kafka fault teardown (abandon
    and reconnect, settle-within-budget, validation).
- **Round-37 review (2026-09-11): where provider behavior meets the orchestration guarantees.**
  - *Kafka: a long handler no longer stalls the poll loop.* In `AckAfterHandlerCompletes` mode the
    poll thread awaited the whole handler, so a durable-flow step awaiting a remote response or a
    timer for longer than `max.poll.interval.ms` (5 minutes by default) got the consumer evicted
    from its group, its partitions rebalanced, the same job redelivered to a peer that started it
    again, and every other partition assigned to the consumer stalled behind it. A handler still
    running after the new `KafkaSubscriberOptions.DetachHandlerAfter` (default 1 s; `0` detaches
    at once) is now detached: its partition is paused (Kafka's own ordering primitive — nothing
    buffered in-process), the handler and its retry ladder run on the thread pool, and the poll
    thread keeps polling. The poll thread — the only thread that touches the consumer — stores the
    offset and resumes the partition once the handler settles (within one `BackpressurePollDelay`),
    starts a message held behind it in order, and surfaces a burial that failed for good exactly
    as the inline path did (`KafkaDeadLetterPublishFailedException`, offset unstored). A stop
    waits for detached handlers and commits their offsets before the consumer closes. Detached
    handlers for different partitions run concurrently. Startup validation now bounds
    `DetachHandlerAfter + PollTimeout` to half of `MaxPollInterval` and no longer bounds the
    retry-delay budget, which never overran the poll thread on its own once detached. Verified
    against the real broker: a 12-second handler under an 8-second `max.poll.interval.ms` runs
    exactly once (`KafkaLongHandlerIntegrationTests`, brokers batch).
  - *Cosmos DB lease operations no longer share a mutable query.* Round 36's lease projection was
    one static `QueryDefinition` parameterized per call, and `WithParameter` replaces the named
    parameter in place — so two flows' lease operations interleaving on one store instance could
    execute flow A's query under A's partition key asking for flow B's id, read "no document", and
    fail a healthy renewal (abandoning and replaying the run). Only the SQL text is shared now;
    every call builds its own definition.
  - *An oversized worker job fails at the producer.* The ingress acknowledges a message over
    `AsyncResponseOptions.MaxInboundMessageChars` without executing it (redelivering it would
    hot-loop), but nothing stopped the producer from publishing one: the transport took it, the
    ingress dropped it, and `StartAsync` returned a flow id for a `Running` ledger with
    `Attempts = 0` that nothing would execute. Every `EnqueueWorkerAsync` overload and
    `IDurableFlows.StartAsync` now measure the serialized envelope — the transports' own
    serialization, in the UTF-16 units the ingress compares, escaping included — and throw the new
    `WorkerJobTooLargeException` (`SerializedLength`, `Limit`) before publishing. A flow start
    surfaces it unwrapped and unretried (nothing persisted). The hot path pays no second
    serialization: a cheap upper bound (every string fully escaped, scalars at a fixed allowance)
    skips the exact measurement for envelopes that provably fit.
  - *Redis channel: a progress flood behind a slow predicate faults the wait instead of growing
    memory.* The subscription handler awaited admission to the bounded per-correlation-id
    executor, which never backpressured the publisher (Redis pub/sub is fire-and-forget) — it only
    parked the SDK's message loop while the SDK's unbounded `ChannelMessageQueue` behind it filled
    (20,000 messages held against an executor of 1,024). Admission is non-blocking now; a response
    that finds the buffer full faults the wait with the new overload form of
    `AsyncResponseIndeterminateDeliveryException` (`BufferedMessages`), tears the subscription
    down, and counts the new `asyncresponse.channel.overloaded_waits` counter (`channel` tag) —
    never buffered without bound, never silently dropped (a terminal response may be among the
    queued or refused ones). Messages queued behind the fault are skipped unprocessed. Durable
    flows restart the awaiting step on the fault as they do for the disposal-drain form.
  - *CI retry classifier: per-test classification, no `grep | head`.* Two gaps let a real
    failure be retried into green: an executed test dying with a non-assertion exception (a
    `NullReferenceException`) was invisible to the whole-log assertion scan, so a fixture-boot
    flake elsewhere in the same log retried the job; and `grep -o … | head -n 1` under `pipefail`
    failed with SIGPIPE on a log of thousands of assertion failures, which skipped the real-failure
    branch entirely. `scripts/ci-retryable-failure.sh` now splits the log into failed-test blocks
    and judges each — assertion or `XunitException` is real, a flake signature explains it, and a
    block with neither is an executed test that failed for an unrecognized reason, which is real
    too — and every signature match is a single `grep -m 1` trimmed in bash. A block-less log with
    no signature is still `unmatched`. Both reproduced inputs are in the self-test, which the old
    script answers `flake` and the new one `real`.
  - *Local Redis binds to loopback.* `docker-compose.yml` published `6379:6379` on every host
    interface with protected mode off — an unauthenticated write path into recovery descriptors
    and response envelopes for anyone on the segment. It is `127.0.0.1:6379:6379` now;
    `docs/security.md` says why.
  - *Documented ledger budgets.* Every checkpoint rewrites the whole ledger (quadratic cumulative
    cost over a run), which the size warning detects but does not reduce. `docs/durable-flows.md`
    now states the supported budgets — ledger ≤ `LedgerSizeWarningBytes`, a few hundred retained
    step results of a few KiB each, an input that fits the worker envelope — with the measured
    curve, the store-large-results-by-reference pattern in code, and child flows as the partition
    strategy; incremental persistence stays on the roadmap under the same revision and lease
    fences.
  - Tests: 9 red-on-old proofs against ba63beb (the Cosmos parameter race with a query mock that
    answers what it is asked; the producer-side budget, escaping included, and the flow start; the
    Redis flood; the Kafka poll loop under a long handler and the other partitions behind it; both
    classifier inputs), plus new-API pins for the exception, the estimator's upper-bound property,
    the overload constructor and counter, the detach knob's validation and the dispatcher's detach
    path (inline settle, detach and pause, zero budget, held message order, burial fault, disposal
    with and without cancellation, revoked-partition pause). 2886 unit tests green on net10.0 and
    net8.0; the classifier self-test grew from 13 to 20 logs.
- **Round-36 review (2026-09-10): the contracts between scheduling, delivery, checkpoints, and
  retention that recovery depends on.**
  - *A scheduled occurrence that fell due during a broker outage is no longer lost.* Round 35
    made a start publish-first (a failed publish persists nothing), but the scheduler's re-drive
    still read an absent ledger as "expired or deleted" and settled the entry — so once an outage
    outlasted the start's own retry ladder the occurrence was never started, and the startup probe
    could not find a run that was never persisted. The re-drive now distinguishes an occurrence
    still awaiting its first successful publish (no ledger is the expected shape; start it again)
    from one the startup probe queued off an existing ledger (absence really is expiry). An
    occurrence whose publish was still failing when the process died is skipped like any other
    missed occurrence, as documented.
  - *`AwaitChildFlowAsync` returns the same object on the first completion as on every replay.*
    The first completion used to return the fully loaded child (ambient `Context`, grandchild
    results) while replays returned the reduced memoized snapshot, so a parent could branch
    differently after a restart on a step it had already completed. Both paths now return the
    snapshot (no `Context`; the `ResultJson` of the child's own child-flow steps elided); the
    interface documentation states the shape.
  - *Response-channel and ledger readers no longer echo inbound property names.* The Redis, NATS,
    and database (PostgreSQL, SQL Server, MongoDB) channels deserialized envelopes with the raw
    reader, so a payload that failed to convert faulted the waiter with — and logged — a
    `JsonException` whose message quotes dictionary keys read off the wire
    (`Path: $.Payload.Values['…']`); the durable-flow ledger reader chained the same raw exception
    into `FlowStateUnreadableException`, reachable through a start job's carrier. All of them go
    through the body-free `JsonSafety` contract now: a failure the *reader* authored is replaced
    by size and position alone (so a malformed body faults the waiter with `InvalidDataException`
    instead of `JsonException`), while a violation the *library* authored keeps its message —
    "SchemaVersion is required.", "Payload is null or absent on a Success envelope" — because
    those name only the wire contract's own properties and never a byte of the body. They stay
    plain `JsonException`s, so every classification and `catch` is unchanged. `docs/security.md`
    names the covered readers and the distinction.
  - *The in-memory transport's in-job overflow is bounded.* A follow-up publish that finds the
    queue full spills into an overflow that was unbounded, so a fan-out handler could retain every
    envelope and captured execution context until the process ran out of memory with
    `QueueCapacity` giving no signal. New `InMemoryWorkerTransportOptions.InJobOverflowCapacity`
    (default 4096; `0` allows none; negative rejected at startup): past it a follow-up publish
    throws `InvalidOperationException` and the publishing job is redelivered by the retry ladder —
    make in-job publishes idempotent. Two new instruments:
    `asyncresponse.worker.inmemory_overflow_depth` (gauge) and
    `asyncresponse.worker.inmemory_overflow_rejections` (counter).
  - *Cosmos DB lease maintenance stops moving the ledger.* Acquire, renew, and release
    point-read the whole document (`stateJson` included) and replaced it; an idle execution's
    every 20-second heartbeat therefore transferred and re-serialized its full ledger twice. They
    now read a projection of the lease fields plus `_etag` with a partition-scoped query and apply
    a conditional partial update (`PatchItemAsync` on `leaseId`, `leaseExpiresAtUtc`, `ttl`;
    `IfMatchEtag`; no content response). A projection without `_etag` throws rather than reporting
    the lease free. Verified against the Cosmos emulator; measure RU before sizing throughput.
  - *Ancestor retention is part of a child's park.* A descendant parking longer than `StateExpiry`
    extends its ancestors' ledgers; that walk swallowed store failures and stopped silently after
    16 levels, so a child could park "successfully" — wake-up published — while the parent it
    would complete into expired mid-wait, abandoning everything past the parent's child-await. A
    failed ancestor write now fails the park before any wake-up is published (the delivery is
    redelivered and retries the chain), the chain is walked to the root with cycle detection, and
    a chain that revisits an id or is nested more than 256 levels deep fails the run terminally.
  - *Lease release on disposal is bounded.* The final `ReleaseLeaseAsync` ran unbounded with
    `CancellationToken.None`, so a store that never answered kept a finished execution's disposal
    — the executor's `await using`, the job's scope, the worker slot, the acknowledgement —
    pending indefinitely. It now gets a cancelable token and a 10-second budget; past it the call
    is cancelled and abandoned with a warning (its eventual outcome observed), and the server-side
    lease expires on its own.
  - *CI: one retry classifier.* The integration jobs' in-job retry keyed on the fixture-boot
    signature alone, so a log carrying both a boot flake and an assertion failure was retried and
    a passing second attempt made the correctness failure a green job — one `auto-retry.yml`
    (which already vetoed such logs) never got to see. Both now consult
    `scripts/ci-retryable-failure.sh`; each attempt's console log is kept in the results
    artifact; the classifier's fixture logs (the mixed one included) run as a self-test in
    `build-and-test`.
  - Tests: 20 behavior pins proven red against 145aa8c in a worktree (the scheduler with the real
    starter; child-snapshot parity; body-free readers on Redis, NATS, the shared database-channel
    source, the ledger reader, and the start carrier through the ingress; the in-job overflow;
    ancestor outage, depth, and cycle; a hanging release), plus new-API pins for the overflow
    option, its metrics, and the depth ceiling; the Cosmos unit tests rewritten for query + patch
    and the store contract run against the Cosmos emulator. 2842 unit tests green on net10.0 and
    net8.0.
- **Round-35 review (2026-09-09): delivery correctness at the persisted-state / acknowledgement /
  execution handoffs.**
  - *A durable-flow start can no longer be stranded.* `IDurableFlows.StartAsync` publishes its
    worker job **first** and writes the ledger second; the job carries the initial ledger and its
    new target, `IDurableFlowExecutor.CreateAndExecuteAsync(flowId, initialStateJson)`, creates
    the run (insert-if-absent) before executing it. The publish is therefore the start's single
    commit point: a crash before it leaves nothing, a crash after it leaves a job whose execution
    creates and runs the flow — the previous order left a committed `Running` ledger with
    `Attempts = 0` that nothing would ever execute and no store API could enumerate.
    `DurableFlowNotDispatchedException` now means *nothing was persisted* (its `FlowId` is for an
    idempotent retry, not for re-driving an orphan); a conflicting reuse of an explicit id is still
    reported to the starter (`DurableFlowIdConflictException`) and the already-published job is
    dropped by the executor on the same test. The input travels twice (job + ledger) — mind the
    256 KiB SQS/Azure Service Bus message caps for large inputs. Custom
    `IAsyncResponseCallbackAuthorizer`s that allow `IDurableFlowExecutor` type-level need no
    change; per-method allowlists must add `CreateAndExecuteAsync`.
  - *Kafka never commits past a message it could not dead-letter.* In ack-after-handler mode and
    the malformed-message discard, an exhausted dead-letter publish faults the subscriber
    (`KafkaDeadLetterPublishFailedException`, internal) instead of being swallowed with the offset
    left unstored: Kafka commits a partition position, so the next successful settlement on the
    partition was committing past the failed message and a restart skipped it with no record. The
    supervisor rebuilds the consumer after its backoff and the burial is retried per restart — a
    loud, bounded-rate loop that parks the subscriber at the poison message until the dead-letter
    topic is fixed. Early-ACK burial failures are unchanged (already committed; surfaced via
    `OnBackgroundFailure`).
  - *Partial recovery success no longer acknowledges the sibling's payload.* When several
    registrations share a correlation id and one callback succeeds while another fails
    transiently, the publish throws `RecoveryCallbackFailedException` (the ingress passes it
    through, so the transport redelivers) instead of returning normally; the successful
    registrations are consumed first, so the redelivery reaches only the failed one. A
    deterministic sibling failure keeps the log-and-acknowledge behavior. The exception's message
    and doc now cover both paths (`Attempts` is 1 for a partial fan-out).
  - *`async void` callback implementations are refused before invocation.* A void-returning
    target whose resolved implementation carries the compiler's async state-machine marker throws
    `CallbackTargetUnresolvableException` (deterministic) instead of being acknowledged with its
    body still running and its DI scope disposed. Checked at plan time for class-typed services
    and on first dispatch (cached per implementation type) through interfaces; synchronous `void`
    targets are unaffected.
  - *Ambiguous callback targets fail at registration.* The expression converter behind
    `EnqueueWorkerAsync<T>` and `OnLostSubscriberResume/Failure<T>` runs the dispatcher's binding
    validation (unique name + arity, no by-ref or open-generic parameters) and throws in the
    caller's stack; an interface with `Run(int)` / `Run(string)` used to accept `svc => svc.Run(1)`
    and fail every dispatch as ambiguous after publication.
  - *One saturated correlation id no longer stalls database-channel delivery.* The PostgreSQL,
    SQL Server, and MongoDB dispatch sweep admits work to a correlation id's serial executor
    without waiting (`SerialExecutorRegistry.TryEnqueue`): at capacity the rest of that id's
    messages stay unclaimed in the store, in order, and only that id is rescanned after one poll
    interval, while every other correlation id keeps delivering. Previously the sweep awaited the
    capacity, so a waiter wedged in a slow `Until` predicate under a progress flood blocked every
    waiter in the process.
  - *Ledger-growth early warning.* New `DurableFlowOptions.LedgerSizeWarningBytes` (default
    512 KiB; `null` disables; validated positive): the executor logs a warning naming the flow when
    its estimated ledger size first crosses the threshold and again at each doubling. Every
    checkpoint rewrites the whole ledger, so a run of N similar steps serializes about N²/2
    step-results over its lifetime; the docs now state that cost model, the mitigations (small
    results, references, child flows), and the DynamoDB caveat.
  - *Sample: every test affordance is behind the switch.* `/arm`, `/crash`, `/publish`,
    `/lost-subscriber-flow`, `/emit-response`, `/calls`, `GET /durable-flow/{flowId}`, and
    `POST /durable-flow/{flowId}/resume` join the round-34 mutation routes behind
    `Sample:EnableTestEndpoints` (Development default on; Production 404). An integration test
    pins the exact Production route inventory; the Native AOT gate opts its published sample in.
  - Tests: 29 new or rewritten cases; 18 behavior pins proven red against 684a3fb in a worktree
    (the DB-channel sweep pin runs the shared source through the Mongo mock harness). 2823 unit
    tests green on net10.0.
  - *CI: two wall-clock races and a saturated load profile.* Follow-up to the round-35 push, whose
    red pipelines were both environment-timing, not behavior (the sub-second load-test scenarios
    and the `ExpressionToReflectionCall` benchmark were unchanged). The early-ACK drain fact now
    reserves 1.5 s for 30 ms of burials instead of 750 ms for 75 ms, and the durable-flow store
    end-to-end fact waits 30 s (not 5 s) for a run that finishes in milliseconds — both assert
    that something happened, never how fast. The load test's push profile drops to 3 requests per
    second per scenario: at 5/s its 60 scenarios offered 300 req/s to a fleet that completes about
    210, so even passing runs averaged ~31 s per request against the client's ~35 s ceiling and
    the gate was decided by runner speed. Both gate thresholds are unchanged.
- **Round-34 review (2026-09-08): recovery correctness, retention, and settlement.**
  - *Lease-less checkpoint fencing.* The "won response after the lease lapsed" checkpoint is now
    fenced to the attempt that won it, exactly like a recovered payload: it applies only while the
    reloaded step is still pending on the same correlation id and the run is Running or
    Suspended. A takeover that re-triggered the step under a new id, or failed the run, no longer
    has its ledger completed with the stale executor's response (the response is discarded with a
    warning).
  - *Failure callbacks that keep failing no longer acknowledge the response.* When the
    lost-subscriber failure callback fails all four in-process attempts transiently, the publish
    throws the new `RecoveryCallbackFailedException` (correlation id, attempts, cause) instead of
    returning normally. The broker ingress passes it through untouched — no second retry ladder,
    no `SetException` escalation — so the transport redelivers the terminal signal under its own
    `MaxDeliveryAttempts`/dead-letter policy; the registration stays armed. Deterministic faults
    (unresolvable target, unbound method) are still logged and acknowledged. Direct callers of
    `SetResponse`/`SetException` now see the exception too.
  - *Worker-argument conversion is body-free.* Converting a worker-job argument or recovery
    payload into the callback's parameter type goes through the same scrubbing as the envelope
    parse: the exception the ingress logs carries size and reader position only, never the
    payload's property names or dictionary keys (`Path: $.<key>`).
  - *Memoized child snapshots are depth-independent.* A parent's memo of a completed child elides
    the child's own child-flow step results (id, completion, and fault marker stay), so nested
    parent → child → grandchild chains no longer grow the ledger exponentially with depth (a
    72-byte leaf reached ~600 KB at depth 15). Load a grandchild's snapshot from its own ledger via
    `ChildFlowId` when you need it.
  - *In-memory flow store retention.* `WithInMemoryDurableFlows` now sweeps every expired ledger
    on flow creation, at most once per minute of the engine clock — expired entries were removed
    only when their own id was loaded again, which a completed run's never is.
  - *Relational prune budget.* PostgreSQL, SQL Server, MySQL, SQLite, Oracle, and EF Core stores
    drain expired rows in 1000-row batches for up to a new `PruneBudget` (default 2 seconds; zero
    keeps the historical single batch) instead of one batch per `PruneInterval` (~3 rows/second).
    The outcome is no longer silent: `asyncresponse.flow_state.pruned_rows`, `prune_failures`, and
    `prune_budget_exhausted` counters (tagged by provider), plus Warning logs through the store's
    `ILogger` (a new optional constructor parameter DI supplies). `DurableFlowStoreShared.
    PruneQuietlyAsync` changed shape for the shared source.
  - *Scheduled occurrences are never abandoned once committed.* An occurrence whose ledger was
    committed but whose worker job could not be published is re-driven every
    `ScheduledFlowOptions.RedriveInterval` (new, default 30 s) until published, seen executed, or
    expired; at startup each schedule probes the last `StartupRedriveWindow` (new, default 1 hour)
    of occurrences and re-drives any Running ledger with zero attempts — the crash-between-commit-
    and-publish signature. Both options validate at registration.
  - *Sample test routes are gated.* The sample's `/seed-recovery`, `/test/recovery/{id}`, and
    `/test/reset` are mapped only in Development or with `Sample:EnableTestEndpoints=true` (the
    integration AppHost and load-test launcher set it); Production answers 404.
  - *CI auto-retry never retries a correctness failure.* The flake-signature gate applies from the
    first re-run (the first was unconditional), a job whose log carries an executed-test assertion
    or build error is never re-run whatever else it matched, and every automatic re-run leaves a
    warning annotation naming the flake evidence.
  - Tests: 38 new cases (2 in-process integration tests for the sample gate); the behavior pins
    were proven red against 54b9590 in a worktree. Docs: durable-flows, recovery, security,
    configuration, timers-and-scheduling, durable-flow-state-stores, observability.
- **Durable-flow failure callbacks are correlation-scoped.** The lost-subscriber FAILURE target a
  flow registers for an awaited step is now `IDurableFlowExecutor.FailAsync(flowId, exception,
  correlationId)` (new overload): it fails the run only while a step is still pending on that
  correlation id, and a late error for a superseded or already-settled id — a dead worker's
  registration outliving its replacement's — is ignored instead of terminally failing a run that
  was live on a newer id. The two-argument `FailAsync(flowId, exception)` remains the unscoped
  operator form. Two more re-attach fixes: a response won in the same instant the execution lease
  lapses is checkpointed through the lease-less compare-and-swap on the normal completion path
  too (previously only on the cancellation branch — the acked payload was otherwise lost, and the
  redelivery re-attached to a consumed id, burned the step timeout, and re-sent); and a non-wait
  failure raised after the trigger sent (a throwing `OnStepWaitingAsync` observer or logger)
  keeps the breadcrumb, so the redelivered execution re-attaches instead of re-sending.
- **RabbitMQ `MaxDeliveryAttempts` is enforced before the handler runs, and the cap now parks.**
  A delivery whose previous attempt ended without a thrown exception (process killed mid-handler;
  the broker requeued it with `redelivered`) is judged against the cap before executing
  (NATS/database-transport parity). At the cap with `x-death` present — the message has already
  ridden the operator's TTL-retry dead-letter cycle — it is parked terminally: copied to
  `ParkQueue` (or, without one, `DeadLetterQueue`) through the default exchange (bypassing the
  cycling DLX) and ACKed, or ACKed and dropped with an error log when neither is configured; previously the reject
  re-entered the cycle at TTL rate forever. Startup validation now sums `ShutdownTimeout` twice
  (consumer cancel, then channel/connection close) plus `BackgroundDrainTimeout` against
  `HostShutdownTimeout`.
- **Kafka `MaxDeliveryAttempts = 0` under `AckAfterEnqueue` means a single attempt** before the
  already-committed message is dead-lettered and surfaced via `OnBackgroundFailure` (it retried
  forever and wedged the background worker with no record). `AckAfterHandlerCompletes` keeps
  `0` = unlimited in-process retries.
- **Redis transport early-ACK hardening.** `XREADGROUP` reads and `XCLAIM` pending claims are
  clamped to the dispatcher's free capacity, so entries are never deferred into the PEL with a
  bumped delivery count; a failing dead-letter `XADD` no longer faults the subscriber (logged,
  the entry stays pending); on Redis 5/6 an `XCLAIM` tombstone (entry trimmed while pending) is
  ACKed by its pending id so it drains; the unparsable-entry discard ignores cancellation like
  every other settlement.
- **Database transports (PostgreSQL, SQL Server, MongoDB).** `BackgroundDrainTimeout` is split —
  three quarters for queued/running handlers, one quarter reserved for dead-lettering (and
  `OnBackgroundFailure`) the already-ACKed entries still queued when the budget lapses — so the
  documented "dead-lettered, not lost at process exit" guarantee actually holds. The
  lease-renewal join is skipped while the subscriber is stopping (`LockTimeout`, an unvalidated
  term, is no longer spent on the stop path). SQL Server prunes dead letters in
  `DELETE TOP (1000)` batches per throttle window (an unbounded delete escalated to a table lock
  that `READPAST` cannot skip). The MongoDB transport's claim and dead-letter prune pin the
  simple (binary) collation, so an operator-created collection with a folding default collation
  can no longer let one subscriber claim another queue's documents — an index built under a
  folding collation cannot serve that query, so the claim scans there.
- **Azure Service Bus startup validation covers `AckAfterHandlerCompletes`:**
  `HostShutdownTimeout` must fit `2 × ShutdownTimeout` when `LockRenewalInterval` is set
  (lock-renewal join, then receiver close), `1 ×` when it is `null`. **SQS** `CreateQueues = true`
  converging an existing `.fifo` queue no longer re-applies the create-only `FifoQueue`
  attribute, which `SetQueueAttributes` rejected — failing host startup once the provisioning
  retries were exhausted.
- **Channels.** The Redis channel's response pub/sub channels are key-routed
  (`RedisChannel.WithKeyRouting`), so on Redis Cluster `SUBSCRIBE` and `PUBLISH` land on the same
  node and `PUBLISH`'s subscriber count — the lost-subscriber signal — is meaningful; the channel
  now implements `IAsyncDisposable`, and executor retirements are joined when DI disposes the
  singleton at host shutdown. The database channels' same-process fast path for an idempotent
  duplicate publish carries the original row's settlement columns, so a retry can no longer
  replay an already-consumed response to a waiter registered after the ack. The MongoDB channel
  ignores `FullSweepInterval` (sweeping on every `ListenerPollInterval` tick) whenever change
  streams are not carrying delivery — `UseChangeStreams = false`, or a standalone server —
  because there the throttled sweep was the only cross-process wake and its 5 s default equalled
  `DeliveryConfirmationTimeout`. The NATS channel's `SubjectPrefix` and the NATS transport's
  `SubjectPrefix`/explicit subjects reject a value that yields an empty subject token
  (leading/trailing `.` or `..`; a dotted prefix like `my.app` stays valid).
- **Core hardening.** A type-level `Allow<T>()` no longer authorizes property/event accessors
  (`get_`/`set_`) or `object`'s members — only ordinary methods are callback candidates.
  Persisted type names (service interfaces, recovery payload types) resolve only against
  assemblies already loaded into the process; a name whose generic argument names an unloaded
  assembly resolves to null instead of forcing the load. A `Success: true` envelope with an
  ABSENT `Payload` is rejected (`JsonException`, permanent) exactly like an explicit `null`, and
  a duplicated `Payload` key binds last-wins. The in-memory worker transport keeps retrying
  during the shutdown drain with each backoff capped at `RetryBaseDelay` (a drain-time failure
  previously dropped the job after one attempt); unlimited attempts (`0`) still drop on stop.
- **Durable-flow stores.** Cosmos's update, lease and delete paths treat only a 404 with
  sub-status 0 as "no such item" (matching `LoadAsync`); 1002/1003/1004 propagate as errors
  instead of reading as a lost lease. The relational stores (PostgreSQL, SQL Server, MySQL,
  Oracle, SQLite, EF Core) no longer fail `StartAsync` when the opportunistic prune inside
  `TryCreateAsync` fails; the prune is skipped until the next `PruneInterval`.
- The stress harness's ACK-after-enqueue dispatch storms now time the background drain as part
  of the measured region, so the published throughput series measures dispatch, not enqueue.
- **Local step checkpoints are no longer interruptible.** `StepAsync`, `StepAsync<TResult>` and
  the child-flow memoization persist their completion checkpoint under `CancellationToken.None`
  (awaited-step parity): a caller token firing after the step's side effect had run lost the
  checkpoint — the redelivered execution re-ran the side effect — and marked a healthy lease lost.
- **RabbitMQ `MaxDeliveryAttempts` above 2 now terminates.** Once a message carries `x-death`
  (it has been dead-lettered at least once), every retry below the cap rejects **without**
  requeue so the dead-letter cycle counts it; a plain requeue never advances `x-death`, so a
  capped message previously requeued forever at broker rate after its first hop.
- **Startup validation is tighter in four more places.** The Redis transport rejects a
  `WorkerStream`/`KeyPrefix` whose braces do not form one well-formed hash tag, and the publish
  dedup marker now reuses the stream's own tag — the idiomatic `KeyPrefix = "{app}"` cluster
  co-location previously nested the braces and failed every publish with CROSSSLOT. A second
  `WithDurableFlows` registration for the same store type is rejected (the engine consumed only
  the last one while the validator inspected the first). The in-memory channel validates
  `MaxRemoteStackTraceLength` like the five wire channels. The SQL Server relation verifier
  ignores non-key index columns when checking a primary key (a nonclustered PK over a clustered
  index no longer fails a correct schema) and requires the ack sequence's `MAXVALUE` to be the
  `bigint` maximum (PostgreSQL parity).
- **NATS channel no-responders detection is pinned per request** (`ThrowIfNoResponders = true`),
  so an application connection configured with `RequestReplyMode = Direct` can no longer turn a
  dead subject into an apparently answered one and drop the response.
- **Shutdown paths hardened.** The shared subscriber supervisor exits quietly on any exception
  raised after host shutdown was requested (broker clients throw their own connection-closed
  errors, not `OperationCanceledException`; those faulted the `BackgroundService` on every clean
  redeploy). RabbitMQ arms a fresh `ShutdownTimeout` budget for the channel/connection closes
  after the background drain. Six ACK-after-enqueue dispatchers now dispose their drain token source when a
  worker faults with something other than a timeout. The in-memory worker transport's retry
  backoff honors the stopping token (a stop during it drops the failing job loudly so the jobs
  queued behind it still drain).
- **Kafka dead-letter produces are bounded** to a quarter of `MaxPollInterval` per burial: an
  undeliverable dead-letter topic previously blocked the poll thread past
  `max.poll.interval.ms` and triggered a rebalance storm.
- **MongoDB transport parity**: the message collection is pinned to the primary (change-stream
  wake no longer opens on a lagging secondary under `secondaryPreferred`), and
  `AutoCreateIndexes = false` runs a read-only check that warns when the claim index is missing.
  The MongoDB channel's TTL-index replace tolerates a peer host dropping the index first.
- **EF Core durable-flow store** replaces an expired ledger in place with one statement instead
  of delete-then-insert across two transactions. The Cosmos store's lease fence is null-safe.
- The in-memory channel's `AbandonAsync` (used by `AsyncResponseTestHarness.SimulateRestartAsync`)
  latches cleanup so the zombie waiter's later disposal cannot delete the recovery registration
  the simulated crash must leave behind.
- `.github/workflows/auto-retry.yml` re-runs a failed `main` run only when every failed job's log
  matches a known infrastructure flake signature (up to five attempts), so an intermittently
  failing product bug is not retried into green. Job logs
  are fetched with `curl` — the runner's `gh` refuses to print a response carrying ANSI colour
  codes, which had silently disabled the gate.
- **The in-memory channel now faults waiters with the wire failure shape**: `SetException`
  delivers a plain `Exception` carrying the original message (plus the capped stack trace in
  `Data["RemoteStackTrace"]`), exactly as every durable channel does — the concrete exception
  type never crosses the wire, so a typed `catch` that passed only against the test harness no
  longer can. `InMemoryAsyncResponseOptions` gains the durable channels' `IncludeRemoteStackTrace`
  / `MaxRemoteStackTraceLength` knobs. The in-memory channel also now **throws** (Redis/NATS
  parity) instead of silently reporting success when delivery keeps racing subscriber churn.
- **Startup validation is tighter in five places.** Redis `PendingMessageMinIdleTime` and NATS
  `AckWait` are now bounded by the ~49.7-day timer ceiling (both arm an in-process heartbeat delay
  at a third of their value; larger values previously passed validation and then killed every
  batch at runtime). SQS's `ShutdownTimeout` now counts against the host shutdown budget in both
  ack modes. A NAMED reply target colliding with the worker or dead-letter destination is rejected
  on all ten transports (previously only PostgreSQL/SQL Server/MongoDB). Durable-flow store
  options are validated at host startup (the store is constructed once by the startup validator)
  instead of on the first flow run. The SQL Server and PostgreSQL channels run full relation
  verification (collation included) under `AutoCreateSchema = false`, not just the migration
  probe.
- **Dead-letter paths hardened across transports.** The five ACK-after-enqueue background loops
  that lacked it (NATS, RabbitMQ, SQS, Azure Service Bus, Kafka) now stop starting fresh work
  once the drain budget lapses and dead-letter/surface the remainder instead of losing it at
  process exit. Redis's early-ACK dispatcher now enforces `MaxDeliveryAttempts` on reclaimed
  entries. RabbitMQ drains the background queue **before**
  closing the channel (so shutdown-window failures still reach the DLX) and enables publisher
  confirmations on the subscriber channel when a `DeadLetterExchange` is configured (an
  unroutable DLX publish now fails loudly instead of logging a false success). The MongoDB
  transport no longer deletes the shared deterministic DLQ document after losing a claim fence —
  a racing peer's burial record is kept, at the cost of an occasional spurious (prunable) DLQ
  entry. NATS settlement no longer aborts a last-attempt burial on host stop.
- **The NATS dead-letter stream is provisioned with limits retention (evict-oldest)** instead of
  the work-queue config: nothing consumes the DLQ, so work-queue retention never removed anything
  and a full stream rejected every burial, NAK-looping each over-cap message forever. An existing
  DLQ stream keeps its old retention (JetStream forbids changing it in place); a startup warning
  explains how to migrate.
- **PostgreSQL and MongoDB channels default `FullSweepInterval` to 5 seconds** (previously null =
  full sweep on every 250 ms poll tick, costing one query per in-flight waiter per tick on an
  idle channel). Push notifications still carry normal delivery; the sweep is the lost-wake
  safety net. SQL Server keeps the every-tick sweep — polling is its delivery mechanism.
- **Recovery-state stores refuse to rewrite an unreadable blob.** On Redis and NATS, a
  registration save that finds the stored envelope unparseable now throws
  `RecoveryStateUnreadableException` (read-path parity) instead of committing just the new
  registration over registrations it could not enumerate.
- **Ledger reads pinned to the authoritative replica/state.** The MongoDB channel's collections
  (and its server-clock read) now pin `ReadPreference.Primary` like the flow store; Cosmos
  `LoadAsync` treats only sub-status 0 as a genuinely absent flow (a 404 from session lag or a
  recreated container now surfaces as an error instead of acking the run's only wake-up); the
  MongoDB flow store verifies the TTL reaper even with `UseOwnershipLedger = false`; DynamoDB
  verifies TTL on operator-provisioned tables regardless of `EnableTimeToLive`.
- **Worker-envelope wire hardening**: a `"call"` whose `params`/service/method members are
  explicitly null is dropped-and-acked like a null `call`; hostile `LastRedelayRemaining` /
  `RedelayStallCount` values can no longer overflow the redelay stall detector or disarm it.
- **`FlowTestHarness.CrashBeforeStep`/`CrashAfterStep` accept an optional `flowId`** to pin the
  one-shot crash to a specific run when several flows (or a parent and child) reach the same step.
- Under trimmed/Native AOT, the built-in JSON context registers the remaining closed scalar types
  (`float`, `short`/`ushort`, `byte`/`sbyte`, `uint`/`ulong`, `char`, `DateOnly`/`TimeOnly`,
  `Uri`, `byte[]`) for worker-call arguments, and a metadata failure raised mid-serialization by
  an unregistered runtime type (an enum argument, typically) now carries the actionable
  register-your-type guidance instead of a bare serializer error.
- **The in-memory worker transport now wire round-trips every published job**, matching every
  broker-backed transport: each publish serializes the job envelope to its wire JSON, and the
  worker receives an instance materialized back from those bytes rather than the caller's live
  object.
  > **In-process production behavior change.** `[JsonIgnore]`-annotated argument state is now
  > excluded from what the handler sees (it was visible before); mutating an argument object after
  > `PublishAsync` returns no longer reaches the handler; and a non-serializable argument now
  > throws at publish instead of silently working — exactly the failure mode every broker-backed
  > transport already had. Tests and single-node deployments that relied on the old
  > pass-by-reference behavior will see it change. The enqueuer's captured `ExecutionContext`
  > (trace id, principal, logging scope) still flows unchanged — that was never envelope state.
- **Recovery health-check data keys renamed and added.** `scanIntervalMinutes` is replaced by
  `scanInterval` (human-readable) and `scanIntervalSeconds` (a lossless numeric — the old
  whole-minutes value read `0` for any sub-minute `Watchdog.Interval`). New keys: `scanning` and
  `reason` (why a deliberately idle host isn't scanning), `firstScanDueByUtc` (an armed watchdog's
  first-scan deadline), and `stats.unprobeable` (entries whose liveness couldn't be probed on the
  last scan). See [recovery.md](../recovery.md#the-recovery-watchdog--health-check).
- A **Success envelope with a JSON-null payload now faults the delivery** instead of completing
  the waiter with `null`. The shared envelope converter rejects it (`JsonException`) on every
  broker-backed channel, and the in-memory channel's own raw-dispatch and per-waiter
  materialization paths apply the equivalent guard. Previously a producer publishing a literal
  `null` body — or a raw ingress wrapping one through verbatim — completed a non-nullable `T`
  waiter with `null`, so the first `NullReferenceException` surfaced at the consumer, far from the
  message that caused it.
- **Redis recovery-state blob format changed.** Registrations sharing one correlation id's key now
  each carry their own expiry inside an enveloped blob, instead of one bare JSON array sharing the
  key's TTL — a stream of fresh registrations for one id can no longer keep a dead sibling
  recoverable, nor truncate a longer-lived one. New builds still read old (bare-array) blobs.
  **Rolling-deploy caveat: an OLD build cannot read a blob a NEW build has written** — sequence the
  Redis channel package upgrade accordingly, or accept that recovery registrations saved mid-rollout
  by an upgraded host are invisible to not-yet-upgraded hosts until they too upgrade.
- **NATS recovery-state envelope format changed.** Registrations sharing one correlation id's KV
  key now each carry their own expiry (`StateExpiries`, parallel to `States`; the envelope-level
  stamp becomes their maximum), so a stream of fresh registrations for one id can no longer keep a
  dead sibling recoverable past its own `RecoveryStateExpiry`. Compatible in both directions:
  new builds read old envelopes (those registrations inherit the shared stamp), and old builds
  read new ones (they apply the envelope stamp, i.e. the pre-change behavior, until upgraded).
- **Round-30 review hardening — deployment-visible behavior changes.** The NATS channel now
  *throws* when delivery keeps finding no responders while the liveness probe keeps reporting a
  live waiter (Redis parity; a normal return silently dropped the payload, acking the broker
  message with the response existing nowhere). The NATS transport refuses an over-cap delivery
  *before* executing it and dead-letters it (`MaxDeliver = -1` is premised on the dispatcher
  bounding attempts, which previously only happened when the handler threw — an unsettled
  delivery redelivered forever). RabbitMQ early-ACK background failures are now republished to
  the configured `DeadLetterExchange` (best-effort; the early ACK forecloses the native DLX
  route). Redis worker publishes are idempotent across retries via a short-lived, hash-tagged
  dedup marker key beside the worker stream. The database transports dead-letter (instead of
  run or lose) work still queued when the early-ACK drain budget lapses, and bury an at-cap
  poison row with an uncancellable settle. The MongoDB flow store pins ledger reads to the
  primary and, under `AutoCreateIndexes = false`, **fails startup when the provisioned
  collection has no TTL index** — its only cleanup mechanism. The SQL Server channel (and the
  transport, for tables it created itself) verifies its derived indexes against the catalog; the
  SQLite flow store's `flow_id` collation probe now survives case-variant table names, columns
  ending in `flow_id`, and table-level `PRIMARY KEY (flow_id COLLATE …)` declarations. The
  worker ingress acknowledges an envelope with an explicit `"call": null` as unparseable instead
  of poison-looping, while `JsonException`/`InvalidDataException` thrown by the *job body* now
  propagate for redelivery instead of being acknowledged away as a malformed envelope.
- NATS worker/response consumption switched from an open-ended prefetch stream to bounded
  batch-fetch dispatch, with an in-progress (`AckProgress`) heartbeat covering the whole in-flight
  batch so `AckWait` no longer has to exceed the slowest handler. Redis Streams batches get the
  equivalent: a periodic `XCLAIM ... JUSTID` idle-time refresh for entries still queued behind a
  slow handler, which resets idle time without bumping the PEL delivery count.
- New options: `SqsAsyncResponseOptions.ShutdownTimeout` (5 s),
  `RabbitMqAsyncResponseOptions.SubscriberRetryBaseDelay` / `SubscriberRetryMaxDelay` (250 ms /
  5 s), `AsyncResponseWatchdogOptions.ProbeConcurrency` (8), `KafkaSubscriberOptions.MaxPollInterval`
  (5 minutes), and the additive `FlowStepState.AwaitDeadlineUtc` wire property.
- **The in-memory channel now implements the full recoverable contract**
  (`IRecoverableAsyncResponseSubscriber` + `IRecoverableAsyncResponseBuilder`, with the same
  `OnRecovery()`-override guard as the durable channels). Durable flows on the in-memory channel
  now register their lost-subscriber callbacks, and `IAsyncResponseBuilder` resolves to the
  recoverable builder — what passes in tests passes on Redis. Recovery spans waiter loss within
  one process lifetime (and the Testing harness's simulated restarts); a real process exit still
  loses the process-local store.
  > **Breaking for in-memory durable flows.** Every payload a flow awaits must now override
  > `IAsyncResponsePayload.OnRecovery()` on the in-memory channel too — previously only durable
  > channels enforced it, so a flow that ran in-memory could fail at its first awaited step after
  > moving to Redis. Waiter creation now fails fast with the payload type and the required
  > override named. Typical mapping: terminal success → `Resume`, terminal failure → `Fail`,
  > progress/checkpoint payloads → `KeepWaiting` (see [recovery.md](../recovery.md)).
- `FlowStepState` gains an additive `WakeAtUtc` property (the timer breadcrumb);
  `FlowStateSchema`/`RecoveryStateSchema`/`WorkerJobEnvelopeSchema` stay at version 1.
- The flow executor's host-lifetime hookup is now actually wired through DI (the lease-poll
  abandon-on-shutdown path previously never saw `IHostApplicationLifetime`).
- **Provider cross-product test coverage.** Channels, transports, and durable-flow stores are
  selected independently, so the suite now enumerates the whole product rather than testing each
  provider alone: **6 channels × 11 transports × 10 stores = 660 combinations**, three scenarios
  each (a durable flow end to end, a terminal domain failure, a worker job with restored context).
  A cell builds a real DI provider in the test process against real servers; the cells are sharded
  into nine CI legs by container footprint, because the whole fleet at once is ~9 GiB and Oracle and
  Cosmos cannot share a runner. `MatrixCompletenessTests` reflects over the shipped `With…Channel` /
  `With…Transport` / `With…DurableFlows` registrations and fails when a provider has no matrix axis
  member, so a new package cannot ship without cross-product coverage. Reproduce one combination
  with `ASYNCRESPONSE_MATRIX_FILTER=PostgreSql+Kafka+MongoDb`. See
  [operations](../operations.md#the-provider-cross-product).
- **`TransportConformanceSuite`** — the worker-transport behavioral contract, the counterpart to the
  channel contract that already existed. Thirteen `Contract_*` facts run against all eleven transports:
  exactly-once delivery of a successful job, ambient-context restoration, responses published from a
  worker, concurrency, large payloads, redelivery after a transient failure, poison-message bounds,
  early-ACK execution, durability across a consumer outage, and idle-shutdown latency. Previously
  each transport had its own ad-hoc list and none of them covered dead-lettering, redelivery,
  drain, or payload limits. `TransportCapabilities` records where the guarantees come from rather
  than letting the difference become an untested gap: every transport bounds redelivery, but through
  a subscriber knob on eight, the in-process retry budget on the in-memory queue, the queue's redrive
  policy on SQS, and the subscription's `DeadLetterPolicy` on Google Pub/Sub. Two constrain the bound
  itself — RabbitMQ cannot count past two without an application-owned TTL-retry cycle, and a Pub/Sub
  `DeadLetterPolicy` rejects anything under five — and payload ceilings differ by two orders of
  magnitude, so the payload fact is sized per transport. Where a capability is genuinely absent (the
  in-memory queue has no early-ACK mode and no life beyond its host) the contract asserts the absence
  instead of skipping, so adding one later fails the test.
- **Expanded durable-flow store contract.** Every store now additionally proves lease expiry and
  steal (the crash-recovery path: a worker that dies never releases its lease), renewal and release
  by a non-owner, the full unknown-flow-id surface, a ~64 KiB state round trip, and rejection of a
  state written by a newer schema version.
- `RecoveryAction` and `IAsyncResponsePayload.OnRecovery()` — the tri-state lost-subscriber
  classification that **replaces** the binary `ShouldResumeOnRecovery()`: `Resume`, `Fail`, or
  `KeepWaiting` (default `Fail` — nothing resumes by omission). `KeepWaiting` is the recovery-side
  mirror of an `Until` predicate skipping a progress message: a **non-terminal checkpoint**
  arriving with no live waiter invokes no callback and **retains the recovery registration**, so
  the terminal response that follows still routes. Previously a checkpoint had to classify as
  resume (spawning one resumed worker per checkpoint and consuming the registration out from under
  the terminal response, which was then dropped) or fail (failing a flow that was still running).
  A bool cannot carry three outcomes, and the library deliberately supports response streams with
  progress messages before the terminal result — so the payload contract is now the one method that
  can. Migration: `ShouldResumeOnRecovery() => X` becomes
  `OnRecovery() => X ? RecoveryAction.Resume : RecoveryAction.Fail`, plus `KeepWaiting` for
  checkpoint states. The durable-channel fail-fast guard is
  `AsyncResponsePayloadReflection.OverridesOnRecovery`. The lost-subscriber route tag/metric gains
  a `keep_waiting` value.
- Startup validation vetoes early ACK (`AckAfterEnqueue`) on the worker subscriber: durable-flow
  wake-ups ride the worker queue and rely on broker redelivery for crash recovery, so a crash
  after an early ACK stranded the run as `Running` with no lease, no queued job, and no discovery
  API. `DurableFlowOptions.AllowEarlyAckWorkerSubscriber = true` explicitly accepts the risk;
  early ACK on the response subscriber logs a startup warning instead (at-most-once response
  delivery: the waiter times out and a durable flow restarts the step, re-sending its idempotent
  trigger). **This changes startup behavior** for configurations written against earlier
  pre-release commits — migration is one line: drop `UseAckAfterEnqueue` from the worker
  subscriber (the safe default), or set `AllowEarlyAckWorkerSubscriber = true` on the flow-store
  registration.
- Startup schema validation for manually managed database schemas: with
  `AutoCreateSchema = false`, the PostgreSQL and SQL Server channels verify the 1.0 ack-sequence
  objects once at first use and fail with an error carrying the exact migration SQL, instead of a
  raw "column does not exist" mid-operation. `docs/postgresql.md` and `docs/sqlserver.md` gain
  "Upgrading a manually managed schema" recipes (the integration suite executes the SQL Server
  recipe straight out of the error message).
- `asyncresponse.ingress.unroutable_responses` counter (plus an Error-level log): inbound
  responses with no correlation id are acknowledged by design — redelivery could never route
  them — and each occurrence is now loud instead of a Warning-level whisper.
- Channel-conformance facts for the waiter-disposal contract (see Fixed): disposing before any
  terminal signal cancels the public `ResponseTask`; disposing during an in-flight delivery
  drains it and settles as delivered; a drain outliving `DisposalDrainTimeout` faults as
  indeterminate.
- `AsyncResponseChannelOptions.DisposalDrainTimeout` (default 30 s) — the bound on how long
  waiter disposal drains an in-flight delivery — and `AsyncResponseIndeterminateDeliveryException`,
  the explicit contract for a delivery abandoned mid-flight whose outcome is unknowable.
- `FlowRunStatus.Suspended` — operator parking for durable flow runs. A suspended run ignores
  wake-ups, resumes, and failure signals (a parent awaiting a suspended child keeps waiting), so
  a dead-lettered `Running` run can be taken under manual control without a late response
  resurrecting it; a recovered terminal response is checkpointed WITHOUT waking the run (see
  Fixed). Set the status back to `Running` and call `ResumeAsync` to replay.
- `AsyncResponseCallbackAllowList.AllowDurableFlowExecutor` (default `true`): the allowlist
  authorizer now covers `IDurableFlowExecutor` explicitly instead of the reflection layer exempting
  it from authorization. Custom `IAsyncResponseCallbackAuthorizer` implementations must allow
  `IDurableFlowExecutor` when durable flows are enabled.
- Channel-contract conformance suite: one shared behavioral suite (live delivery, `Until`
  predicates, remote exceptions, timeouts, correlation isolation, lost-subscriber resume/failure
  routing, raw-JSON ingress, correlation-id reuse, subscriber counts, late-response recovery) runs
  against the in-memory reference in unit tests and against real Redis, NATS, PostgreSQL,
  SQL Server, and MongoDB in the integration suite — the in-memory channel's behavior is now an
  enforced contract rather than a de-facto spec. Multi-response streams — the library's core
  scenario — are pinned end to end: a live waiter riding out a whole checkpoint stream, the
  raw-ingress lost path (materialized payloads, checkpoint retention, the full incident replay),
  the crash-mid-stream interleaving (live checkpoint → crash → lost checkpoint → lost terminal),
  and stragglers (duplicate terminals, late checkpoints) after completion on either path, with
  correlation-id reuse intact.
- `docs/transport-semantics.md`: a per-transport semantics matrix — ack modes, delivery-attempt
  counting, dead-letter destinations, early-ACK failure handling, shutdown-drain budgets, and
  lock/lease renewal — replacing prose scattered across `configuration.md`.
- `HostShutdownTimeout` on the NATS, PostgreSQL, SQL Server, and MongoDB transports, matching the
  broker transports that already had it, so early-ACK drain budgets can be validated against host
  shutdown on every transport.
- Lock/visibility renewal: the Azure Service Bus subscriber renews the peek-lock of unsettled
  batch messages (`LockRenewalInterval`, default 10 s), SQS gains an opt-in visibility heartbeat
  (`VisibilityRenewalInterval`), and the PostgreSQL, SQL Server, and MongoDB transports renew a
  claimed row's lease automatically (fenced by `lock_id`) while its handler runs.
- `MaxStateBytes` flow-store option — an explicit cap on persisted flow-state size, replacing
  silent provider-specific limits.
- Weekly scheduled CodeQL run alongside the existing per-push analysis.
- `DurableFlowOptions.StateExpiry` default raised from 7 to 14 days — deliberately double the
  7-day default step-timeout chain (`DefaultStepTimeout` → channel `DefaultTimeout` →
  `RecoveryStateExpiry`), so a step that silently waits out the full default timeout faults and
  checkpoints before its ledger can expire instead of racing it.
- Callback authorization now runs **before** type resolution: an unauthorized
  service/method name is rejected string-first, without spending a full assembly scan on
  attacker-supplied input. Unresolvable type names are additionally negative-cached (bounded;
  entries are generation-stamped and self-invalidate when an assembly loads or a custom resolver
  registers, so an in-flight miss racing a registration can never poison the cache), and a
  poisoned recovery row no longer re-walks every loaded assembly on every delivery.
- The recovery watchdog's scan now feeds the same pure `AsyncResponseWatchdogReport.Evaluate`
  classifier it exposes publicly (the two had drifted into duplicate logic), and duplicate
  registrations for one correlation id keep the **oldest** — the scanner contract promises no
  ordering, so a young sibling yielded first can no longer mask an older stale one.
- Rejected durable-flow checkpoints are diagnosed before being reported: a ledger revision
  advanced by a concurrent lease-bypassing writer (`RecoverAsync`, `FailAsync`, operator parking)
  is reported as a concurrent write instead of a phantom "lost its execution lease", and the
  failure the checkpoint was recording travels as the inner exception instead of being discarded.
- Lost-subscriber **failure** callbacks are retried in-process (bounded, jittered — same policy as
  ingress) before the failure is handed back to the transport for redelivery, so a transient
  dependency blip no longer silently drops the only delivery of a domain-failure signal.
- The PostgreSQL, SQL Server, and MongoDB transport message dispatchers and correlation-id
  extractors now share one source-included implementation (previously three ~280-line and three
  ~106-line near-verbatim copies). Internal only: rendered log text and telemetry are unchanged,
  but structured log **message templates** did change (the provider name and queue-item noun now
  arrive as `{Provider}`/`{Unit}` properties on the same rendered text) — re-pin any
  template-matched alerts or Serilog/Seq groupings.
- Shutdown-budget defaults now fit the .NET host's 30 s `HostOptions.ShutdownTimeout` out of the
  box: `BackgroundDrainTimeout` defaults dropped from 30 s to 20 s on all transports, transport
  `ShutdownTimeout` defaults dropped from 15 s to 5 s where the value is actually consumed (Azure
  Service Bus, RabbitMQ, Google Pub/Sub, PostgreSQL, MongoDB, SQS), and the property was removed on
  the four transports where nothing consumed it (SQL Server, Kafka, Redis, NATS). The documented
  early-ACK opt-in (`UseAckAfterEnqueue(workers, capacity)` with stock defaults) previously failed
  the startup budget validation on every transport. The check itself is now one shared
  implementation that sums only the components a transport actually spends during shutdown.
- The early-ACK mode is named `AckAfterEnqueue` on every transport: Azure Service Bus, NATS, and
  PostgreSQL renamed `AckAfterReceive` → `AckAfterEnqueue` (and `UseAckAfterReceive()` →
  `UseAckAfterEnqueue()`) to match the other seven transports — the semantics were already
  identical (acknowledge after acceptance into the bounded in-process background queue).
- Response ingress retries transient infrastructure failures in-process (jittered backoff) before
  finalizing the waiter through `SetException`, and propagates when even that escalation fails so
  the transport's redelivery/dead-letter policy gets to retry the delivery; unparseable messages
  still finalize immediately.
- Retry backoff (subscriber reconnect loops, ingress retries) now applies half-jitter so replicas
  don't reconnect in lockstep waves after a broker blip.
- The PostgreSQL, SQL Server, and MongoDB response channels now share one source-included
  implementation of the provider-agnostic machinery (dispatch, heartbeat, delivery confirmation,
  cleanup, subscriptions) — previously three ~1,150-line near-copies, now thin provider classes
  over a single shared base. Internal only: no public API or behavior change, and per-message
  paths keep direct (non-virtual) store calls.
- The SQL Server transport's receive spans are renamed to `asyncresponse.sqlserver.receive`
  (previously `asyncresponse.worker.receive` / `asyncresponse.response.receive`), matching every
  other transport's naming; the role still travels as a span tag.
- NuGet packages now ship a dedicated package README instead of the repository README.

### Fixed

- **SQL Server queue names differing only in trailing spaces cross-routed messages.** The three
  logical queues share one table and are told apart by the `queue` column alone — but SQL Server
  pads the shorter operand of an equality comparison, under *every* collation including
  `Latin1_General_100_BIN2`, so `queue = N'worker'` returns the rows of both `worker` and
  `worker ` (verified on SQL Server 2022). Ordinal distinctness at startup could not see it, and
  the worker and response subscribers consumed each other's messages. Queue names with leading or
  trailing spaces are now rejected at startup, over-long ones too, and the claim query itself is
  exact — `queue = @queue AND queue + N'.' = @queue + N'.' COLLATE Latin1_General_100_BIN2` — so a
  mismatched row is never selected in the first place. Exactness has to live in the `SELECT`: a row
  rejected *after* the claim goes straight back to the head of `ORDER BY created_at`, and the next
  poll picks it again, so a single stale row would block its queue forever. The sentinel makes the
  last character non-blank, which is what defeats the padding; the explicit collation defeats the
  folding; and keeping the plain comparison as the driver preserves the claim index seek — verified
  on SQL Server 2022 against binary, case-insensitive, and `varchar` queue columns alike. The
  dead-letter prune uses the same predicate, so it cannot delete a neighbouring queue's rows.
- **A MySQL durable-flow table with no unique key on `flow_id` silently ran flows twice.** Starting
  a flow is an insert-if-absent and the store detects "already exists" from MySQL's duplicate-key
  error 1062 — with no such key nothing raises 1062, so two concurrent starts of one flow id both
  reported success and the ledger got two rows. Startup verification (which runs whether or not
  `AutoCreateSchema` is on) now checks the unique key and the full column shape alongside the
  collation, matching what the PostgreSQL and SQL Server stores already verified, and an incomplete
  table fails with the shape it needs instead of a raw provider error. A **prefix** key
  (`UNIQUE (flow_id(100))`) is refused as well, and fails the opposite way: it constrains only the
  first *n* characters, so two distinct ids sharing that prefix collide on 1062 and the second flow
  never starts. Column checks are real ones — type, width, sub-second precision, and nullability —
  because names alone let `flow_id varchar(10)` pass startup and then truncate the 400-character
  ids the public contract permits, and let a whole-second `datetime` round the lease arithmetic
  this store runs on `UTC_TIMESTAMP(6)`. Widths and precisions are minima, so a more generous
  schema still starts.
- **Ingress no longer logs message bodies.** The response path logged the raw JSON and the worker
  path logged the entire envelope — arguments and propagated context included — at Debug, in the
  same file whose comments state that payloads stay out of logs by policy (docs/security.md).
  Both now log a size and safe routing metadata — the correlation id, and the target service and
  method once the envelope has been read — and nothing derived from the content. A hash prefix
  looks like harmless metadata but is a content oracle: it is deterministic, so equal payloads are
  visibly equal across messages and hosts, and a low-entropy payload (a status enum, a small id, a
  boolean) can be confirmed outright by hashing the guesses. Trace and correlation ids already tie
  an entry to its conversation, and dropping the hash also stops the ingress allocating and
  digesting every body it handles.
- **Identifiers must be well-formed UTF-16.** Correlation ids and flow ids alike: an unpaired
  surrogate is not merely invalid, it *collides*. Every UTF-8 encoder in the framework substitutes
  U+FFFD for one rather than failing, so an id containing a lone `U+D800` and an id containing a
  literal `U+FFFD` produce identical bytes — and therefore one NATS subject, one recovery key, and
  one stored value — for two conversations the engine treats as different. Rejected at every public
  boundary, and the NATS subject/key schema now encodes and decodes with a strict UTF-8 encoder so
  the collision is unreachable even for an id read back from an older store.
- **A worker job's correlation id is validated before its handler runs.** An id arriving over a
  broker got no portability check, so a padded or over-long one executed the handler and only then
  failed on the implicit response publish — after the side effects, with the transport redelivering
  to repeat them. It is now rejected up front: the job is dropped and acknowledged with an Error log
  and a `rejected` worker outcome, never redelivered. A null or blank id still runs: that is a fire-and-forget job with no response to publish.
- **MySQL flow-table verification covers the character set and extra columns.** A
  `latin1 COLLATE latin1_bin` flow_id passed the collation check and then rejected most non-Latin
  ids; an extra `NOT NULL` column with no default passed everything and made every create fail,
  because this store names only its own columns. Both are refused now, with generated,
  auto-increment, defaulted, and nullable extras still allowed.
- **MySQL no longer reads every duplicate-key error as "this flow exists".** Error 1062 says some
  unique constraint rejected the row, not which one. On a table carrying a legacy prefix key
  alongside the required one, a *different* id sharing the first *n* characters raised 1062 and the
  store returned `false` for a flow that had no row and never ran. The row's existence is now
  confirmed before the error is believed; otherwise the database error propagates.
- **Positive sub-second SQS durations no longer truncate to zero.** `VisibilityTimeout`,
  `ReceiveWaitTime`, and the redelivery delay each crossed an `(int)TotalSeconds` conversion, so a
  validated 500 ms visibility timeout became 0 — the message went visible again the instant it was
  received and a second consumer could handle it concurrently, which is exactly what the timeout
  exists to prevent. They now round up, matching the delayed-publish path; zero stays zero.
- **The EF Core store accepted any non-blank `flowIdCollation`**, including valid but case-folding
  ones such as `Latin1_General_100_CS_AS`. "I chose a collation" and "I chose an ordinal one" are
  different claims and only the second is what the primary key needs, so the declared value is now
  checked against the provider's own rule (`_BIN`/`_BIN2` on SQL Server, `_bin` on MySQL).
- **The ordinal-identity contract now requires a genuinely binary collation.** Accepting any
  case-sensitive collation was not enough: `_CS_AI` folds accents (`cafe` = `café`) and even
  `_CS_AS` folds width (`ab` = `ａｂ`) unless it carries `_WS` — both probed on SQL Server 2022. The
  verifier requires `_BIN`/`_BIN2`, with remediation in the message.
- **Ids with surrounding spaces are rejected** — flow ids and correlation ids alike. The same
  padding rule (and MySQL's PAD SPACE `utf8mb4_bin`) makes `"flow"` and `"flow "` one key to the
  database while the library compares them ordinally and counts two flows, or routes two
  conversations.
- **Public string bounds are enforced where the value enters**, not at its first database write:
  correlation ids at 400 UTF-16 code units (the new `AsyncResponseChannelOptions.MaxCorrelationIdLength`)
  and SQL Server queue names at 200, both matching the column that stores them. Correlation ids are
  checked at *every* channel boundary — the fluent builder, `IAsyncResponseSubscriber`,
  `IAsyncResponsePublisher`, the raw publish path, and `IAsyncResponseIngress` — on all six
  channels, with a conformance contract pinning it. Every public entry point *throws* on a
  non-blank id that breaks the contract — swallowing a caller's typo only leaves a waiter to time
  out much later, with nothing at the call site to explain why. The untrusted edge is the one
  exception: `IAsyncResponseIngress` and the internal raw publish path it drives log the id at
  error level, acknowledge, and never write, because a broker message that throws comes straight
  back around on redelivery, forever. A blank id keeps its long-standing log-and-skip on the
  publish side, since there is nothing to act on.
- **Named SQL Server reply targets are validated as queue names.** A reply target's queue reaches
  the same `nvarchar(200)` column by a different route — it is handed to remote publishers as the
  reply address — so an over-long name failed their insert and a space-padded one landed rows the
  exact-matching claim predicate never returns. Checked at `AddReplyTarget` and again when the target
  is resolved, since `ReplyTargets` is publicly mutable.
- **Scheduled-flow registration validates the whole portable contract**, by running the occurrence
  id the scheduler will actually mint through the same check the store's create uses. Duplicating
  only the length rule let a name containing `/`, `?` or `#` register cleanly and then fail on
  *every* occurrence at 3 a.m., logged and discarded.
- **EF Core refuses to start against a mapping that leaves `flow_id` uncollated on a case-folding
  provider** (SQL Server, MySQL). The choice is still the application's — this package owns no DDL
  — but silence is no longer the default. The decision is recorded as a model annotation, because
  EF Core strips relational configuration the runtime never reads and asking a runtime property
  for its collation throws.
- **MySQL verifies the effective `flow_id` collation through `information_schema`**, independently
  of its own DDL. `CREATE TABLE IF NOT EXISTS` leaves a table an earlier build created exactly as
  it was, and `AutoCreateSchema = false` issues no DDL at all, so the `COLLATE` clause only ever
  protected tables this build created. The check carries the exact `ALTER TABLE`.
- **SQL Server schema verification covers operational defaults and primary keys.** A pre-existing
  table missing the `created_at` / `available_at` / `attempts` / `recovery_claimed` defaults passed
  verification and failed every insert with error 515; a behavior-changing default (a shifted
  `created_at`, a future `available_at`) passed silently; and a table with no primary key passed
  while quietly accepting the duplicates the idempotent publish relies on it to reject.
- **A response could be delivered to a waiter whose correlation id differs only in case.** The
  database channels query one exact correlation id and forwarded every returned row, but "exact"
  is the database's opinion: SQL Server columns inherit the database collation, and the common
  default is case-INSENSITIVE, so a query for `FOO` returns the rows of `foo` and both waiters
  completed with the same payload — one of them holding somebody else's response. Correlation ids
  are compared ordinally by contract, so the dispatch loop now re-checks the returned id itself
  (which also protects tables created before this fix, and logs an actionable error instead of
  delivering), and the SQL Server DDL pins `COLLATE Latin1_General_100_BIN2` on every id column —
  correlation ids, flow ids, and queue names, in the channel, transport, and durable-flow stores.
  MySQL's `flow_id` gets `utf8mb4_bin` for the same reason. The channel conformance suite gained a
  case-variance contract that runs on every channel, and the durable-flow store contract gained one
  that runs on every store — which is how the same defect was found in the **EF Core** package,
  whose schema is application-owned: `ConfigureAsyncResponseDurableFlows` now takes an optional
  `flowIdCollation` (with the new `AsyncResponseFlowIdCollations` constants for SQL Server, MySQL,
  PostgreSQL, and SQLite), because a provider-agnostic mapping cannot pick the name itself. Set it
  — on SQL Server or MySQL the database default folds case.
- **SQL Server stores now verify their objects against the catalog after creating them**, as the
  PostgreSQL stores have since the previous release. `IF OBJECT_ID(N'…', N'U') IS NULL` answers
  only "is there a user table with this name", so a name held by another AsyncResponse component's
  table silently suppressed creation (failing later on a missing column) and a name held by a view
  or synonym failed with raw error 2714. The new verifier — running inside the DDL transaction, so
  under the application lock the SQL Server stores already share — checks object kind, every
  declared column's type and nullability, sequence monotonicity, extra columns that would break
  inserts, and that identity columns carry a binary (`_BIN`) collation, each with remediation in
  the message. A collision that breaks the DDL batch before verification can run (an index over
  columns another component's table does not have) is wrapped with the same guidance instead of
  surfacing as a raw `SqlException`.
- **A legal SQL Server flow table could derive an illegal constraint name.** The `revision`
  column's default was named `DF_{table}_revision`, so a table name the store otherwise accepts
  (117 characters) produced a 129-character identifier and the CREATE failed with error 103 —
  SQL Server's cap is 128. The default is now unnamed; nothing ever read it by name.
- **The portable flow-id contract now covers bytes and characters, not just length.** A
  400-character id is within every `flow_id` column but can be 1200 UTF-8 bytes, which Cosmos DB
  (1023-byte limit) rejects, and `/`, `\`, `?` and `#` are rejected by Cosmos outright while every
  other store accepts them. Both are validated centrally at creation alongside the existing
  character cap, via the new `DurableFlowOptions.MaxFlowIdBytes`.
- **Durable timers no longer discard the redelay stall proof.** When consecutive hops prove the
  publishing and delivery-gating clocks disagree, the shared executor releases the job early — but
  a timer step that then suspends minted a NEW wake-up whose stall counters start at zero, so the
  run rebuilt the same proof every lap and never finished. The forced-early execution is now
  marked for the invocation, and a timer step that sees it waits out its remainder in process
  instead of enqueueing an envelope that forgets what the previous hops established.
- **A code change could terminally fail an already-parked timer.** `DelayAsync` validated the
  CURRENT argument before preferring the checkpointed due time, so a deployment that changed the
  delay to something the ceiling rejects failed runs that were already sleeping on a perfectly
  valid one. The persisted instant now wins outright and the argument is not examined on a replay
  — the contract `DelayUntilAsync` always honored.
- **Three cron corrections.** `?/2` is now star-shaped like `*/2` (the documented `? == *`
  equivalence had applied only to a bare `?`, so a stepped `?` silently flipped the
  day-of-month/day-of-week rule to OR); the search horizon saturates at `DateTime.MaxValue`
  instead of being pulled back below the candidate (which made even `* * * * *` report "no next
  occurrence" in year 9999); and walking off the end of the representable calendar returns
  `null` rather than throwing.
- **The NATS worker transport now retries transient JetStream *provisioning* failures, not just
  publishes.** Stream creation runs lazily on the first publish — exactly when a JetStream API
  request is likeliest to time out (`NatsJSApiNoResponseException`, "No API response received
  from the server"): right after startup, or after any JetStream hiccup, since the once-flag only
  latches on success. That call was the single path in the transport without the bounded
  exponential backoff its own contract promises, so a transient condition absorbed one line later
  on the publish itself failed the caller's enqueue outright. It now retries on the same
  `PublishMaxAttempts` / `PublishRetryBaseDelay` / `PublishRetryMaxDelay` terms. Observed as
  random cross-product matrix-cell failures in CI, each at exactly the five-second JetStream API
  timeout. The retry classifier was corrected at the same time: a JetStream API request the server
  ANSWERED with an error (`NatsJSApiException` — "stream name already in use", a rejected config
  change) is a decision, not a blip, and inherits `NatsException`, so it was being retried like
  one; only 5xx API answers, where the server itself reports a temporary condition, retry now.
- **A maximum-duration durable timer can no longer expire its own ledger.** `DelayAsync` /
  `DelayUntilAsync` accepted sleeps up to the 3650-day persistence ceiling itself, while the
  sleeping ledger's TTL (`sleep + StateExpiry`) saturated at that same ceiling — a
  ceiling-length sleep stamped a TTL that expired exactly at the due instant, so the wake-up
  found the flow state gone and the run hung unfinished forever. Sleeps are now capped at
  ceiling − `StateExpiry` (default 14 days → 3636 days), keeping the full idle margin between
  due time and expiry, and the span is validated **before** the due-time arithmetic —
  `TimeSpan.MaxValue` previously overflowed `UtcNow.Add` with a retriable
  `ArgumentOutOfRangeException` that burned the delivery budget; both now fail terminally with
  the budget in the message.
- **Scheduled flows no longer report an occurrence as "ran exactly once" when nothing ran.**
  The scheduler classified ANY `InvalidOperationException` from the start delegate — including
  one thrown by the user's input factory, before any store call — as the benign
  deterministic-id duplicate. The idempotent-start conflict now throws the dedicated
  `DurableFlowIdConflictException` (public, derived from `InvalidOperationException` for
  compatibility), the scheduler keys the duplicate reading off exactly that type, and every
  other exception is logged as the failed start it is.
- **Three cron correctness gaps.** (1) The next-occurrence horizon was 8 years — sparse-but-valid
  schedules (`0 0 29 2 */7`, Feb 29 on a Sunday: gaps up to 40 years around skipped century leap
  days) fired once and then permanently stopped, indistinguishable from "Feb 30". The scan now
  covers 400 years — a full Gregorian cycle (146 097 days, exactly 20 871 weeks), so a miss is a
  completeness *proof* of unsatisfiability, and misses skip by month/day so the far scan stays
  cheap. (2) A spring-forward-gapped wall time mapped through the pre-transition offset to a
  point PAST the jump (02:30 in a 02:00→03:00 gap fired at 03:30, not the documented gap end),
  and that phantom-late instant also broke next-occurrence ordering — a re-query from inside the
  half-open window skipped it entirely. Gapped times now fire at the transition instant itself,
  with all gapped minutes collapsing onto one fire. (3) Step masks were built with `int`
  arithmetic: a step near `int.MaxValue` overflowed `value += step` and the six-bit shift
  masking minted phantom low values (`1/2147483647` gained minute 0). The accumulators are now
  `long`, preserving Vixie's "oversized step → start value only" semantics.
- **Flow-id length is now a portable contract, enforced centrally.** SQL Server, MySQL, Oracle,
  and EF Core declare `flow_id` as a 400-character column while the other stores are unbounded,
  so a long id worked on some providers and failed on others — or worked as a root and started
  failing the day a child (`:{stepName}`) or scheduled (`sched:{name}:{timestamp}`) suffix was
  appended. Every final id is validated at creation against the new
  `DurableFlowOptions.MaxFlowIdLength` (400): over-long root ids are rejected at `StartAsync`,
  an over-long composed child id fails the parent terminally with the budget in the message
  (deterministic on every replay — retrying a store rejection would be waste), and
  `WithScheduledFlow` validates the final occurrence-id length at registration.
- **Lost-subscriber recovery now raises the step-completed observer event.** `RecoverAsync`
  checkpoints the recovered terminal payload, and the replayed execution short-circuits the
  memoized step — so observers (including the Testing probe's step waiters) never saw that
  completion. The executor now notifies `OnStepCompletedAsync` for the settled step before
  waking the run. Best-effort by necessity: once the checkpoint settles the pending correlation
  id is gone, so a redelivered `RecoverAsync` can no longer attribute the completion — unlike
  run-finished, which re-derives from persisted status.
- **Timed-out `FlowTestHarness` waiters no longer accumulate.** A waiter that hit its real-time
  guard stayed registered forever: every future probe event re-evaluated its predicate and its
  completion source pinned the captured closures. Waits now remove their waiter in a race-safe
  `finally`.
- **The database transports' per-delivery dispatch cost dropped ~3.4× (PostgreSQL, SQL Server,
  MongoDB) — without weakening lease protection.** The claim-lease heartbeat introduced with
  the July hardening tore down its renewal machinery with a thrown-and-caught
  `TaskCanceledException` per message — ~6.5 µs and 1.3 KB on a dispatch path that otherwise
  costs well under a microsecond. The beat now observes cancellation exception-free
  (`ConfigureAwaitOptions.SuppressThrowing`). The heartbeat is still armed BEFORE any user code
  runs: a handler can burn its entire lease synchronously (CPU work or blocking I/O before its
  first await), and only an already-armed beat — firing on a timer thread — renews under a
  blocked handler thread. (A briefly considered lazily-armed variant was withdrawn as unsound
  for exactly that case and is pinned against by a fact whose handler blocks its thread until
  it OBSERVES a renewal.) Renewal cadence, fencing, and lease-lost semantics are unchanged.
  Locally measured ~1.0 µs / 888 B per dispatch, versus 3,465 ns / 1,392 B before the fix and
  217 ns / 88 B at the pre-heartbeat baseline — the residual is the price of arming sound lease
  protection per delivery, negligible beside the database claim round-trip itself.
- **The in-memory channel's wire-parity materialization dropped its string detour.** The
  per-waiter materialization introduced with the aliasing fix serialized to a UTF-16 string and
  deserialized back through the reflection conversion path; it now serializes once per publish
  straight to UTF-8 bytes and deserializes each waiter's instance from those bytes with the
  same case-insensitive matching — byte-identical semantics (the conformance wire-parity and
  fan-out facts are the regression guard), fewer allocations, no transcodes. The remaining
  ~200 ns/delivery over the pre-fix baseline is the price of the correctness contract itself:
  every waiter gets its own wire-true instance instead of an alias of the publisher's live
  object. The watchdog/health-check evaluation cost added by the July observability work
  (order-independent dedupe, richer health data) is retained deliberately — those run per scan
  interval and per health probe, not per message.
- **PostgreSQL schema creation now verifies, against the catalog, that every relation it
  ensured actually IS what it intended (channel, transport, and durable-flow stores).**
  Per-component name-plan validation cannot see the OTHER packages sharing a schema: a channel
  table occupying the transport's derived claim-index name (or vice versa) let
  `CREATE ... IF NOT EXISTS` — which matches ANY relation in the shared namespace — silently
  skip the DDL, leaving a missing index or a "table" that was really someone else's index.
  After its DDL, each store now checks `pg_class`/`pg_index`/`pg_attribute`/`pg_sequence` (in
  the same transaction, under the shared advisory DDL lock) that every expected name resolves
  to the expected relation kind **and shape** — tables verified column by column (name, type,
  nullability, and for runtime-relied defaults the exact `pg_get_expr` rendering: a same-named
  default computing something else — `created_at DEFAULT now() + interval '1 year'` — silently
  shifts every timestamp the store compares, and a future `available_at` default would strand
  transport jobs), rejecting extra columns that are NOT NULL without a default (every normal
  insert would fail with 23502), with the expected primary key; indexes verified to sit on
  the expected table as plain, non-unique, non-partial, valid-and-ready btrees over exactly the
  expected key columns in order; the ack sequence verified as the required cross-process
  monotonic clock (`bigint`, `INCREMENT 1`, `CACHE 1` — a larger cache hands sessions private
  blocks and breaks cross-session ordering — `NO CYCLE`, full positive range); everything
  verified permanent (not UNLOGGED/temporary). `CREATE ... IF NOT EXISTS` explicitly guarantees
  none of this about an existing object. A same-KIND collision that breaks the dependent index
  DDL itself (`column ... does not exist`, SQLSTATE 42703) is translated into the same
  actionable collision error instead of a raw column error. Failing is actionable on whichever
  component starts second, regardless of startup order. The verifier is one source-linked file
  compiled into all three packages. Pinned by integration tests running cross-component
  collisions (different-kind and same-kind, both orders), a crafted table that satisfies the
  index DDL but lacks operational columns, the wrong-index-definition case, and the
  integer/descending-sequence cases on a real server.
- **RabbitMQ rejects non-positive `NetworkRecoveryInterval` instead of breaking automatic
  recovery.** The value is copied verbatim into the client's `ConnectionFactory`, whose
  recovery loop uses it directly as a `Task.Delay`: a negative interval faulted — and
  TERMINATED — that loop (the connection never recovered), and zero spun it. The old
  "fall back to 5 seconds" behavior only ever applied to the subscriber's start-retry delay,
  not the client's recovery loop, so the interval is now strictly positive (and
  timer-ceiling-bounded) with the subscriber fallback removed.
- **MongoDB stores validate effective namespaces — including the derived counters collection —
  against the injected database name at construction.** MongoDB limits a namespace
  (`database.collection`) to 255 UTF-8 bytes (235 sharded); only the store knows the actual
  database name, and the derived `{MessageCollection}_counters` namespace is 9 bytes longer
  than anything static validation sees, so a near-limit configuration passed every check and
  failed at the first ack-sequence draw. The channel (all four effective namespaces), transport,
  and durable-flow stores now fail construction with the computed byte count; collection-name
  validation additionally rejects the reserved system namespace appearing anywhere in a dotted
  name, and the durable-flow options gain the same character rules as the channel/transport.
  Ownership-ledger claims are independent of `AutoCreateIndexes`: disabling index DDL no
  longer silently disables cross-component collision protection (the new
  `UseOwnershipLedger` option — default `true` — is the distinct, explicit opt-out for
  least-privilege deployments that cannot write the ledger collection). DI-hosted Mongo
  components additionally claim their effective collections — derived ones
  included — in a container-scoped ownership ledger keyed by cluster + database: a durable-flow
  store configured onto the channel's derived `{MessageCollection}_counters` collection (whose
  TTL index would silently delete the ack-sequence counter) now fails startup in either
  construction order, naming both claimants. Because that in-memory ledger ends at the
  container boundary, every store also claims its collections in a PERSISTED ledger — one
  atomic upsert per collection into the reserved `asyncresponse_ownership` collection at first
  use — so two independent hosts (or a directly constructed store) sharing a database fail the
  same way, in either startup order; restarts re-claim idempotently, deployments that cannot
  write the ledger opt out with `UseOwnershipLedger = false`, and the error text covers removing
  a stale claim after a deliberate reconfiguration. The namespace byte limit is now enforced at
  MongoDB's SHARDED bound (235 bytes, was 255): a 236–255-byte namespace is only valid while
  the collection stays unsharded, and a later shard-enable would strand it.
- **Derived index names now reserve suffix space at the identifier caps, and the full
  object-name plan is validated (PostgreSQL, SQL Server — channels and transports).** The
  generated index names truncated as a whole, so a maximum-length table name derived its own
  name: on PostgreSQL `CREATE INDEX IF NOT EXISTS` matched the table relation and created ZERO
  indexes; on SQL Server both indexes shared one name and only the first was created — silent
  full scans either way. Index names now truncate the table STEM (as the ack-sequence name
  already did), identifier length is enforced at validation (63/128 — PostgreSQL silently
  truncates longer names server-side; SQL Server errors at DDL), and the complete effective name
  plan (tables + derived sequence + derived indexes) is checked for pairwise distinctness, which
  also catches a table occupying a derived name outright and two long tables whose reserved
  stems truncate identically. The MongoDB channel likewise reserves the derived
  `{MessageCollection}_counters` name — a recovery collection occupying it would have let the
  TTL reaper silently delete the ack counter. The same rule is applied to the durable-flow
  stores' derived `{TableName}_expires_idx` (PostgreSQL, SQL Server, MySQL, Oracle): stem
  truncation at each provider's cap, identifier-length validation, and a PostgreSQL
  relation-namespace collision guard. Boundary integration tests now assert the expected
  catalog indexes on real servers.
- **The timer-ceiling/persistence-bound classification now covers every timeout knob in every
  package** — completing the "passes validation, throws (or hangs) mid-operation" family at both
  ends. Timer-armed knobs (retry delays, poll/drain/shutdown timeouts, lock and visibility
  renewal intervals, the watchdog interval and startup delay, the NATS channel's confirmation
  and probe timeouts that feed `NatsSubOpts.Timeout`) are bounded by the ~49.7-day .NET timer
  ceiling; values that become persisted or server-side "now + value" stamps (DB `LockTimeout`
  renewal aside, redelivery-delay stamps, dead-letter retention, NATS NAK delays) carry the
  3650-day persistence bound instead — and deliberately
  accept beyond-timer-ceiling values. Client-specific domains are tighter still and enforced
  with their own reasons: the Kafka client passes timeouts as 32-bit milliseconds
  (`OperationTimeout`, `PollTimeout` ≤ ~24.8 days) and librdkafka caps
  `auto.commit.interval.ms` at one day; AMQP heartbeats are 16-bit seconds
  (`RequestedHeartbeat` ≤ 65535 s, zero = disabled). Google Pub/Sub's retry delays and shutdown
  timeout previously had NO validation at all. Zero remains valid where it means "skip the
  wait" (`Watchdog.StartupDelay`).
- **Durable-flow option bounds re-classified to their actual sinks — a valid 60-day lease or
  progress throttle no longer fails startup.** The previous release's upper bounds over-reached:
  `ExecutionLeaseDuration` is a persisted lease deadline (the timers are the renew interval and
  a capped poll) and now carries the persistence bound rather than the timer ceiling, the
  explicitly timer-armed `ExecutionLeaseRenewInterval` carries the timer ceiling, and
  `ProgressPersistenceInterval` — only ever compared against elapsed time — is merely
  non-negative again. The defensive lease-release-on-construction-failure path (unreachable
  after validation, and mislabeled its own failure) is removed; lease expiry remains the
  backstop.
- **A terminal response racing the waiter's registration can no longer orphan a callback-armed
  recovery registration (Redis, NATS).** Both channels go live before the recovery state is
  saved; a response completing the waiter in that window ran cleanup whose delete preceded the
  save — the save then committed a registration nothing would ever delete, and any later publish
  on that correlation id resurrected the resume/failure callback for a completed wait. Both
  channels now compensate after the save when cleanup already started (the in-memory channel's
  existing post-save check, ported). On Redis, a message pumped INSIDE SubscribeAsync could
  additionally complete cleanup before the subscription handle existed, skipping the unsubscribe
  — a zombie server-side subscription that made every probe/publish count a live waiter and
  suppressed recovery for that correlation id until process exit; the creator now unsubscribes
  post-assignment when cleanup already ran.
- **The database channels' same-tick delivery-vs-history tie is now arbitrated by a monotonic
  ack sequence — exact except for a narrow conservative residual.** A
  message acked in the same server-clock tick a waiter registered in was indistinguishable
  between "history a reused correlation id must not replay" and "a cross-process fan-out
  delivery this waiter is part of"; the watermark resolved it in the safe at-most-once
  direction, costing the fan-out waiter its response (a stall to its step timeout). Delivery
  claims now stamp `acked_seq` from a store-side monotonic sequence (PostgreSQL/SQL Server: a
  `SEQUENCE`; MongoDB: a counter document) and every waiter registration draws its position from
  the same sequence. Timestamps remain the primary comparison — a sequence value is drawn before
  its claim becomes visible, so it must not outrank truthful unequal timestamps (a claim can
  draw, stall past a registration, and truthfully land in a later tick) — and the sequence
  breaks only the tie, where a claim visible before a same-tick registration necessarily drew
  earlier and so can never replay history. The one conservative residual (a draw stalled from an
  earlier tick into the exact registration tick) resolves as the old rule always did. Additive
  schema — the column/sequence are auto-created when schema creation is enabled, and rows acked
  by an older build fall back to the previous timestamp rule **permanently**: the sequence is
  stamped only when the same claim transitions `acked_at` from null, never back-filled onto a
  legacy-acked row (a fresh stamp against an old `acked_at` would let a tick-tied waiter replay
  its predecessor's response during a rolling upgrade).
- **Maximum-length message-table names no longer collide with their generated ack-sequence
  name.** `{table}_ack_seq` was truncated as a whole, so a 63-character PostgreSQL (or
  128-character SQL Server) table name produced the table's own name: PostgreSQL silently skipped
  sequence creation (tables and sequences share a namespace) and failed at the first `nextval`,
  SQL Server failed at `CREATE SEQUENCE`. Suffix space is now reserved before capping, and the
  PostgreSQL managed-schema validation checks `relkind = 'S'` so a table can never satisfy the
  sequence check. Pinned end-to-end with maximum-length table names on real PostgreSQL and
  SQL Server.
- **Interval and TTL options are bounded by what the runtime can represent.** Timer-armed knobs
  (poll/heartbeat intervals, retry delays, step timeouts, lease renew intervals) are validated against
  the ~49.7-day .NET timer ceiling, and persisted-TTL/deadline knobs (retentions, expiries,
  confirmation timeouts, `DurableFlowOptions.StateExpiry`) against a 10-year stamp-arithmetic
  bound — closing the "passes validation, throws mid-operation" family: a `TimeSpan.MaxValue`
  confirmation timeout overflowed AFTER the publisher's insert (reporting failure for a possibly
  delivered response), and an over-ceiling poll interval killed its background loop. The
  in-memory flow store additionally saturates caller-supplied TTL stamps like every external
  store.
- **A NATS consume-loop failure during waiter registration now throws instead of returning a
  faulted waiter.** The loop's death faults the response task with a TRANSPORT error — nothing
  was delivered and nothing ever will be — but registration treated any settled task as a
  delivered response, returned the waiter, and the builder then fired the remote trigger with no
  live subscription and no recovery state left to route its response. Registration now
  distinguishes loop deaths from delivered failures and throws, so the operation never starts;
  a delivered failure envelope still settles the wait as before. The distinction is carried BY
  the settlement itself (an internal marker on the fault, unwrapped before the public
  `ResponseTask`), not a side-band flag: only a loop fault that actually WINS the settlement
  aborts registration, so a loop dying just after a terminal payload landed can never discard
  the delivered response.
- **In-memory same-type fan-out is now wire-true.** The exact-type fast path handed the
  publisher's live payload instance to every same-type waiter — one shared mutable reference
  across the fan-out, with `[JsonIgnore]` in-process state visible that no broker-backed channel
  can deliver, contradicting the conformance materialization contract. The publish now
  serializes the declared payload once and every waiter (same-type included) materializes its
  own instance, byte-equivalent to what Redis/NATS/database waiters receive; pinned by a
  same-type fan-out conformance fact on all six channel derivations.
- **Completed durable-flow steps no longer retain a stale `PendingPayloadTypeFullName`.** The
  response-winning cancellation settlement cleared only the correlation-id breadcrumb; the
  declared-type breadcrumb is now cleared centrally on every settlement path, per the
  `FlowState` contract.
- **The in-memory worker transport now honors the redelivery contract.** A failing job was
  dropped on its first failure — silently voiding durable-flow crash/contention recovery (the
  revision conflict's designed "abandon and let the delivery retry") on the dev transport. Jobs
  now retry in place with exponential backoff up to
  `InMemoryWorkerTransportOptions.MaxDeliveryAttempts` (default 5, `0` = unlimited;
  `RetryBaseDelay`/`RetryMaxDelay` pace it, validated against the ~49.7-day .NET timer ceiling so
  a delay `Task.Delay` rejects can never silently void the retry contract), then drop loudly: an
  error log plus a `dropped` outcome on `asyncresponse.worker.jobs` (broker transports
  dead-letter at this point instead).
- **A DB subscriber heartbeat can no longer resurrect a just-deleted subscriber row.** A cleanup
  landing between the heartbeat's snapshot and its upsert had its row re-created for up to one
  heartbeat-timeout window, during which every publisher counted a phantom live waiter and
  lost-subscriber recovery was suppressed for that correlation id. The heartbeat round now
  re-checks its snapshot afterwards and issues a compensating delete for any registration
  dropped mid-round — including after a FAILED round: SQL Server commits per-batch and MongoDB
  bulk-writes unordered, so a round that throws may still have landed the resurrecting upsert
  (PostgreSQL, SQL Server, MongoDB).
- **Shared-correlation dispatches whose registrations legitimately take different recovery routes
  now report `route=mixed`** on the lost-subscriber metric and publish span instead of
  `unclassified`, which was indistinguishable from a poisoned payload; each registration's own
  dispatch span carries its true route as before.
- **Unresolvable payload type names no longer re-scan every loaded assembly per redelivery.** The
  recovery classifier now shares the callback resolver's bounded, generation-stamped negative
  cache — invalidated automatically when an assembly loads or a resolver registers, so a
  late-loading plugin is picked up immediately while a poisoned/renamed type name costs a
  dictionary hit (its diagnostic still fires per attempt).
- **The library's type caches no longer pin collectible (plugin) AssemblyLoadContexts.** Resolved
  types, conversion/invocation plans, and `OnRecovery` override detection all skip strong caching
  for types from collectible assemblies, so unloading a plugin context actually reclaims it —
  verified by an unload test exercising every cache. Note the runtime boundary that remains:
  `System.Text.Json` pins any collectible type it serializes via runtime-internal caches, so for
  unloadable plugins keep payload/service contract types in a non-collectible contracts assembly
  (documented in `docs/security.md`).
- **A registration step failing after a response already settled the wait no longer discards the
  response (InMemory, Redis, NATS).** When a delivery completed the waiter while the
  recovery-state save was still in flight and the save (or, on NATS, the post-save server flush
  reading its token from the lifetime source the settled wait's cleanup had disposed) then
  failed, `CreateResponseWaiter` rethrew — throwing away a response the waiter already held, the
  exact loss the library exists to prevent, while the same interleaving with a healthy store
  returns the completed waiter. All three creators now return the completed waiter on a
  post-settlement failure (an unsettled registration failure still throws, unchanged); NATS skips
  the flush outright once cleanup started, and the in-memory channel's post-save compensation
  delete is now best-effort like the broker channels' instead of failing the create.
- **A resumable response with only a failure callback registered now engages it.** A registration
  armed with just `OnLostSubscriberFailure` ("tell me if my flow dies") dropped resumable terminal
  responses with a warning on every redelivery until the registration's TTL; the flow cannot
  proceed without a resume callback, so the failure route now fires with the materialized payload
  — mirroring the unclassifiable route's conservatism. Registrations with neither callback keep
  the warn-and-retain behavior.
- **Recovered step checkpoints serialize as the step's DECLARED response type.** Lost-subscriber
  recovery checkpointed the materialized payload by its runtime type; for `[JsonPolymorphic]`
  contracts the runtime type is the derived payload, whose serialization omits the discriminator —
  breaking every replay against an abstract declared base or silently truncating against a
  concrete one. The awaited step now records its declared response type next to the re-attach
  breadcrumb (`FlowStepState.PendingPayloadTypeFullName`, additive), and recovery serializes the
  checkpoint as that type, falling back to the runtime type for ledgers written before the field
  existed.
- **A re-attaching execution takes a recovery checkpoint that landed between its state load and
  its waiter registration.** Recovery's wake-up delivery finds the re-attached execution's own
  lease alive and acks as a duplicate, so nothing would ever wake the parked wait — it burned the
  full step timeout (and could strand outright once the transport's redelivery window lapsed).
  After registering its waiter, a re-attach now re-reads the persisted checkpoint and
  short-circuits with the recovered result; recovery always checkpoints before enqueueing its
  wake-up, so the re-read is authoritative.
- **A Suspended run checkpoints a recovered terminal response without being woken.** Suspension
  still means operator control — no wake-up fires — but the recovered payload (which exists
  nowhere else once the callback returns) used to be discarded with the registration consumed,
  so an un-suspended run re-attached to a correlation id nothing could answer. `ResumeAsync` now
  continues from the recovered checkpoint.
- **Lost-subscriber recovery callbacks now receive the materialized payload, never raw broker
  JSON.** A response arriving through a broker ingress after the waiter died was classified by
  materializing it as the registered payload type — and the materialized instance was then
  discarded: the callback invocation bound the raw `JsonElement` to the callback's *declared*
  parameter type. An `object`-typed parameter (the natural shape for one callback shared across
  payload types) received a `JsonElement`, so every `payload is …` guard in the consuming flow
  silently failed; an interface-typed parameter could not be invoked at all; a base-class parameter
  silently sliced off derived state. This reproduced a production flow deadlock: duplicate resumed
  workers, an unpersisted terminal success, and a re-attached wait on a consumed correlation id.
  Both resume and failure callbacks now receive the instance the classifier materialized (the
  conservative unclassifiable path still attaches the raw payload). Classification is
  **per-registration**: each recovery registration is classified as the payload type IT registered
  — for typed in-process publishes too (normalized to their declared-type wire representation, see
  the serialization-boundary entry below), so shared-correlation registrations with different
  payload types route independently instead of all inheriting the published instance's verdict.
  Pinned by channel-conformance facts on all six channel derivations plus ingress-level regression
  tests.
- **Lost-subscriber dispatch after a raced live retry re-checks liveness before consuming
  recovery state.** On NATS, Redis, and the in-memory channel, when the first lost dispatch found a
  live subscriber (the miss had raced a fresh registration) and the re-delivery ALSO missed, the
  second dispatch ran without the liveness re-check — a delivery/probe contradiction (subscription
  interest not yet visible server-side, a stale heartbeat, subscriber churn) then consumed a live
  waiter's recovery registration. Every lost dispatch now carries the liveness probe; the retry is
  bounded, and a persistent contradiction leaves all recovery state intact (warning +
  `asyncresponse.recovery.liveness_contradiction` trace tag) instead of consuming it. The database
  channels are unchanged by design: their post-claim dispatch runs only after atomically winning
  the message for recovery, which already excludes live delivery.
- **A post-callback cleanup fault is never reinterpreted as a failed response.** The registration
  delete that follows a successfully invoked recovery callback ran inside the dispatch's
  exception scope: a store fault on that delete rethrew, the ingress retried the whole delivery
  (re-invoking the resume callback each attempt) and then published the CLEANUP exception through
  `SetException` — invoking the failure callback for a flow whose resume had already succeeded.
  The delete is now best-effort bookkeeping: a fault is logged, the registration stays until its
  TTL or the next delivery (at-least-once, watchdog-visible), and the callback's outcome stands.
  Same rule on the exception-dispatch route.
- **Recovery classification cannot diverge across the serialization boundary.** Typed lost
  dispatches are now normalized to their **wire representation** — the payload serialized as the
  publisher's DECLARED `T`, exactly as `AsyncResponseEnvelope<T>` writes it — before
  classification, and the classifier consumes only wire JSON. Neither instance reuse (which let
  `[JsonIgnore]`d in-process state and derived `OnRecovery()` overrides decide routing) nor
  runtime-type serialization (which dropped the `[JsonPolymorphic]` discriminators only the
  declared-type contract emits) can make an in-process publish route differently from the same
  response delivered by a broker. Unserializable payloads (cycles, unregistered AOT metadata)
  stay conservatively unclassifiable and take the failure route with the instance attached.
- **In-memory live fan-out matches broker channels for mixed payload types.** Two waiters with
  different declared payload types sharing one correlation id: broker channels give each waiter
  its own JSON materialization of the envelope, but the in-memory channel cast the publisher's
  CLR instance (`Convert.ChangeType`), faulting the second waiter with an `InvalidCastException`.
  Foreign CLR payloads are now re-materialized from the publisher's **declared-type** wire JSON —
  the exact envelope representation, polymorphic discriminators included (runtime-type
  serialization dropped them, faulting waiters bound to a compatible `[JsonPolymorphic]`
  contract). Pinned by concrete and polymorphic mixed-fan-out conformance facts on all six
  channel derivations. (Same-type deliveries initially kept the live-instance fast path; a later
  entry above makes same-type fan-out wire-true as well.)
- Disposing a waiter before any terminal signal now cancels its public `ResponseTask` on the
  Redis, NATS, PostgreSQL, SQL Server, and MongoDB channels, matching the in-memory reference —
  it used to stay pending forever (the disposal also destroyed the timeout, so nothing could ever
  complete it). On the database channels this also covers channel `DisposeAsync` at host
  shutdown, which runs the same cleanup over every in-flight subscription and used to hang
  still-awaiting `WaitAsync` callers. Disposal first **drains** a delivery already in flight
  (every channel implementation): a response mid-`Until`-predicate has already been claimed from
  the channel, so it settles the task as *delivered* — never a cancellation stealing a consumed
  response — and if the drain cannot PROVE settlement (the `DisposalDrainTimeout` budget lapses
  with the delivery still running, or a broker teardown failure leaves the delivery loop's fate
  unknown), the task faults with `AsyncResponseIndeterminateDeliveryException` instead of
  cancelling, because "canceled" would promise nothing was consumed and invite a durable flow to
  re-attach to a correlation id nothing can answer. Durable flows route that fault to a fresh
  restart of the idempotent step.
- A durable-flow step whose wait is cancelled — the channel disposing its waiter at host
  shutdown, or the execution's own cancellation token — no longer marks the step faulted: the
  remote operation is still in flight, so the persisted breadcrumb survives and the redelivered
  execution **re-attaches to the same correlation id** instead of restarting the step and
  re-sending the remote request on every graceful shutdown. Timeouts and real faults still
  restart the step fresh.
- The database channels' same-process fast path now uses the server-stamped `created_at` returned
  by the insert instead of the app clock; an app clock more than 1 s behind the database used to
  silently disable the fast path on every publish, degrading same-process delivery to sweep
  latency.
- The database channels' dispatch loop no longer accumulates an abandoned channel-read waiter per
  poll interval on idle channels.
- Database channels (PostgreSQL, SQL Server, MongoDB) no longer redeliver an already-delivered
  response to a new waiter that reuses the correlation id within the delivery watermark's 1 s
  clock-skew tolerance — the new waiter used to complete instantly with the previous waiter's
  stale payload. A message acked before a subscription existed is now excluded from its
  deliveries, while cross-process fan-out (waiters registered before the ack) is preserved.
  Found by the new channel-contract conformance suite; in-memory, Redis, and NATS already
  behaved correctly. The watermark's ack comparison is strict (`>`), which is load-bearing: server
  clocks are far coarser than their column precision — SQL Server's `SYSUTCDATETIME()` is
  `datetime2(7)` but advances in ~5 ms ticks, and MongoDB's `$$NOW` is millisecond-resolution — so
  a waiter re-registering within one tick of the previous ack lands on exactly `acked_at`, and a
  non-strict comparison let the stale response through on roughly 1 in 8 reuses against SQL Server.
- Durable-flow wake delivery is retried through a crashed executor's lease window, fixing flows
  that could stay `Running` forever when their only wake arrived while the dead holder's lease was
  still unexpired and was silently dropped.
- Durable channels rethrow on waiter-registration failure instead of continuing, so a
  subscribe-before-send race cannot silently arm a waiter with no recovery state.
- SQS early-ACK dispatch gates receive-loop saturation, preventing a redrive burn where messages
  were received, released, and re-received in a tight loop while the background queue was full.
- The Azure Service Bus transport assigns a unique `MessageId` per publish, so broker
  duplicate-detection can no longer drop distinct jobs that shared an id.
- Unified early-ACK hard-stop drain across transports: shutdown drains the bounded background
  queue within its budget, and failures during drain surface through `OnBackgroundFailure`
  instead of disappearing.
- Database-channel subscriber heartbeats upsert their row/document, so a pruned registration is
  resurrected instead of leaving a live waiter invisible to delivery confirmation.
- Durable channels now register the subscription before saving recovery state, and cleanup deletes
  recovery state before tearing down the subscription — closing two race windows where a
  concurrent publisher could consume a registering waiter's recovery state, or resume a wait that
  had already completed. Lost-subscriber dispatch also re-checks for a waiter that went live
  mid-dispatch (responses and exceptions alike) instead of consuming its registration.
- Early-ACK backpressure on Azure Service Bus, Google Pub/Sub, and NATS pauses receiving while the
  background queue is full instead of abandoning/NACKing, so saturation no longer burns broker
  delivery attempts or a subscription `DeadLetterPolicy`.
- The PostgreSQL, SQL Server, MySQL, Oracle, and MongoDB flow stores compute lease and expiry math
  on the database server's clock, removing client clock-skew from lease takeover.
- A shared raw-JSON response could be deserialized concurrently by racing dispatches of duplicate
  deliveries, corrupting its memoization; the cache is now synchronized.
- The Cosmos DB flow store's expired-slot reclaim no longer concedes on a moved ETag — the TTL
  purge itself can bump it mid-reclaim — and backs off briefly between attempts, so a purge race
  heals instead of spuriously reporting the flow id as taken (markedly more likely on the Linux
  emulator, but real on the service too).
- MongoDB transport publishes stamped `available_at` with the client clock while the claim filter
  compares it against the server clock (`$$NOW`), so a client running ahead of the server briefly
  hid fresh messages from consumers; inserts now mark messages available immediately on arrival,
  matching the SQL transports' server-side default.
- The in-memory transport drains already-accepted jobs on graceful shutdown instead of dropping
  them, so a clean restart cannot strand a `Running` durable flow.
- Oversized flow state now fails with a diagnosable error naming the flow, the size, and the
  limit, instead of a provider-specific write failure.
