# Changelog

Notable changes to AsyncResponse are documented here. The format follows [Keep a
Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [Semantic
Versioning](https://semver.org/spec/v2.0.0.html).

**[GitHub Releases](https://github.com/Sky4CE/AsyncResponse/releases) are the canonical release-notes location** — each
release carries the full notes for its version. This file tracks work that has landed on `main` but not yet shipped.
Security reporters credited under the [security policy](SECURITY.md) are named in the GitHub Release notes for the fixed
version.

## [Unreleased]

This is 0.1.0, the first release. The section has three parts: [what it contains](#what-010-contains), [what to look at
when you come from a build of `main`](#upgrading-from-a-build-of-main), and [the latest fixes](#latest-fixes). The full
text of the time before is in the [changelog before 0.1.0](docs/archive/changelog-before-0.1.0.md).

### What 0.1.0 contains

#### Waiting for a response

- `For<T>()` registers the waiter and only then runs the trigger, so an answer cannot come too early.
  `For<T>(correlationId)` attaches to work that somebody else has started.
- `Until(…)` reads progress messages and ends the wait with the last one. `WithTimeout`, a token or the channel's
  `DefaultTimeout` limits it.
- A failure on the remote side arrives as an exception, with its stack trace if you want that.
- Several waiters can share a correlation id, and each gets every response.
- `WithReplyTarget()` hands the trigger the address to which the remote system answers.
- Responses are published typed, as raw JSON, or through `IAsyncResponseIngress` from a webhook or a queue of your own.
- A wait that ends in the middle of a delivery says so (`AsyncResponseIndeterminateDeliveryException`) and does not pass
  for a time-out.

#### Recovery: the response comes, and its waiter is gone

- `IRecoverableAsyncResponseBuilder` stores callbacks with the wait, one to resume and one for a failure. Any replica
  can run them.
- The payload decides with `OnRecovery()`: resume, fail, or keep waiting because this is only progress.
- A callback that fails is repeated, first in the process and then by the transport. It can wait for a further response.
- A watchdog looks for waits that nobody answers. A health check, a log line and gauges report them.

#### Durable flows

- A flow is a plain C# class. `StepAsync`, `AwaitStepAsync`, `AwaitChildFlowAsync`, `DelayAsync` and `DelayUntilAsync`
  are its steps, `SetValueAsync` and `ReportProgressAsync` its notes. After a crash or a deploy it goes on behind the
  last finished step.
- A start is idempotent by its flow id. It is published before anything is stored, and on the PostgreSQL and SQL Server
  transports it can be part of your own transaction.
- One execution at a time, guarded by a lease and by revisions in the store.
- A flow that waits gives its place to the next job and uses up no delivery attempt, however often its process ends.
- A flow outlasts an outage of its flow store or of the response channel.
- `WithScheduledFlow` starts flows by cron, at most one run for each occurrence over all replicas.
- `IDurableFlows.SuspendAsync` sets a run aside, and `ResumeAsync` lets it go on.
- Compensation, best effort and long loops are patterns in the [guide](docs/durable-flows.md).
- The ledger has limits: `MaxRetainedSteps`, `MaxStateBytes`, and a warning at `LedgerSizeWarningBytes`.
- `IDurableFlowExecutionObserver` sees every step, attempt and end.

#### Worker jobs

- `EnqueueWorkerAsync<TService>(service => service.Method(…))` runs a method of a registered service on any replica, at
  once or after a delay.
- Ambient context travels with a job through `IAsyncResponseContextPropagator`, and its span is linked to the one that
  enqueued it.
- An oversized job fails where it is enqueued (`WorkerJobTooLargeException`).

#### Channels: how responses reach their waiter

- **In-memory**, for one process.
- **Redis**: pub/sub, also on a cluster and on Valkey, Dragonfly and Garnet.
- **NATS**: request and reply, with JetStream Key-Value for recovery.
- **PostgreSQL** (`LISTEN`/`NOTIFY`), **SQL Server** (polling) and **MongoDB** (change streams): every response is
  stored until its waiter has taken it.

#### Transports: how jobs and responses travel

- **In-memory**, **Redis Streams**, **RabbitMQ**, **Kafka**, **NATS JetStream**, **Azure Service Bus**, **Amazon SQS**,
  **Google Pub/Sub**, **PostgreSQL**, **SQL Server** and **MongoDB**.
- A message is acknowledged once its handler has completed. Early ACK (`UseAckAfterEnqueue`) is there for work that may
  be lost.
- A failed message comes again after a pause, up to a number of attempts, and is then a dead letter.
- The hold on a message is renewed while its handler runs or its flow waits (for jobs on SQS once you turn it on). Where
  a broker limits that, the wait goes on under a fresh message in time.
- A stop takes nothing new, lets running handlers end within the host's budget, and hands waiting flows to other
  replicas.
- Queues, topics, streams and tables are created on request, or checked if they are yours.

#### Flow stores

- **PostgreSQL**, **SQL Server**, **MySQL and MariaDB**, **SQLite**, **Oracle**, **MongoDB**, **Azure Cosmos DB**,
  **DynamoDB**, relational databases through **EF Core**, and in-memory.
- All keep one contract: atomic start, checkpoints fenced by revision and lease, no "not found" that is not certain.
- A store of your own can implement the same contract (`IFlowStateStore`).

#### Operating it

- The host start refuses settings that cannot work, and names the cause and what to do. Risky ones are Warnings.
- Two health checks: `AddAsyncResponseRecoveryCheck()` for waits that nobody answers, and
  `AddAsyncResponseSubscriberCheck()` for a replica that receives nothing.
- Traces and metrics under `asyncresponse.*`, among them the counter `asyncresponse.transport.dead_lettered` and the
  gauge `asyncresponse.subscriber.connected`.
- Pages for operators: a [checklist before production](docs/before-production.md), [where dead letters are and how one
  goes back](docs/dead-letters.md), and [troubleshooting](docs/troubleshooting.md).

#### Security

- `AuthorizeCallbacks` limits what a message can call.
- Logs, traces and exceptions never quote a message body. Text from others stays on one line and is cut.
- Type names from messages are checked for their shape first, and load no assembly.
- Correlation ids and flow ids have one set of rules on every provider.
- Ready policies for PostgreSQL and SQL Server let a remote system answer without letting it run jobs.

#### Testing your application

- `AsyncResponse.Testing` runs the whole engine in the test's process on a virtual clock: days of waiting pass in
  milliseconds.
- `FlowTestHarness` answers awaited steps, skips timers, crashes a flow before or after a step, and restarts the host.

#### Packages

- .NET 8 and .NET 10, trimming, and Native AOT where the client library of your server supports it
  ([list](docs/aot.md#vendor-sdk-compatibility)).
- The versions that the servers need are in the [checklist](docs/before-production.md#server-versions).
- Each channel, transport and store runs the same contract tests on a real server, all 660 combinations of the three run
  a flow, and a crash suite kills processes at the bad moments.

### Upgrading from a build of `main`

One line for each change that can need something from you: in code, settings, rights, a rollout or your alerts.
*Refused* means that the host does not start, or that the first use fails, with an error that names the cause. † marks
what came with the [latest fixes](#latest-fixes).

#### Every application

- Keep all `AsyncResponse.*` packages on one version. A mixed set is refused.
- The client libraries have new minimum versions, among them MySqlConnector 3.0, a major release. Check your own pins.
- † Worker jobs run only once the whole application has started, on every transport. If a hosted service waits for a job
  in its `StartAsync`, set `AsyncResponseOptions.TakeJobsBeforeHostStarted = true`.
- Workers take nothing new once the host begins to stop. Queued jobs wait for another replica or the next start.
- `BackgroundDrainTimeout` is 20 s by default (was 30 s), the transports' `ShutdownTimeout` 5 s (was 15 s). The latter
  is gone from the SQL Server, Kafka, Redis and NATS transports: delete the setting.
- Early ACK on both subscribers of a transport is refused unless both stops fit into `HostShutdownTimeout`. Raise it
  together with `HostOptions.ShutdownTimeout`.
- Waits and intervals above 49.7 days, and expiries above ten years, are refused.
- Two `AuthorizeCallbacks` calls, or two authorizers, are refused: make them one.
- A named reply target that is also the worker or dead-letter destination is refused. † One that this host does not read
  is a Warning: pass what arrives there to `IAsyncResponseIngress.HandleResponseMessageAsync` yourself.
- † Correlation ids and flow ids with line or paragraph separators (U+2028, U+2029) or controls of the writing direction
  are refused, as are control characters, surrounding spaces, half surrogate pairs and more than 400 characters. Runs
  already stored under such an id go on.

#### Waits and recovery

- `ShouldResumeOnRecovery()` is now `OnRecovery()`: return `RecoveryAction.Resume` for `true` and `Fail` for `false`,
  and `KeepWaiting` for progress messages.
- Every payload that a flow awaits, or whose wait has recovery callbacks, has to override `OnRecovery()`, with the
  in-memory channel too.
- Methods of jobs and callbacks return `Task`, `ValueTask` or nothing at all. `async void`, iterators,
  `IAsyncEnumerable<T>` and overloads with the same number of parameters are refused.
- A value tuple as an argument or as a flow's input throws `ArgumentException`: use a record.
- An exception that your payload type throws while it is read arrives as `InvalidDataException`: catch that.
- With the in-memory channel a failure arrives as a plain `Exception`, as with the others: do not catch its type.
- A callback that fails makes the publish throw `RecoveryCallbackFailedException`. If you call `SetResponse` yourself,
  answer the remote system with a status that it retries.
- Callbacks for different ids run side by side, up to 16 in a process, and up to four times per delivery. If yours
  cannot, set `ResponseSubscriber.MaxConcurrency = 1`, and keep them idempotent in any case.
- A producer that writes the response envelope itself has to send `Success`, and with `true` a `Payload`.
- Redis, NATS: more than 64 waits with callbacks on one correlation id are refused. Raise
  `MaxRecoveryRegistrationsPerCorrelationId`, or use a database channel.
- † Bring a new payload type to every replica that reads the response queue before a flow awaits it. A replica without
  it hands the response back until it is a dead letter.
- A recovery store of your own: throw `RecoveryStateUnreadableException` where a registration cannot be read, return the
  same `RegistrationId` each time, and † implement `IRecoveryStateScanner`, or the watchdog has nothing to scan.

#### Durable flows

- `StateExpiry` is 14 days by default (was 7).
- A run may have 256 steps (`MaxRetainedSteps`). Split longer ones into child flows, or raise it.
- A flow id has at most 400 characters and 1,023 bytes, and none of `/ \ ? #`.
- † `StartAsync` refuses ids that begin with `sched:`. To make up for a missed occurrence use an id of your own.
- † `ResumeAsync` lifts a suspension; it ignored suspended runs. Use the new `SuspendAsync` instead of editing the row.
  A decorator of `IDurableFlows` has to forward it.
- An awaited step, a timer or a child flow inside an `until` predicate or a trigger is refused: make it a step of its
  own before you deploy.
- Let `DurableFlowInterruptedException` and `DurableFlowLeaseLostException` through where you catch exceptions for
  compensation or best effort. They are no failures of the step.
- † An exception that an `IDurableFlowExecutionObserver` throws ends the attempt, also when flow code catches it.
- † Give remote systems the flow id and the step's name as the idempotency key. The correlation id is a new one for each
  request.
- † A wait that is longer than the broker keeps or holds its message goes on in a fresh delivery. A limit that your code
  measures around it (`CancelAfter`) starts again then: use the step's `timeout`.
- Results and flow values keep their public fields too. A type with something large or secret in one now stores it.
- `StartAsync` publishes first. After a `DurableFlowNotDispatchedException` nothing is stored: start again with the same
  id. In a `TransactionScope` `GetStateAsync` returns `null` until a worker has the job.
- An input over `MaxInboundMessageChars` throws `WorkerJobTooLargeException`: pass a reference to it.
- † `MaxLeaseContentionWait` (1 hour) is also how long one delivery waits for a flow store that is down. If you have
  lowered it, look at it again.
- `LedgerSizeWarningBytes` at or above `MaxStateBytes` is refused. On DynamoDB it is 256 KiB by default.
- † `MaxStateBytes` above what the database takes is refused: 409,600 on DynamoDB, 2,097,152 on Cosmos DB, 16,777,216 on
  MongoDB.
- `GetStateAsync` throws where it finds no run on a server that takes no writes. Point status pages at the primary, or
  catch that.
- A flow store of your own: `LoadAsync` returns `null` only if that is certain, every call ends by itself, and a
  decorator forwards `LoadCurrentAsync` and `ObserveLeaseAsync`. † A `TimeoutException`, `SocketException`,
  `IOException` or transient `DbException` means that the store is down: the engine waits and repeats.

#### Security

- An authorizer of your own has to allow `IDurableFlowExecutor`. It may be asked twice for one message, once for each
  spelling of a name, and both answers have to be yes.
- `Allow<T>()` covers ordinary methods only. A message can never call a property accessor, a member of `object` or
  `Dispose`: give a job or callback that did a method of its own.

#### Channels

- **Redis:** replace all hosts in one go. Older builds cannot read the recovery registrations of this one.
- **NATS:** the user needs `$JS.API.STREAM.INFO.KV_{bucket}` and `$JS.API.STREAM.MSG.GET.KV_{bucket}`, or every
  registration times out. Take `allow_responses` away.
- **NATS:** if your hosts have inbox prefixes of their own, begin each with `_INBOX_`, or answers between them take
  seven seconds.
- **NATS:** `NatsOpts.Echo = false`, and a JetStream stream over the response subjects, are refused.
- **NATS:** if your `NatsConnection` has a serializer registry, stop all hosts of the previous version first: they
  acknowledge new messages without reading them. If it does not write strings as JSON, let the streams run empty before.
- **PostgreSQL:** `NotificationChannel` follows `SchemaName` outside `public`. For a rolling deploy set it to the old
  name, `asyncresponse_channel_notify`.
- **PostgreSQL:** the channel needs a direct or session-pooled connection. Behind a transaction-mode pooler it now says
  so and polls.
- † **PostgreSQL:** take `No Reset On Close=true` out of the connection string if you copied it from the documentation.
  On a shared pool it leaves one request's role or tenant to the next.
- † **PostgreSQL:** a data source from `NpgsqlSlimDataSourceBuilder` needs `EnableArrays()`.
- **PostgreSQL, SQL Server:** a schema that you manage needs the acknowledgement sequence. The error has the script.
- † **PostgreSQL, SQL Server** (all packages): hand-made changes that make statements fail are refused, such as a
  trigger for `INSERT` or `UPDATE` on the channel's message table, computed or generated columns, a deferrable primary
  key, or an index in another collation.
- **MongoDB:** needs version 4.4. Responses are read through a new index,
  `{MessageCollection}_correlation_created_id_idx`: with `AutoCreateIndexes = false` create it first, and drop the one
  without `_id` when no old host is left.
- **PostgreSQL, MongoDB:** `FullSweepInterval` is 5 s by default (it was every poll).

#### All transports

- `AckAfterReceive` is `AckAfterEnqueue`, and `UseAckAfterReceive()` is `UseAckAfterEnqueue()` (Service Bus, NATS,
  PostgreSQL).
- Early ACK on the worker subscriber is refused next to durable flows, unless you accept the loss with
  `AllowEarlyAckWorkerSubscriber = true`.
- † If you copied "Everything on PostgreSQL" or "Everything on SQL Server" from the README, take `UseAckAfterEnqueue`
  and `AllowEarlyAckWorkerSubscriber` out again. With them a process that dies loses every job it has accepted.
- Other jobs run while a flow waits. Hold no lock and no database connection across a wait, or set `MaxWaitingJobs = 0`.
- A response subscriber works on 16 responses at once (`MaxConcurrency`). Those of one wait keep their order.
- `OnBackgroundFailure` comes after the dead-letter copy, which is repeated through an outage. So it can come later.

#### In-memory transport

- † A failed job waits 2.5 s for its first retry (`RetryBaseDelay`, was 100 ms). Tests have to advance the clock that
  far.
- † `MaxWaitingJobs` is 4,096 by default (was 256).
- † Flows that wait are given up after half of `HostShutdownTimeout` (30 s). If your `HostOptions.ShutdownTimeout` is
  longer, set both.
- † An `AsyncLocal` that a job sets does not reach the jobs it enqueues. Use a context propagator, as for a broker.
- Jobs travel as JSON: what `[JsonIgnore]` hides, and what you change after the publish, does not arrive.
- Delayed jobs and jobs enqueued inside jobs have a limit of 4,096 each (`DelayedJobCapacity`, `InJobOverflowCapacity`).
  Past it a publish inside a job fails.

#### Redis Streams

- Needs Redis 6.2. The user also needs `EVALSHA`, `SCRIPT LOAD`, `XINFO`, `XLEN`, `XTRIM` and `XDEL`.
- `StreamMaxLength` refuses a publish instead of deleting jobs. Set it above your deepest backlog.
- Braces in `KeyPrefix` or `WorkerStream` have to form one hash tag.
- † Change `PendingMessageMinIdleTime` by no more than a factor of two in one rolling deploy.
- † The groups show a consumer `asyncresponse-given-back`. It holds what stopping replicas gave back: leave it alone.

#### RabbitMQ

- A failed message waits 5 s for its next attempt (`RedeliveryDelay`; `0` as before).
- † If you copied an example with a `DeadLetterExchange`, add `MaxDeliveryAttempts = 5` for both subscribers, on quorum
  queues. Without a limit nothing ever gets there.
- The user needs `write` on `amq.default` and `WorkerExchange`, besides `DeadLetterExchange`.
- `MaxConcurrency` above `PrefetchCount`, a broken `ConnectionString`, an empty host name and a
  `NetworkRecoveryInterval` of zero are refused. An `amqps://` string has to use a host name that the broker's
  certificate lists.
- † `ResponseSubscriber.PrefetchCount` is 64 by default (was 16).
- † `MaxWaitingJobs` (256) sets the pace: past it the subscriber takes in one more message that waits every second.
  Raise it for a batch with more flows than that. Raising `PrefetchCount` for them is no longer needed.
- A flow that runs for more than 22.5 minutes goes on under a copy of its message, which a host of an older build
  misjudges. Finish the rollout in that time, or call `ResumeAsync` for such flows afterwards.

#### Kafka

- Refused in `ConfigureConsumer` and `ConfigureProducer`: whatever skips or loses messages, such as another `GroupId`,
  an `AutoOffsetReset` other than `Earliest`, `EnableAutoCommit = false` or `Acks = None`. † So is every setting that
  the client library itself does not take.
- One topic for two roles, and a `MaxPollInterval` below `session.timeout.ms`, are refused.
- Five attempts take 9 to 18 seconds (`HandlerRetryBaseDelay` is 2.5 s, was 100 ms). Meanwhile the partition waits.
- `MaxDeliveryAttempts = 0` means one attempt under early ACK, not endless ones.
- A publish without an answer fails after 30 seconds (was five minutes). Set `MessageTimeoutMs` for another limit.
- The application needs the right to write to its response topic, and † to describe the configuration of the worker
  topic.
- † Set `WorkerTopicRetention` to the `retention.ms` of your worker topic if that is not 7 days.
- † `message.max.bytes` of the producer is 1,048,588 by default (was 1,000,000), `socket.timeout.ms` 10 seconds.

#### NATS JetStream

- An existing consumer is never changed. One with a `max_deliver` at or below `MaxDeliveryAttempts` consumes nothing
  until you fix it, and `max_ack_pending` (1,000) now limits the flows that wait on all hosts: raise it with
  `nats consumer edit`.
- Subjects or streams that meet, wildcards in a subject, and a `CorrelationIdHeader` that JetStream reserves are
  refused.
- One `tls://` URL in a list of servers demands TLS of all of them.
- A dead-letter stream from an older build refuses new entries when it is full. The Warning at the start says how to
  move it.
- † `MaxConcurrency`, `BatchSize` and `BackgroundWorkerCount` above 1,000,000 are refused.

#### Amazon SQS, Azure Service Bus, Google Pub/Sub

- **SQS:** † grant `sqs:GetQueueAttributes` and `sqs:ChangeMessageVisibility` on both queues.
- **SQS:** set `WorkerSubscriber.VisibilityTimeout` and `VisibilityRenewalInterval` where flows wait for answers.
- † **SQS:** `ReceiveWaitTime` is the longest wait of a receive. An empty one ends after one second in the first minute
  after a message, and after 20 seconds only when nothing has come for ten minutes. So a queue with a message now and
  then costs up to one request a second for each subscriber, and SQS charges for each.
- **SQS, Service Bus:** allow at least 3 receives where flows run (`maxReceiveCount`, `MaxDeliveryCount`). Each crash
  costs a waiting flow one.
- **SQS:** `AccessKey` without `SecretKey`, and an ARN as a queue name, are refused. `PublishRetryBaseDelay` is 500 ms
  (was 50 ms).
- **Service Bus:** a failed message waits 5 s (`RedeliveryDelay`). A `LockRenewalInterval` of 5 minutes or more is
  refused.
- **Pub/Sub:** † a failed message waits 5 s before its NACK (`RedeliveryDelay`; `0` as before). A publish without an
  answer fails after 30 seconds (`PublishTimeout`).

#### PostgreSQL, SQL Server and MongoDB transports

- **PostgreSQL:** the columns `payload_json` and `headers_json` become `text`, once and for good. That rewrites the
  table under a lock, and an older host does not start afterwards. Drop indexes and views of your own on them first.
- **PostgreSQL, SQL Server:** a new index, `{MessageTable}_ready_idx`. Create it before the rollout on a large table.
- † **PostgreSQL:** a database in the encoding `SQL_ASCII` is refused.
- † **SQL Server:** a trigger for `UPDATE` on the queue table is refused. Its jobs were never run.
- **SQL Server:** queue names with a leading or trailing space are refused.
- † **SQL Server:** the transport and the flow store have connection pools of their own. Count `Max Pool Size` for each,
  and twice for a while after an outage. `Min Pool Size` does nothing for them.
- † A dead letter keeps the id of its message. A script that matched the new id has to change. And an answer that is
  sent again under the same id does not get in while its dead letter is there: put that back, or delete it.
- † **PostgreSQL, SQL Server:** end long transactions, also those of reports and dumps. Beside one a job that was
  committed late, or whose host died, can wait up to a minute longer.

#### Flow stores

- A table, collection or container that the store cannot use is refused at the start, not at the first flow. Migrate in
  `IHostedLifecycleService.StartingAsync`, or register your service before `AddAsyncResponse()`.
- **MySQL:** a list of hosts, `UseAffectedRows=true`, † `autocommit = 0`, and † a `sql_mode` and connection string that
  disagree about backslashes are refused.
- **MySQL:** `flow_id` needs a unique key of its own and `utf8mb4_bin`. The error has the `ALTER TABLE`.
- **Oracle:** the user needs `SELECT` on the table, not only `READ`. Reserved words as a name, and columns or sessions
  that compare without regard to case, are refused.
- **SQLite:** `Data Source=:memory:`, and † a folder that does not exist, are refused.
- **MongoDB:** an index of yours on `expires_at_utc` that keeps the store from creating its TTL index is refused: drop
  it. With `AutoCreateIndexes = false` create the TTL index yourself.
- **Cosmos DB:** an account below Session consistency or with several write regions is refused (for tests:
  `AllowUnsafeAccountConfiguration`), as is a container without TTL or with another partition key.
- † **Cosmos DB** in gateway mode refuses the ids `.` and `..`, and `%` before two hexadecimal digits.
- **DynamoDB:** a table without TTL on `TimeToLiveAttributeName` is refused with `AutoCreateTable = false`.
- **EF Core:** SQL Server and MySQL need a binary collation for `flow_id` (`flowIdCollation`), and `state_json` may have
  no length limit.
- † **EF Core:** `flow_id` is a Unicode column. Add a migration if a convention of yours made it `varchar`.
- † **EF Core** on SQL Server and PostgreSQL inserts a ledger with a statement of its own, which `SaveChanges`
  interceptors do not see.

#### Logs, metrics and health checks

- † A failed attempt is a Warning where the last one is sure to be an Error. Else each is an Error, so without an
  attempt limit and on Google Pub/Sub ([all cases](docs/observability.md#logs)). The ingress line "Ingress worker job
  execution failed." is gone: alert on the transport's Error lines.
- † Log templates have changed where a line names a message, on RabbitMQ, NATS and the database transports. Look at
  alerts that match a whole template.
- `asyncresponse.recovery.*` has no value until the first scan of a process has succeeded. Look back over the gap of a
  deploy, and alert on `asyncresponse.recovery.scan_failed`.
- `asyncresponse.channel.sweep.duration` has the tag `channel`, and † buckets from 5 ms to 10 s.
- `asyncresponse.lost_subscriber.dispatches` has the tag `failed`.
- The receive span of the SQL Server transport is `asyncresponse.sqlserver.receive`.
- The recovery health check reports `scanInterval` and `scanIntervalSeconds` in place of `scanIntervalMinutes`.
- † The watchdog names the 20 oldest stale waits, and how many more there are.

#### Testing kit

- Two runs take turns at their waits, with one worker too. Set `MaxWaitingJobs = 0` on the transport for the old order.
- An armed crash that never comes fails the disposal of the `FlowTestHarness`.
- `SimulateRestartAsync` refuses while code of yours still runs. Let it end, or set
  `AbandonLingeringExecutionsOnRestart`.
- `DropAmbientContext` asks the callback authorizer before it restores the job's context.

#### Maintainers of this repository

- † Releases need the GitHub environment `nuget`, protected as "Releasing" in docs/operations.md says, with
  `NUGET_API_KEY` in it. An open serious code-scanning alert, or a dependency with a known serious vulnerability, stops
  them.

### Latest fixes

One line for each fix that a user of a build of `main` could notice, by package. What needs something from you is marked
† in the list above.

#### AsyncResponse.Core: durable flows

- A flow outlasts an outage of its flow store and goes on where it was.
- A finished step does not run again because the store was away for a moment.
- A flow that comes to an awaited step while the response channel is away waits for the channel.
- A flow that waits for longer than its broker keeps a message goes on under a fresh one in time.
- A flow whose wake-up the broker has dropped for its age gets a new one, or a Warning names the run.
- A waiting flow goes on after an outage of the channel and the flow store together, whichever is back first.
- An awaited step whose request had to wait for an outage has its whole timeout.
- Wake-ups of waiting flows, and delayed jobs of several hops, do not multiply when acknowledgements get lost.
- A flow does not go on under a wake-up that is gone when two workers held the same one at the end of an outage.
- A run that is suspended and resumed is not lost when the broker delivers its message again meanwhile.
- A trigger that fails although the answer is already here goes on with that answer.
- A trigger that failed while the store was away sends its request again.
- A step inside an `until` predicate and one inside the trigger of the same awaited step take turns.
- A step or report inside an `until` predicate does not cost the answer when the store is away.
- A run notices at once when its ledger is changed in the same process, and within minutes when that happens elsewhere.
- A parent does not fail when another run has the default id of its child.
- A run under the id of a scheduled occurrence does not keep that occurrence from running.
- A schedule names the occurrence that fell due while no replica was up, and those that a stop kept it from starting.
- A lease that took long to acquire is renewed in time.
- A refusal of the remote system is kept although somebody else has written the ledger.
- A host stop that flow code swallows does not give the delivery back while a step is still at work.
- A forged start job, or a count out of range, cannot switch off the limit for runs that lead nowhere.
- A ledger that the database refuses for its size ends the run as `Failed`.
- A Warning says when a step returns a derived type that a re-run will see as its declared type.
- A failed attempt is logged with the flow, the step and its number.
- The histogram `asyncresponse.flow_state.checkpoint.size` has buckets up to the limits it is read for.

#### AsyncResponse.Core: waits and recovery

- A late success that this replica cannot read goes back to the transport, and does not end the run as failed.
- A recovery callback can wait for another response, also for its own correlation id.
- `WaitAsync(trigger)` returns a response that has arrived although the trigger then failed.
- A callback that publishes to the correlation id it was called for is not called for that again.
- A `DllNotFoundException` or `MissingMethodException` from a callback's own code is repeated like any other failure.
- A failure callback that also takes the payload works with a struct as the payload type.
- A response over `MaxInboundMessageChars` is reported to its waiter, and ends a durable run as `Failed`.
- A job that answers with `SetException` is repeated when its response could not be delivered.
- The watchdog scans a recovery store of your own on every channel.
- A watchdog scan that failed is repeated after a minute.
- A scan writes one Warning about all the registrations that it cannot read.

#### AsyncResponse.Core: in-memory transport

- Any number of flows that wait for jobs of their own queue finish.
- A job that continues itself, and a flow that sleeps often, do not collect logging scopes and spans.
- A delayed job whose publisher had to wait for a place runs when it is due.
- A job enqueued with `ExecutionContext.SuppressFlow()` gets what the context propagators captured.
- A job that fails while the host stops lets the jobs behind it run.
- A trigger that returns after its attempt was given up does not let a second job run beside the next attempt.
- The log names the durable flow when a wake-up is lost or retried.
- The start warns when the in-memory transport meets a store that outlives the process, or the in-memory channel a
  broker.

#### All transports

- A subscriber whose connection attempts time out slowly becomes an Error in the log after three minutes, too.
- With more waiting flows than `MaxWaitingJobs` a subscriber slows down and does not stand still.
- A Warning says when a recovery callback waits where its delivery has no place to give away.
- A service name in a worker message cannot write a line break into the Debug log.
- The correlation id is found in a header, attribute or field in any case of letters.
- A job that throws `DurableFlowInterruptedException` while its host is not stopping counts as failed. On NATS and Redis
  its subscriber took no more jobs until the process was started again, and other transports gave the message back at once.

#### AsyncResponse.Channels.Redis

- Many waits on one correlation id in one process do not fail as overloaded together, nor wait for each other.
- The registration of a wait that ended while Redis was away is deleted once it is back.
- After an outage a publish that finds no waiter gives one up to 20 seconds to come back.
- The time of doubt after an outage also counts for a channel or a process that started during it.
- A wait that cannot be created because Redis is away fails after one client timeout.
- `NOREPLICAS`, `MISCONF` and redirects that the client could not follow are repeated like a lost connection.
- A key of another type under `{KeyPrefix}:recovery:` does not stop the watchdog's scan.
- A Warning says when the pub/sub connection is lost while waits are open.

#### AsyncResponse.Channels.NATS

- A lost response is redelivered while a wildcard subscription hears the response subjects, and the start warns about
  it.
- The next wait on a correlation id does not get a response that the wait before it has already taken.
- A wait that begins while NATS is away fails after 30 seconds at most, before anything is sent.
- The registration of a wait that ended during an outage is deleted once NATS is back.
- A publish whose connection is lost while the channel asks for the waiter is redelivered.
- After a reconnect a response without a waiter gives one up to 20 seconds to come back.
- With `PublishTimeoutOnDisconnected` a response published during an outage is tried again.
- The watchdog's scan of a large bucket does not hold up the application's NATS connection.
- Registering a wait takes one round trip to the bucket.
- The log says when the connection is lost, once a minute while it is away, and when it is back (the transport's, too,
  and while a start with `RetryOnInitialConnect` waits for the server).

#### AsyncResponse.Channels.PostgreSQL, SqlServer and MongoDB

- Responses of one wait stay in their order when the database cannot mark one as taken, or a backlog is not read yet.
- The registration of a wait that ended while the database was away is deleted once it is back.
- A second outage soon after the first leaves live waiters their whole time again before a callback runs.
- A database that stands still without failing a call counts as an outage.
- A progress message is not handed out twice when its publisher keeps messages longer than the waiter's host.
- One silent connection does not hold up all waiters when `DeliveryConfirmationTimeout` is long.
- An outage is one Warning a minute, and a line when it is over.
- **SQL Server**, and the others while their push is down: one query a poll asks for up to 1,000 open waits.
- **PostgreSQL:** publishers do not wait for each other's commits.
- **PostgreSQL:** a `LISTEN` behind a transaction-mode pooler is recognised as not working.
- A waiter in the publisher's own process that has older responses to read first keeps its response.
- What waits that end during an outage could not delete is one Error a minute, not two for each wait.
- **PostgreSQL:** no statement reads the whole table at the start of a burst after quiet hours, with `Max Auto Prepare` or
  without it.
- **PostgreSQL, SQL Server:** a statement that the server has rolled back is run again at once.
- **SQL Server:** a response of any size is read in a fraction of a second, and stays with its waiter.
- **SQL Server:** a host that stands still in its own start does not keep others from starting.
- **MongoDB:** the change stream works with any read concern in the connection string.
- **MongoDB:** a look at the registrations that fails because a connection was lost is made again.

#### AsyncResponse.Transports.Redis

- Early ACK: the dead-letter copy of a failed job outlasts a failover of up to 30 seconds.
- After an outage of something the jobs need, all of them run again as soon as they may, in turn with new ones.
- A stopping replica gives back what it has not started, and no attempt is used up.
- A subscriber starts although Redis has no free memory or its ACL forbids `XGROUP`, when the group is there.
- A job that goes on failing is a dead letter after about two minutes, also when many jobs have failed.
- A job that is dead-lettered without running again is named in the log.
- `RedisBackgroundFailureContext.Payload` has the job, for the case that no copy could be written.

#### AsyncResponse.Transports.RabbitMQ

- Flows and recovery callbacks that wait do not use up `PrefetchCount`, and may wait for messages behind them.
- A flow that only waits keeps all its attempts, whatever ends its process, its connection or its replica.
- With RabbitMQ 4 a flow in a retry cycle keeps count of its attempts when a copy takes the place of its message.
- A message that fails while its connection is lost waits for `RedeliveryDelay` like any other.
- A flow does not lose its last wake-up when a broker alarm ends just as its publish is held back, nor get two of them
  when the alarm begins just as its attempt fails.
- Early ACK: a stop copies and reports every job that it leaves behind, also with a silent broker.
- The end of a job is always an Error in the log, also when its last attempt ended with its process.
- The start warns about dead-letter settings that lead nowhere.

#### AsyncResponse.Transports.Kafka

- A flow whose code ends its process is dead-lettered after `MaxDeliveryAttempts` starts, two at least, unless it has
  come to a wait.
- Early ACK: a stop copies and reports every job that it leaves behind.
- A response or a broken message that is too large for a dead letter gets one without its payload.
- A publish outlives a broker that takes requests and does not answer.
- A size limit that could not be read once is read again.
- Messages that a topic has deleted before they were handled are named in the log, with partition and offsets.
- The log says when flows hold their partitions and jobs wait behind them.
- `FormerResponseConsumerGroups` keeps the responses that were put back before the group got its new name.
- What the client library logs goes to the application's log.

#### AsyncResponse.Transports.NATS

- A message with the header `Nats-Pin-Id` does not stop its subscriber.
- The server confirms each acknowledgement, and one that got lost is sent again.
- A dead-letter copy that NATS refuses is written without the part it refuses, and says so.
- A dead-letter stream that was deleted while hosts ran is created again.
- With `PublishTimeoutOnDisconnected` a job published during an outage is tried again.
- Early ACK: a stop reports every job, and the copy of a failed one does not hold up the jobs behind it.
- A fetch keeps to `max_batch` and `max_expires` of an existing consumer.
- An acknowledgement that is repeated settles nobody else's job when the stream was created anew meanwhile.
- Warnings name a stream that deletes by age or number, a consumer that gives up, and a missing dead-letter stream.

#### AsyncResponse.Transports.SQS, AzureServiceBus and GooglePubSub

- A finished job does not run again because of a short outage.
- **SQS, Service Bus:** a stop waits for the receive under way, a second as a rule, and gives back what it brings.
- **SQS:** a message that comes just after a host has stopped does not go to the long poll that the host left behind.
- **SQS, Service Bus:** a worker with `MaxConcurrency` above 1 receives as many jobs in one call as it has free places.
- **SQS:** the visibility of a response is renewed until it is settled, also without a setting.
- **SQS:** the start warns when a queue has no redrive policy, or a `maxReceiveCount` below 3.
- **SQS:** `CreateQueues` gives dead-letter queues 14 days of retention.
- **Service Bus:** a failed message that a stop gives back is available to the next replica at once. In rare cases it stayed
  locked until its lock had lapsed, and had one attempt less.
- **Service Bus:** a Warning names a worker queue whose messages live for less than an hour.
- **Pub/Sub:** a running job is not started a second time because Pub/Sub was away for a few seconds.
- **Pub/Sub:** responses with the same correlation id keep their order within a replica.
- **Pub/Sub:** a response that is delivered again while it is worked on is not handled twice.
- **Pub/Sub:** an application may use only one of the two subscriptions.
- **Pub/Sub:** the log says when no pull works, and when waiting flows have used up `MaxOutstandingMessages`.

#### AsyncResponse.Transports.PostgreSQL, SqlServer and MongoDB

- A message that is too large does not stop its queue: it is acknowledged unread, and its waiter fails at once.
- Rows and documents that cannot be read, or have no attempts left, go to the dead letters unread.
- After an outage the renewals of all jobs in hand do not take every connection at once.
- The log says when a subscriber has really started, and names the message and its correlation id.
- After a failover that leaves many dead connections behind, waiting flows and running jobs keep their leases.
- **PostgreSQL, SQL Server:** a long transaction in the same database hardly slows down the claims, and an idle
  subscriber costs next to nothing beside one.
- **PostgreSQL, SQL Server:** a claim that takes longer than its time limit, because the index is missing, gets twice
  the time next.
- **PostgreSQL, SQL Server:** under early ACK a response that is too large holds up neither the claims nor the stop.
- **PostgreSQL, SQL Server:** a claim on a connection that has died without a word ends by itself.
- **PostgreSQL, SQL Server:** hosts that claim at the same moment under a strict isolation level go on without a pause.
- **PostgreSQL:** a publish does not wait for the commits of all others because of its `NOTIFY`, and one whose `NOTIFY`
  alone fails has succeeded.
- **PostgreSQL:** a dead letter with a NUL character in its reason or headers can be put back with the documented
  statement.
- **PostgreSQL:** a job published in your transaction takes its place in the queue by the time of the publish.
- **PostgreSQL:** with `Max Auto Prepare` claims do not read the whole table after an idle time.
- **PostgreSQL:** a role that may create in its schema can create the queue table.
- **SQL Server:** jobs run again within seconds after an outage.
- **SQL Server:** large messages are read as a stream.
- **SQL Server:** hosts whose table is complete start without waiting for a lock.
- **MongoDB:** a dead letter that does not fit into a document is written without its payload.
- **MongoDB:** new jobs wake the subscribers with any read concern in the connection string.
- **SQL Server:** with `DeadLetterRetention` set, a lock on a page of the queue table no longer holds up a publish for up
  to 30 seconds once a minute.

#### AsyncResponse.DurableFlows.*

- **PostgreSQL, SQL Server:** a connection that is closed at its start, or lost, costs no load and no lease.
- **PostgreSQL:** a role that may create tables in its schema is enough for the first start.
- **PostgreSQL:** a run is found by its key at the start of a burst after quiet hours, too, with `Max Auto Prepare` or
  without it.
- **PostgreSQL**, also with EF Core: a raised `default_transaction_isolation` does not cost flows their steps.
- **SQL Server:** the store is back as soon as the server is. A login that the server refuses is tried less and less
  often.
- **SQL Server:** a new run does not wait for somebody's open edit of another one.
- **SQL Server**, also with EF Core and in the channel: one locked page does not keep all expired rows in the table.
- **MySQL**, also with EF Core: the clean-up does not lock live runs, and a locked one does not stop it.
- **MySQL:** a Galera node that has left its cluster is given up at its first refusal.
- **MongoDB:** a replica set without a majority counts as an outage, so flows wait for it.
- **SQLite:** a folder that does not exist fails the start.
- **Oracle:** a change refused with ORA-08177 is repeated, and a synonym without rights is reported as that.
- **Cosmos DB:** new containers index nothing, and the warning about large ledgers judges the document that is sent.
- **EF Core:** after a failover on PostgreSQL the pool of an `NpgsqlDataSource` is emptied, for each tenant on its own.
- **EF Core:** an ordinary start does not write Errors with a duplicate key into the log.
- **PostgreSQL, MongoDB, Cosmos DB:** a Warning names a connection string that a registered client makes useless.

#### AsyncResponse.Testing

- `PublishAsync`, `PublishExceptionAsync` and `ReplyAsync` call a failing recovery callback again, like the ingress.
- A simulated restart leaves a waiting run behind that the test drives itself.
- A timer's callback runs in the execution context of its creator, as with the system clock.
- `DropAmbientContext` covers runs that the test drives itself.
- `AdvanceAsync(TimeSpan, Func<bool> busy)` waits for code that the harness does not see.

#### This repository

- An integration job that runs out of time after a flake ends as failed, and is run again.
- The benchmark dashboard shows the allocations of the micro-benchmarks.
