# Before production

[← Back to the documentation index](README.md)

A checklist: one rule a line, with the option or the server setting it is about, and a link to the reasons.
Go through [every deployment](#every-deployment), then through the lines of what you have chosen:

| Choice | |
|---|---|
| Channel | [in-memory](#in-memory), [Redis](#redis), [NATS](#nats), [PostgreSQL](#postgresql), [SQL Server](#sql-server), [MongoDB](#mongodb) |
| Transport | [in-memory](#in-memory), [Redis Streams](#redis), [RabbitMQ](#rabbitmq), [Azure Service Bus](#azure-service-bus), [Google Pub/Sub](#google-pubsub), [Amazon SQS](#amazon-sqs), [Kafka](#kafka), [NATS JetStream](#nats), [PostgreSQL](#postgresql), [SQL Server](#sql-server), [MongoDB](#mongodb) |
| Flow store | [every store](#every-flow-store), [in-memory](#in-memory), [PostgreSQL](#postgresql), [SQL Server](#sql-server), [MySQL and MariaDB](#mysql-and-mariadb), [Oracle](#oracle), [SQLite](#sqlite), [MongoDB](#mongodb), [Azure Cosmos DB](#azure-cosmos-db), [DynamoDB](#dynamodb), [EF Core](#entity-framework-core) |

To start from a registration that runs, copy one from [production setup](../README.md#production-setup) or
[provider examples](provider-examples.md).

## Every deployment

- **Give each application and environment names of its own**: prefixes, queues, exchanges, consumer groups,
  schemas, flow tables. Two that share one take each other's jobs, responses and runs.
  [Which names](security.md#secure-your-store-and-transport-first)
- **Keep the default ACK mode**, `AckAfterHandlerCompletes`. With `UseAckAfterEnqueue` a process that dies takes
  every job with it that it has accepted and not finished. [ACK modes](transport-semantics.md#identical-everywhere)
- **Write jobs, steps, triggers and recovery callbacks so that a second run does no harm.** Give a remote system
  the flow id and the step's name as the idempotency key: the correlation id is a new one for each request.
  [The rules](durable-flows.md#the-rules-there-are-only-three)
- **Set a time-out for every wait** (`WithTimeout`, the `timeout` of a step). Without one it lasts for
  `DefaultTimeout`, else for `RecoveryStateExpiry`: 7 days on the durable channels.
  [Channel options](configuration.md#every-channel)
- **Set a time limit for every outside call of a job or step.** A worker runs one job at a time
  (`WorkerSubscriber.MaxConcurrency`), so one that hangs holds up the queue.
  [How jobs run](transport-semantics.md#identical-everywhere)
- **Let the process end by itself.** The grace period of the orchestrator has to be longer than
  `HostOptions.ShutdownTimeout` plus `DisposalDrainTimeout`, 30 s each, and a few seconds. Kubernetes allows 30 s:
  set `terminationGracePeriodSeconds: 70`. [Best practices](operations.md#best-practices)
- **Repeat a `HostOptions.ShutdownTimeout` of your own in `HostShutdownTimeout`** of the transport. The start
  checks the stop against it. [Stop budget](transport-semantics.md#identical-everywhere)
- **Alert on dead letters**, by the counter `asyncresponse.transport.dead_lettered` and the size of the queue: each
  is a run, a wait or a job that stands still. Read [how one goes back](dead-letters.md) before the first one comes,
  and [what else to alert on](observability.md#instruments).
- **Map both health checks**: `AddAsyncResponseRecoveryCheck()` for readiness, which shows waits that nobody answers,
  and `AddAsyncResponseSubscriberCheck()` for liveness, which shows a replica that receives nothing.
  [Health checks](observability.md#health-checks)
- **Run the watchdog in one host for each durable store** (`Watchdog.Enabled`), or in all of identical replicas:
  then each of them scans and warns. [Engine options](configuration.md#engine-options-asyncresponseoptions)
- **Use TLS and a login of its own for every connection.** On NATS only a `tls://` URL insists on it.
  [What you must do](security.md#secure-your-store-and-transport-first)
- **Check who calls an endpoint of yours that feeds `IAsyncResponseIngress`**, and never let anybody outside reach
  `HandleWorkerMessageAsync`: it runs the method that the message names.
  [What you must do](security.md#secure-your-store-and-transport-first)
- **Say what a message may call**, with `AuthorizeCallbacks`. Whoever can write to the worker queue or to the
  recovery store can otherwise call every registered service.
  [Allowlist](security.md#callback-authorization-opt-in-allowlist)
- **Bring a new flow class, job service or payload type to every replica before anything uses it.** A replica that
  does not have it fails the job, or hands the response back, until that is a dead letter.
  [Best practices](operations.md#best-practices)
- **Do not wait for a job in the `StartAsync` of a hosted service**: workers take their first job once the
  application has started. `TakeJobsBeforeHostStarted` changes that.
  [Engine options](configuration.md#engine-options-asyncresponseoptions)
- **Allow for the flows that wait at the same time**, also while another replica is down. `MaxWaitingJobs` (256) is
  the number for one replica, and past it jobs run more slowly. Kafka and Google Pub/Sub have limits of their own.
  [Waiting flows](transport-semantics.md#identical-everywhere)
- **Keep the clocks of all hosts in step** (NTP). Some flow stores judge leases by the worker's clock.
  [Clock authority](durable-flow-state-stores.md#choose-a-store)
- **Read the Warnings of the first start.** The library names risky settings there.
- **Look at the [versions of your servers](#server-versions).**

## Every flow store

- **`StateExpiry` (14 days) above the longest time without a checkpoint.** A run whose ledger has expired is lost.
  [Expiry](durable-flow-state-stores.md#expiry-and-cleanup)
- **Point the store at the server that takes writes**, never at a read replica or a proxy that spreads reads.
  [Transactions and replicas](durable-flow-state-stores.md#transactions-and-replicas)
- **Keep results small, and large data elsewhere.** Every checkpoint writes the whole ledger; a Warning names a
  flow whose ledger passes `LedgerSizeWarningBytes`. [Ledger size](durable-flows.md#ledger-size-and-cost)
- **Create the table with your migrations** (`AutoCreateSchema = false` and its siblings) and give the application
  data rights only. [Schema ownership](durable-flow-state-stores.md#schema-ownership-and-fail-fast-behavior)

## In-memory

- **Channel: one process only.** With a second replica, or during a rolling deploy, a response that the other
  process receives is lost. [Channels](../README.md#pick-your-channel-transport-and-flow-store)
- **Transport: only for work that may be lost.** Jobs end with the process, the wake-ups of running flows too. With
  a flow store that outlives the process such a run stands still until `ResumeAsync(flowId)`.
  [In-memory transport](transport-semantics.md#in-memory)
- **Flow store: for tests, and where no run has to outlive the process.**

## Redis

- **Set `maxmemory-policy noeviction`.** Under another policy a full Redis deletes registrations, and whole streams
  with their jobs. Do not share the instance with a cache. [Redis servers](configuration.md#redis-compatible-servers)
- **Run replicas and AOF** (`appendfsync everysec`). A write is acknowledged before it is on a replica or on disk.
  [Durability](transport-semantics.md#redis)
- **Channel: add `sharedSubscriptionConnection=true`** to the connection string of processes that wait. One that
  goes on sending commands then notices a dead connection after about 21 s instead of 65.
  [Pub/sub connection](configuration.md#redis-pubsub-connection)
- **Channel: let nobody else subscribe to a response channel by its name.** Such a client passes for the waiter; one
  that listens by pattern does not. [Who counts](recovery.md#recovery-state-durability)
- **Channel: `client-output-buffer-limit pubsub` above what may arrive for one process at once.** Past it Redis
  closes the connection and the answers on their way are lost. [Durability](recovery.md#recovery-state-durability)
- **Transport: `StreamMaxLength` (100,000) above the deepest backlog.** A full stream refuses publishes. Plan memory
  for twice that number. [Capacity](transport-semantics.md#redis)
- **Transport: whoever answers trims the response stream by age** (`XADD … MINID ~`). `MAXLEN` deletes responses that
  nobody has read. [Response stream](transport-semantics.md#redis)
- **Transport: change `PendingMessageMinIdleTime` by a factor of two at most in one rolling deploy**, or long
  jobs run twice. [Why](transport-semantics.md#redis)
- **Cluster: a hash tag in the transport's `KeyPrefix` (`{orders}`), none in the channel's.**
  [Prefixes](configuration.md#redis-cluster)

## NATS

- **`NatsOpts`: set `LoggerFactory`, or the client logs nothing, and `IgnoreAuthErrorAbort = true`**, or two refused
  logins in a row end the connection for good. [Example](provider-examples.md#nats-channel)
- **Create the streams and the bucket with three replicas on a cluster** (`StreamReplicas`,
  `RecoveryBucketReplicas`), before the first start: existing ones are never changed.
  [Channel](configuration.md#nats-channel) and [transport](configuration.md#nats-options) options
- **Grant the user exactly the listed subjects**, its inbox among them.
  [NATS permissions](configuration.md#nats-permissions)
- **Channel: let nothing else listen on `{SubjectPrefix}.response.>`**, neither a stream nor `nats sub ">"`. While
  something does, a response whose waiter is gone is not recovered.
  [Who listens](recovery.md#recovery-state-durability)
- **Channel: `PingInterval` of 60 s or less** in processes that wait, to notice a dead connection in time.
  [Keep-alive](configuration.md#nats-keep-alive)
- **Channel: `RecoveryStateExpiry` above the longest wait, before the first start.** It becomes the age limit of the
  bucket. [Durability](recovery.md#recovery-state-durability)
- **Transport: no `max_age` and no `max_msgs_per_subject` on the worker stream**, or an age above the longest backlog.
  JetStream removes jobs by them, and nobody is told. [NATS](transport-semantics.md#nats)
- **Transport: `StreamMaxMessages` (100,000) above the deepest backlog.** A full stream refuses publishes.
  [Capacity](transport-semantics.md#nats)

## RabbitMQ

- **Use quorum queues**: set the default queue type of the virtual host to `quorum` before the first start. A queue
  keeps its type, and a classic one counts two attempts at most.
  [Attempts](troubleshooting.md#rabbitmq-startup-warns-about-maxdeliveryattempts-or-a-poison-message-loops-forever)
- **`MaxDeliveryAttempts = 5` or more on both subscribers.** The default, 0, means no limit.
  [Unlimited by default](transport-semantics.md#rabbitmq)
- **Set `DeadLetterExchange` and `DeadLetterQueue`.** Without both, what is given up is dropped.
  [RabbitMQ](transport-semantics.md#rabbitmq)
- **Set `ParkQueue` only for a retry cycle of your own.** It tells the transport that there is one.
  [Retry cycle](transport-semantics.md#rabbitmq)
- **An exchange, a routing key and a queue of its own for each role.** Queue names alone do not keep two deployments
  apart. [RabbitMQ](transport-semantics.md#rabbitmq)
- **`BrokerConsumerTimeout` equal to the `consumer_timeout` of the broker** (30 minutes).
  [Consumer timeout](transport-semantics.md#rabbitmq)
- **Give the user `write` on `amq.default`, `WorkerExchange` and `DeadLetterExchange`.** Copies of messages go there.
  [Permissions](transport-semantics.md#rabbitmq)
- **Keep `WorkerSubscriber.PrefetchCount` (16) small where jobs take minutes**: they wait for their turn on one replica
  while another may be idle. On the response subscriber (64) set it above the longest burst of messages for one wait.
  [How to size it](transport-semantics.md#rabbitmq)

## Azure Service Bus

- **`DefaultMessageTimeToLive` of the queues above the longest backlog, and dead-lettering on expiry on.** Otherwise a
  job that has waited too long is gone without a trace. [Service Bus](transport-semantics.md#azure-service-bus)
- **`MaxDeliveryCount` of the queue (10) above `MaxDeliveryAttempts` (5), and never below 3.** Each process that dies
  costs a waiting flow one delivery. [Counting](transport-semantics.md#azure-service-bus)
- **Leave `LockRenewalInterval` on and `PrefetchCount` at 0.** Prefetched messages are locked and never renewed.
  [Lock renewal](transport-semantics.md#azure-service-bus)
- **Log in with an identity**: register your own `ServiceBusClient`. It needs the roles *Azure Service Bus Data Sender*
  and *Data Receiver*. [Example](provider-examples.md#azure-service-bus-transport)

## Google Pub/Sub

- **Give each subscription a `DeadLetterPolicy` and a `RetryPolicy`**: five attempts or more, and a minimum backoff of
  10 s. Without the first a failing job never ends, without the second five attempts last about 20 s.
  [Pub/Sub](transport-semantics.md#google-pubsub)
- **Give the dead-letter topic a subscription, and the Pub/Sub service account the right to publish to the topic**
  and to acknowledge on the source subscription. Otherwise nothing is kept there.
  [Dead letters](dead-letters.md#google-pubsub)
- **Message retention of the subscriptions above the longest backlog, and never under a day.** It is 7 days by default
  and 31 at most. [Pub/Sub](transport-semantics.md#google-pubsub)
- **`MaxOutstandingMessages` (1,000) well above the number of flows that wait at the same time on one replica.** Each
  holds a place, and two when it waits for longer than `MaxTotalAckExtension`.
  [Pub/Sub](transport-semantics.md#google-pubsub)
- **`MaxTotalAckExtension` (60 minutes) above the longest job.** Past it another replica gets the same message.
  [Pub/Sub](transport-semantics.md#google-pubsub)

## Amazon SQS

- **Use a standard queue for the workers.** On a FIFO queue all flows share one message group and run one after the
  other. [FIFO](transport-semantics.md#sqs)
- **Give both queues a redrive policy with a `maxReceiveCount` of 5, never below 3.** A new queue has none and repeats
  a failing job until it expires. [Receives](transport-semantics.md#sqs)
- **Keep dead letters for 14 days**, the longest SQS allows. The default is 4, and on a standard queue they count from
  the first send. [Dead letters](dead-letters.md#amazon-sqs)
- **`WorkerSubscriber.VisibilityTimeout` of 5 minutes with a `VisibilityRenewalInterval` of 1 minute.** Without them
  another replica gets a job that is still running. Set `RedeliveryDelay` as well, or a failed job waits for the
  whole time. [Renewal](transport-semantics.md#sqs)

## Kafka

- **Name `WorkerConsumerGroup` and `ResponseConsumerGroup` before the first start.** A group with a new name runs every
  plain job again that the topic holds. [Changing it](transport-semantics.md#kafka)
- **`retention.ms` of the worker topic above the longest backlog and the longest time without a running replica, and the
  same value in `WorkerTopicRetention`.** Kafka deletes a record at its age, read or not. A flow that waits for longer
  goes on under a fresh message in time, but only if the option says when that is.
  [Kafka](transport-semantics.md#kafka)
- **`retention.bytes` of the worker topic off (`-1`, the default).** It deletes the oldest records of a partition, which
  a waiting flow holds up. [Kafka](transport-semantics.md#kafka)
- **`offsets.retention.minutes` of the brokers above the longest time without a running replica** (7 days by default).
  After that the group starts from the beginning of the topic. [Kafka](transport-semantics.md#kafka)
- **More partitions (`TopicNumPartitions`) than flows wait at the same time**: a waiting flow stops its partition. For
  timers set `MaxInProcessParkDuration` to a minute. [Waiting flows](transport-semantics.md#kafka)
- **No step may wait for a job of the same deployment.** The job may be behind the flow in its own partition.
  [Waiting flows](transport-semantics.md#kafka)
- **Three replicas for each topic** (`TopicReplicationFactor`, by default what the brokers say).
  [Kafka options](configuration.md#kafka-options)
- **Give the application the right to write to the response topic too.** A response that the channel cannot take yet
  goes back to the end of its partition. [Refused responses](transport-semantics.md#kafka)

## PostgreSQL

- **Do not set `No Reset On Close=true`** on a data source that your application uses too: what one request sets for
  its session then stays for the next. [Connection string](postgresql.md#configuration-checklist)
- **Transport: end long transactions** (`idle_in_transaction_session_timeout`), also of reports and dumps.
  While one is open, a job that was committed late, or whose host died, can wait up to a minute longer.
  [Long transactions](postgresql-and-sqlserver.md#long-transactions)
- **Size `Maximum Pool Size` for all instances together**, below `max_connections` of the server.
  [Connection string](postgresql.md#configuration-checklist)
- **Channel: connect directly or through a session-mode pool.** Behind a transaction-mode pooler no notification
  arrives. [LISTEN](postgresql.md#operational-notes)
- **Channel: `DeliveryConfirmationTimeout` (5 s) above the longest time an `Until` predicate takes**, or the recovery
  callback gets the response. [Confirmation](postgresql-and-sqlserver.md#how-long-a-publisher-waits)
- **Transport: set `DeadLetterRetention`** unless somebody clears the dead letters. They are kept for ever.
  [Retention](postgresql-and-sqlserver.md#clean-up)
- **Transport: whoever may answer may also run jobs**, unless a policy keeps the two apart.
  [Ready policy](postgresql.md#rights-of-a-remote-responder)
- **Transport: `NotifyOnPublish = false` where many jobs are published inside your own transactions.** Commits with
  a `NOTIFY` go one after the other, a few hundred a second on network storage.
  [Measured](postgresql.md#transport-architecture)

## SQL Server

- **Count the connection pools.** Channel, transport and flow store have their own beside your application's, each with your
  `Max Pool Size`, and a second one each after an outage. [Connection string](sqlserver.md#configuration-checklist)
- **Put no trigger for `UPDATE` on the queue table, and none for `INSERT` or `UPDATE` on the channel's message table.**
  The first use refuses them. Other triggers are fine. [What is checked](sqlserver.md#schema-creation)
- **Transport: end long transactions**, also of reports, where the database keeps row versions (Azure SQL
  does). While one is open, a job that was committed late, or whose host died, can wait up to a minute
  longer. [Long transactions](postgresql-and-sqlserver.md#long-transactions)
- **Channel: allow for its polling**, some four queries a second for each host with up to 1,000 open waits.
  [What open waits cost](sqlserver.md#operational-notes)
- **Channel: `DeliveryConfirmationTimeout` (5 s) above the longest time an `Until` predicate takes**, or the recovery
  callback gets the response. [Confirmation](postgresql-and-sqlserver.md#how-long-a-publisher-waits)
- **Transport: set `DeadLetterRetention`** unless somebody clears the dead letters. They are kept for ever.
  [Retention](postgresql-and-sqlserver.md#clean-up)
- **Transport: whoever may answer may also run jobs**, unless a policy keeps the two apart.
  [Ready policy](sqlserver.md#rights-of-a-remote-responder)

## MongoDB

- **Run a replica set with a majority that survives the loss of one member**, and no arbiter in it. Without a majority
  every write of flows and of recovery fails. [Write concerns](transport-semantics.md#postgresql-sql-server-mongodb)
- **Channel and transport: a replica set also carries the change streams.** On a standalone server both poll.
  [MongoDB channel](configuration.md#mongodb-channel)
- **Create the indexes yourself where `AutoCreateIndexes = false`.** Without them collections grow for ever
  and claims read the whole queue. [Channel](configuration.md#mongodb-channel-indexes),
  [transport](transport-semantics.md#postgresql-sql-server-mongodb)
- **Channel: `DeliveryConfirmationTimeout` (5 s) above the longest time an `Until` predicate takes**, or the recovery
  callback gets the response. [Confirmation](postgresql-and-sqlserver.md#how-long-a-publisher-waits)
- **Transport: set `DeadLetterRetention`** unless somebody clears the dead letters. They are kept for ever.
  [Transport options](configuration.md#database-transport-options)
- **Transport: give nobody access to the queue collection who may not run jobs.** MongoDB cannot tell jobs and
  responses apart. [Why](security.md#secure-your-store-and-transport-first)
- **Flow store: not on Amazon DocumentDB.** It lacks operators that the store needs.
  [MongoDB store](durable-flow-state-stores.md#mongodb)

## MySQL and MariaDB

- **Name one host**: the writer, or an address that moves with it. A list is refused at the start.
  [Writer](durable-flow-state-stores.md#transactions-and-replicas)
- **`max_allowed_packet` above the largest ledger.** Restart the application after a change.
  [Ledger size](durable-flow-state-stores.md#mysql-or-mariadb)
- **Leave `UseAffectedRows` out of the connection string.** The start refuses it.
  [MySQL](durable-flow-state-stores.md#mysql-or-mariadb)
- **Group replication: `group_replication_consistency = BEFORE_ON_PRIMARY_FAILOVER`**, the default only from 8.4 on.
  **Galera: one node for the store, or `wsrep_sync_wait = 7`.** Otherwise a read can miss a run that is there.
  [Writer](durable-flow-state-stores.md#transactions-and-replicas)
- **Leave `autocommit` on.** The start refuses a server without it, because nothing would be kept.
  [MySQL](durable-flow-state-stores.md#mysql-or-mariadb)

## Oracle

- **Give the store a connection string of its own**, one on which nobody runs `ALTER SESSION`.
  [Oracle](durable-flow-state-stores.md#oracle)
- **Set other limits before the first connection** (`OracleConfiguration.CommandTimeout`, 30 s for the store). The limits
  of the store follow from it. [Limits](durable-flow-state-stores.md#oracle)
- **Connect to the service of the primary**, not to that of a standby.
  [Writer](durable-flow-state-stores.md#transactions-and-replicas)

## SQLite

- **One host, one local file.** Its folder has to exist, and `:memory:` is refused.
  [SQLite](durable-flow-state-stores.md#sqlite)
- **Take a transport that outlives the process as well.** With the in-memory one, runs in flight stand still after a
  restart until `ResumeAsync(flowId)`. [SQLite](durable-flow-state-stores.md#sqlite)
- **Run `PRAGMA journal_mode=WAL` once** where you create the file yourself.
  [SQLite](durable-flow-state-stores.md#sqlite)

## Azure Cosmos DB

- **Session or Strong consistency, and one write region.** The store refuses any other account.
  [Account requirements](durable-flow-state-stores.md#account-requirements)
- **Give the container enough throughput** (`Throughput`, or autoscale) and watch its `429` rate: every checkpoint and
  every lease write is charged for the whole ledger. [Throttling](durable-flow-state-stores.md#throttling)
- **Turn on TTL for a container you create** (`DefaultTimeToLive = -1`), with the partition key of `PartitionKeyPath`.
  [Cosmos DB](durable-flow-state-stores.md#azure-cosmos-db)
- **An Entra identity needs `readMetadata` as well.** [Rights](durable-flow-state-stores.md#rights)

## DynamoDB

- **Run all workers against the table in one Region.** Two Regions of a global table can both win the same lease.
  [DynamoDB](durable-flow-state-stores.md#dynamodb)
- **Allow for the cost of waiting.** A flow that waits writes its lease every 20 s (`ExecutionLeaseRenewInterval`),
  and each write is charged for the whole ledger. [Cost](durable-flow-state-stores.md#cost)
- **Set retries and time limits on a client of your own** (`MaxErrorRetry`, `Timeout`, `ConnectTimeout`).
  [Retries](durable-flow-state-stores.md#retries)
- **Turn on TTL for a table you create**, on the attribute `TimeToLiveAttributeName` names. The start refuses one
  without. [DynamoDB](durable-flow-state-stores.md#dynamodb)

## Entity Framework Core

- **Pass `flowIdCollation`** to `ConfigureAsyncResponseDurableFlows`, the constant for your database. The default of SQL
  Server and MySQL takes `a` and `A` for one run. [EF Core](durable-flow-state-stores.md#entity-framework-core)
- **Keep `state_json` unlimited.** A convention for the length of strings reaches this column too.
  [EF Core](durable-flow-state-stores.md#entity-framework-core)
- **Keep the clocks of all workers in step**: this store judges leases by their time.
  [Clock authority](durable-flow-state-stores.md#choose-a-store)
- **Prefer the package of your database** on SQL Server with triggers or large ledgers, and on Oracle.
  [Why](durable-flow-state-stores.md#entity-framework-core)

## Server versions

"Needs at least" is what the code and its client library ask for. Only the versions under "Tested with" have been tried.

| Server | Needs at least | Tested with |
|---|---|---|
| Redis | 6.2 | 8.6; a part of the tests also with 6.2 and with Valkey 8 |
| PostgreSQL | 12 | 16 |
| SQL Server | 2017 | 2022 |
| MongoDB | 4.4 (flow store 4.4.2) | 7 |
| MySQL | 5.7.9 | 8.4 |
| MariaDB | 10.2.2 | 11, once a week |
| Oracle Database | 19c | Free 23 |
| RabbitMQ | 3.13 | 3.13; 4 once a week |
| Kafka | 2.4 | 4.2 |
| nats-server | 2.10 | 2.15 |
