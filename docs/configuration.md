# Configuration

[← Back to README](../README.md)

`AddAsyncResponse()` registers the engine but **selects no channel, transport, or durable-flow store**.
Chain exactly one of each. An app that starts without one of the three fails at once and says what to add.

| | Choose one |
|---|---|
| Channel | `.WithInMemoryChannel()`, `.WithRedisChannel()`, `.WithNatsChannel()`, `.WithPostgreSqlChannel(...)`, `.WithSqlServerChannel(...)`, `.WithMongoDbChannel(...)` |
| Transport | `.WithInMemoryTransport()`, `.WithRedisTransport(...)`, `.WithRabbitMqTransport(...)`, `.WithKafkaTransport(...)`, `.WithNatsTransport(...)`, `.WithAzureServiceBusTransport(...)`, `.WithSqsTransport(...)`, `.WithGooglePubSubTransport(...)`, `.WithPostgreSqlTransport(...)`, `.WithSqlServerTransport(...)`, `.WithMongoDbTransport(...)` |
| Flow store | `.WithInMemoryDurableFlows()`, a `.With*DurableFlows(...)` of a provider package, or `.WithDurableFlows<TStore>()` |

This page lists the options: what each does, its default, and what goes wrong with a bad value. How things
work is on the page that a row links to; registrations to copy are in
[provider-examples.md](provider-examples.md). Two groups have pages of their own: the options of a
[schedule](timers-and-scheduling.md#cron-scheduled-flows) and those of the [test harness](testing.md).

**On this page**

- [Engine options](#engine-options-asyncresponseoptions)
- [Durable flows and their stores](#durable-flow-state-store-package-options)
- [Channel options](#channel-options): [every channel](#every-channel) · [database channels](#database-channels) ·
  [MongoDB](#mongodb-channel) · [Redis](#redis-channel) · [NATS](#nats-channel) ·
  [NATS permissions](#nats-permissions)
- [Transport options](#transport-options): [in-memory](#in-memory-transport) ·
  [every broker and database transport](#every-broker-and-database-transport) ·
  [Azure Service Bus](#azure-service-bus-options) · [Google Pub/Sub](#google-pubsub-options) ·
  [Amazon SQS](#amazon-sqs-options) · [Kafka](#kafka-options) · [NATS](#nats-options) ·
  [RabbitMQ](#rabbitmq-options) · [Redis](#redis-options) ·
  [PostgreSQL, SQL Server, MongoDB](#database-transport-options)
- [Redis-compatible servers](#redis-compatible-servers)

```csharp
builder.Services.AddAsyncResponse(options =>
{
    options.Watchdog.Interval = TimeSpan.FromHours(6);
    options.Watchdog.StaleAfter = TimeSpan.FromHours(24);
    options.Watchdog.StartupDelay = TimeSpan.FromMinutes(5);
    // options.Watchdog.Enabled = false;                   // e.g. all but one host per Redis
})
.WithRedisChannel(options =>
{
    options.KeyPrefix = "myapp";                            // isolate apps/environments
    options.RecoveryStateExpiry = TimeSpan.FromDays(7);     // how long recovery survives
    options.DefaultTimeout = TimeSpan.FromHours(12);        // default per-waiter timeout
})
.WithInMemoryTransport()                                    // or .WithAzureServiceBusTransport(...) / .WithRabbitMqTransport(...)
.WithInMemoryDurableFlows(options =>
{
    options.StateExpiry = TimeSpan.FromDays(14);             // idle TTL, refreshed at checkpoints
    options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1);
    options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(20);
});
```

## Engine options (`AsyncResponseOptions`)

Set them in the callback of `AddAsyncResponse(options => …)`. The values in the example above are the defaults of the
watchdog: they show which knobs exist, not that they need changing.

| Option | Default | What it does |
|---|---|---|
| `Watchdog.Enabled` | `true` | Runs the [recovery watchdog](recovery.md#the-recovery-watchdog--health-check) in this host. Several hosts on one store each scan and warn: disable it in all but one, or leave it on in identical replicas. |
| `Watchdog.Interval` | 6 hours | Time between two scans. One that fails is repeated after a minute, then after 2, 4, 8 … minutes, up to this. |
| `Watchdog.StaleAfter` | 24 hours | Age at which a registration without a live waiter is reported as stale. Must be positive. |
| `Watchdog.MaxScanEntries` | 100 000 | Most entries that one scan keeps in memory. Of a larger store only a part is checked, and the health check is `Degraded` ([details](recovery.md#the-recovery-watchdog--health-check)). |
| `Watchdog.ProbeConcurrency` | 8 | Liveness probes of a scan that run at once, at least 1. Each is a round trip to the channel, one per entry. |
| `Watchdog.StartupDelay` | 5 minutes | Time from the start of the host to the first scan. |
| `Watchdog.IntervalJitter` | 10% of `Interval` | Random extra time before each scan, the first one included, so that replicas deployed together do not scan in step. At most `Interval`; `TimeSpan.Zero` makes the scans exactly periodic. |
| `MaxInboundMessageChars` | 8 Mi | Largest inbound message that is processed, in UTF-16 code units; a larger one is dropped, and its waiter fails. Keep it the same on every replica, because `EnqueueWorkerAsync` and `StartAsync` refuse a larger job by their own value ([details](transport-semantics.md#identical-everywhere)). |
| `TakeJobsBeforeHostStarted` | `false` | With `true` the worker subscribers take jobs while the application is still starting. Set it only when a hosted service of yours waits for a job in its `StartAsync`: otherwise a deploy that fails to start [costs each job it has taken an attempt](transport-semantics.md#identical-everywhere). |

`.AuthorizeCallbacks(...)` and the registration of a type resolver are chained off `AddAsyncResponse()` as well: see
[security.md](security.md).

## Durable-flow state store package options

Every `.With*DurableFlows(...)` takes the options of the flow engine and those of its store in one callback.
Set everything there: a second registration for the same store, to "adjust" a setting, is refused at
startup, because the engine would use the last one only.

### Common durable-flow options

| Option | Default | What it does |
|---|---|---|
| `StateExpiry` | 14 days | How long a ledger is kept after its last checkpoint: a limit on the gap between two checkpoints, not on the run. A run whose ledger has expired is lost ([how to size it](durable-flows.md#storage-where-flow-state-lives)). |
| `DefaultStepTimeout` | `null` (the channel's) | Timeout of an `AwaitStepAsync` that names none. |
| `ExecutionLeaseDuration` | 1 minute | How long an execution owns its run without a renewal, and so how soon after a crash another replica goes on. Safe to change between [deployments](durable-flow-state-stores.md#lease-contention-and-deployments-that-change-the-lease-duration). |
| `ExecutionLeaseRenewInterval` | 20 seconds | How often the lease is renewed; must be shorter than `ExecutionLeaseDuration`. The less time lies between the two, the sooner [a renewal that fails](durable-flow-state-stores.md#when-a-renewal-fails) costs the run its lease. |
| `MaxLeaseContentionWait` | 1 hour | Longest time one delivery waits for a lease that another worker holds, or for a flow store that is down; then it goes back to the transport and costs an attempt. Raise it if you issue [longer leases](durable-flow-state-stores.md#lease-contention-and-deployments-that-change-the-lease-duration). |
| `ProgressPersistenceInterval` | 1 second | How long after any write of the ledger a progress report does not write it again; the next checkpoint stores the latest one. Zero writes every report, and with it [the whole ledger](durable-flows.md#observing-runs). |
| `MaxRetainedSteps` | 256 (`null`: no limit) | Most steps that one run may have; one more fails the run before its side effects. Split long histories into [child flows](durable-flows.md#ledger-size-and-cost) instead of raising it. |
| `LedgerSizeWarningBytes` | 512 KiB, on DynamoDB 256 KiB (`null`: none) | Size from which a Warning names the flow, and again at each doubling. A value of yours has to lie below `MaxStateBytes`, or the host does not start ([details](durable-flows.md#ledger-size-and-cost)). |
| `MaxStateBytes` | DynamoDB 350 000, Cosmos DB 1 900 000, MongoDB 15 000 000, else `null` | Largest ledger that a provider's store writes. A larger one fails the checkpoint, and each redelivery runs the step again, so [keep results small](durable-flows.md#ledger-size-and-cost). |
| `TimerInProcessThreshold` | 10 seconds | Timers up to this wait in process, longer ones [suspend the run](timers-and-scheduling.md#how-a-sleeping-flow-costs-nothing) where the transport can delay a message; zero always suspends. It is also the longest timer allowed inside a trigger. |
| `MaxInProcessParkDuration` | `null` (from the transport) | Longest time a timer holds one delivery before it goes on under a fresh one; at most 49.7 days. Set it where the broker limits a delivery in a way [the library cannot read](timers-and-scheduling.md#timers-that-wait-in-process), or a sleeping flow holds up others (Kafka). |
| `AllowEarlyAckWorkerSubscriber` | `false` | Accepts early ACK on the worker subscriber beside durable flows; without it the host does not start. A crash can then leave a run `Running` until somebody calls `ResumeAsync(flowId)` ([why](transport-semantics.md#identical-everywhere)). |
| `MaxFlowIdLength`, `MaxFlowIdBytes` (constants) | 400, 1023 | Longest flow id, in characters and in UTF-8 bytes. Every id is checked when it is created, those of children and schedules too ([all rules](durable-flows.md#child-flows)). |

For example, together with a cron schedule, which is registered on the same builder:

```csharp
.WithPostgreSqlDurableFlows(options =>
{
    options.StateExpiry = TimeSpan.FromDays(14);             // common engine option
    options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1); // common engine option
    options.ConnectionString = connectionString;              // PostgreSQL store option
    options.SchemaName = "public";
})
// Cron-scheduled flows are registered on the same builder: five-field cron (validated here),
// optional time zone, and a deterministic input factory (it must produce the same value on
// every replica for the same occurrence).
.WithScheduledFlow<NightlyReportFlow, ReportInput>(
    "nightly-report", "0 6 * * *",
    occurrence => new ReportInput(occurrence),
    schedule => schedule.TimeZone = TimeZoneInfo.FindSystemTimeZoneById("Europe/Berlin"));
```

### Provider-specific options

| Option | Stores | Default | What it does |
|---|---|---|---|
| `ConnectionString` | all but DynamoDB and EF Core | SQLite: `Data Source=asyncresponse-flow-state.db` | The database of the ledgers. A client that you have registered (`NpgsqlDataSource`, `IMongoDatabase` or `IMongoClient`, `CosmosClient`) goes before it, with a Warning when both are there. |
| `DatabaseName` | MongoDB, Cosmos DB | — | Database of the ledgers. |
| `SchemaName` | PostgreSQL, SQL Server | `public`, `dbo` | Schema of the table. |
| `TableName`, `CollectionName`, `ContainerName` | each its own | `asyncresponse_flow_state`; Oracle `ASYNCRESPONSE_FLOW_STATE`; DynamoDB `AsyncResponseFlowState` | Where the ledgers are. |
| `AutoCreateSchema`, `AutoCreateIndexes`, `AutoCreateContainer`, `AutoCreateTable` | each its own | `true` | Creates what is missing. With `false` your migrations own it, and a table that does not fit [fails the start](durable-flow-state-stores.md#schema-ownership-and-fail-fast-behavior). |
| `PruneInterval`, `PruneBudget` | SQL stores, EF Core | 5 minutes, 2 seconds | How often a process deletes expired rows, and for how long at a time. The flow start that comes at that moment [waits for it](durable-flow-state-stores.md#expiry-and-cleanup). |
| `UseOwnershipLedger` | MongoDB | `true` | [Claims the collection](#mongodb-ownership-ledger), so that another component on it fails at its start. |
| `PartitionKeyPath`, `Throughput` | Cosmos DB | `/flowId`, `null` | Partition key of the container, and the throughput of one that the store creates. |
| `AllowUnsafeAccountConfiguration` | Cosmos DB | `false` | Accepts an account whose [consistency or write regions](durable-flow-state-stores.md#account-requirements) do not protect a run. For the emulator and tests only. |
| `EnableTimeToLive`, `TimeToLiveAttributeName` | DynamoDB | `true`, `expires_at` | Lets DynamoDB delete expired ledgers by this attribute. Without it they stay for ever. |

DynamoDB uses the `IAmazonDynamoDB` that is registered, or the SDK's default client. EF Core uses your own
context: `.WithEFCoreDurableFlows<TContext>()`, the mapping
`modelBuilder.ConfigureAsyncResponseDurableFlows(...)`, and your migrations. Examples, client lifetimes and
what each store needs are in [durable-flow-state-stores.md](durable-flow-state-stores.md).

## Channel options

Options are set in the channel's registration callback, for example `.WithRedisChannel(options => …)`.
[provider-examples.md](provider-examples.md#channel-examples) has a complete registration for each channel.

### Every channel

| Option | Default | What it does |
|---|---|---|
| `RecoveryStateExpiry` | 7 days; in-memory 30 minutes | How long the registration of a wait is kept, so how late an answer can still reach its callback. Set it [above your longest flow](recovery.md#recovery-state-durability). |
| `DefaultTimeout` | `RecoveryStateExpiry` | Longest wait where the code calls no `WithTimeout`. Every timeout has to be positive and at most 49.7 days, checked before anything is registered. |
| `DisposalDrainTimeout` | 30 seconds | How long the end of a wait lets a delivery under way finish, such as a running `Until` predicate. Past it the wait ends as [indeterminate](recovery.md#a-wait-that-ends-during-a-delivery), because nobody knows whether the response was taken. |
| `IncludeRemoteStackTrace` | `true` | Sends the stack trace along with a failure (`Exception.Data["RemoteStackTrace"]`). Turn it off where the other side [should not see your code](security.md#remote-stack-trace-policy). |
| `MaxRemoteStackTraceLength` | 16 384 | Most characters of a stack trace that are sent and accepted. Not negative. |
| `AsyncResponseChannelOptions.MaxCorrelationIdLength` (constant) | 400 | Longest correlation id, in UTF-16 code units. [Which ids are refused](security.md#explicit-correlation-id). |

### Database channels

PostgreSQL uses the `NpgsqlDataSource` that is registered. How these channels work is on
[PostgreSQL and SQL Server](postgresql-and-sqlserver.md#the-channel).

| Option | Channels | Default | What it does |
|---|---|---|---|
| `ConnectionString` | SQL Server | required | Has to name an existing database: the package creates schema and tables only. |
| `ConnectionString`, `DatabaseName` | MongoDB | — | Used when neither `IMongoDatabase` nor `IMongoClient` is registered. For a replica set of one node add `directConnection=true`. |
| `SchemaName` | PostgreSQL, SQL Server | `public`, `dbo` | Schema of the channel's tables. |
| `RecoveryStateTable`, `RecoveryStateCollection` | all three | `asyncresponse_recovery_state` | [Registrations for recovery](postgresql-and-sqlserver.md#recovery-state), one for each wait. |
| `MessageTable`, `MessageCollection` | all three | `asyncresponse_channel_messages` | The responses, for as long as `MessageRetention` says. |
| `SubscriberTable`, `SubscriberCollection` | all three | `asyncresponse_channel_subscribers` | The open waits. A publisher looks here whether anybody waits. |
| `NotificationChannel` | PostgreSQL | `asyncresponse_channel_notify`, outside `public` with `_{SchemaName}` behind it | Name for `LISTEN`/`NOTIFY`, the same on all hosts of a schema. It belongs to the database, and [no right protects it](postgresql.md#operational-notes). |
| `AutoCreateSchema` | PostgreSQL, SQL Server | `true` | Creates schema, tables and indexes at the first use. With `false` [your migrations own them](postgresql-and-sqlserver.md#a-schema-that-you-manage), and a table that does not fit is refused. |
| `AutoCreateIndexes` | MongoDB | `true` | Creates the indexes at the first use. With `false` [create them yourself](#mongodb-channel-indexes): a missing one is only a Warning, but costs speed or room. |
| `UseOwnershipLedger` | MongoDB | `true` | [Claims the channel's collections](#mongodb-ownership-ledger), so that another component on one of them fails at its start. |
| `UseChangeStreams` | MongoDB | `true` | Wakes waiters with a change stream, which needs a replica set (one node is enough). Without it the channel [polls](#mongodb-channel). |
| `MessageRetention` | all three | 1 hour | How long a response stays stored, for a waiter that has missed its wake-up or is cut off from the database. What nobody has taken by then is lost. |
| `PruneInterval` | PostgreSQL, SQL Server | 30 seconds | Shortest time between two [clean-ups](postgresql-and-sqlserver.md#clean-up) of a process. Zero cleans up with every operation. |
| `PublishMaxAttempts`, `PublishRetryBaseDelay`, `PublishRetryMaxDelay` | all three | 3, 50 ms, 1 s | How often storing a response is tried, and the pauses between. `1` repeats nothing. |
| `DeliveryConfirmationTimeout` | all three | 5 seconds | How long a publisher waits for a live waiter before the recovery callback gets the response. Set it [above the longest time an `Until` predicate takes](postgresql-and-sqlserver.md#how-long-a-publisher-waits). |
| `DeliveryConfirmationPollInterval` | all three | 50 ms | How often the publisher looks meanwhile whether a waiter elsewhere has taken the response. |
| `ListenerPollInterval` | PostgreSQL, MongoDB | 250 ms | How often the channel looks by itself, without a wake-up. Above half of `DeliveryConfirmationTimeout` the start warns, because [without a push](postgresql.md#operational-notes) responses would come too late. |
| `FullSweepInterval` | all three | 5 seconds; SQL Server `null` | How often [all open waits](postgresql-and-sqlserver.md#looking-for-responses) are looked at, as a safety net behind the push. `null` does it at every poll, which SQL Server needs: there the poll is the delivery. |
| `ActivePollInterval`, `IdlePollInterval` | SQL Server | 250 ms, 2 seconds | How often the channel polls while somebody waits, and while nobody does. The first decides [how late a response from another process comes](sqlserver.md#operational-notes). |
| `PendingMessageBatchSize` | all three | 64 | Messages in [one page](postgresql-and-sqlserver.md#looking-for-responses). |
| `HistoryReconciliationInterval` | all three | 5 seconds | Pause between two passes over all that a correlation id has kept, which find [responses that were committed late](postgresql-and-sqlserver.md#looking-for-responses). |
| `SubscriberHeartbeatInterval`, `SubscriberHeartbeatTimeout` | all three | 10 seconds, 30 seconds | How often an open wait is renewed, and how long it counts without that. With little time between the two a short hiccup makes [live waiters look gone](postgresql-and-sqlserver.md#heartbeats). |

### MongoDB channel

The channel works as [the page on the relational databases](postgresql-and-sqlserver.md#the-channel)
describes. What MongoDB has of its own:

- It needs MongoDB **4.4** or later.
- **The change stream** wakes the waiters. Each one that is opened brings a look at all waits at once. One
  that has not answered for 10 s (an idle one answers every second) is taken for dead and opened again.
  Until it is, all waits are looked at every `min(FullSweepInterval, DeliveryConfirmationTimeout / 4)`, 1.25
  s on defaults.
- **Without change streams** (`UseChangeStreams = false`, or a standalone server) that happens every
  `ListenerPollInterval`.
- **The common query** of a look is not used when it finds more than 10,000 new documents: each wait is
  asked for by itself then.
- **After a failover** the driver finds the new primary by itself, so the channel empties no pool. It reads
  from the primary only, and [the look for registrations](recovery.md#recovery-state-durability) is
  confirmed by a majority.
- **Expired documents** are removed by MongoDB itself, through TTL indexes. Only the primary has to
  acknowledge a heartbeat.
- **On a sharded cluster the clock is that of the router**, `mongos`, that a command goes through. So keep
  the routers' clocks in step: a response stamped by a router that is behind the waiter's by more than a
  second, plus the time the answer took, counts as older than its wait, and the waiter does not get it.
- **An equivalent index** under another name is accepted, but not a hidden one. A collection of the channel
  with a default collation that folds case or accents is a Warning.

<a id="mongodb-channel-indexes"></a>**Indexes of the MongoDB channel.** The channel creates these six on
first use. With `AutoCreateIndexes = false` create them yourself, under any name (collections shown for
the defaults):

```js
db.asyncresponse_recovery_state.createIndex({ expires_at: 1 }, { expireAfterSeconds: 0 })
db.asyncresponse_recovery_state.createIndex({ correlation_id: 1, registered_at: 1 })
db.asyncresponse_channel_messages.createIndex({ expires_at: 1 }, { expireAfterSeconds: 0 })
db.asyncresponse_channel_messages.createIndex({ correlation_id: 1, created_at: 1, _id: 1 })
db.asyncresponse_channel_subscribers.createIndex({ expires_at: 1 }, { expireAfterSeconds: 0 })
db.asyncresponse_channel_subscribers.createIndex({ correlation_id: 1 })
```

The three on `expires_at` let MongoDB remove what has expired; without them the collections grow without
bound. The one on `created_at` and `_id` has the order in which responses are read. Without `created_at`
in it, every poll for a waiter reads all that its correlation id has kept. Without `_id`, each page of a
long history reads and sorts everything that comes after it. An index without `_id`,
`{MessageCollection}_correlation_created_idx`, comes from an earlier build: drop it once no host runs that.

### Redis channel

| Option | Default | What it does |
|---|---|---|
| `KeyPrefix` | `asyncresponse` | Keeps applications and environments on one Redis apart. It is part of what is stored, so changing it strands open waits; on a cluster give it [no hash tag](#redis-cluster). |
| `MaxRecoveryRegistrationsPerCorrelationId` | 64 | Most waits with recovery callbacks that one correlation id may have, at least 1; one more fails before its trigger runs. Each new one [rewrites all the others](recovery.md#shared-correlation-recovery), so raise it knowingly. |

<a id="redis-pubsub-connection"></a>**The pub/sub connection.** StackExchange.Redis gives pub/sub a
connection of its own, which carries nothing else. When it dies silently (a frozen host, a dropped NAT
entry), the client needs about 65 seconds to notice and re-subscribe the waiters. Add
`sharedSubscriptionConnection=true` to the connection string of processes that hold waiters, and pub/sub
shares the command connection, where unanswered commands give the failure away: a process that sent commands
all along had its waiters back after 21 seconds (one that also runs the Redis Streams transport on the same
multiplexer is such a process; an idle one still needs about 65). Both figures are measured with
StackExchange.Redis 3.6.0 and its default timeouts. The setting also rules out an outage of the pub/sub
connection alone, which leaves waiters [on a replica](recovery.md#recovery-state-durability) when it lasts
longer than a reconnect takes. What it costs: it needs RESP3 (the client's default, on Redis 6 or later; on
RESP2 it changes nothing), and Redis then applies its pub/sub output limits
(`client-output-buffer-limit pubsub`, by default 32 MB at once or 8 MB for 60 seconds) to command replies on
that connection as well, so a reply above them closes it for both.

### NATS channel

| Option | Default | What it does |
|---|---|---|
| `SubjectPrefix` | `asyncresponse` | Responses go to `{prefix}.response.{cid}`; a prefix with dots is fine, an empty part is refused. Nothing but the channel's waiters may [listen there](recovery.md#recovery-state-durability): a stream on these subjects keeps the host from starting. |
| `RecoveryBucket` | `asyncresponse-recovery` | Key-value bucket for the registrations. Give every application on one NATS system [one of its own](recovery.md#recovery-state-durability), or each can take the other's registrations. |
| `RecoveryBucketReplicas` | 1 | Replicas that the bucket is created with, 1 to 5; an existing one keeps its own. On a cluster use 3, or a lost node takes the registrations along. |
| `DeliveryConfirmationTimeout` | 5 seconds | How long a publish waits for a waiter to acknowledge the response. After that the response counts as **delivered**, the opposite of the database channels ([what silence means](recovery.md#recovery-state-durability)). |
| `PresenceProbeTimeout` | 2 seconds | How long a ping waits for a waiter's answer. A waiter that is silent for longer counts as [unknown, not as gone](recovery.md#recovery-state-durability). |
| `MaxRecoveryRegistrationsPerCorrelationId` | 64 | As on [Redis](#redis-channel). |

`NatsOpts.Echo` has to stay `true`, its default: without it a process does not hear the responses that it
publishes itself, so the host does not start.

### NATS keep-alive

A connection whose server vanished without closing it (a lost host, a cut network
path) looks open until NATS.Net's own pings go unanswered: one every `NatsOpts.PingInterval`
(2 minutes by default), and two may be outstanding, so four to six minutes in all. A server that comes
back at the same address within that time is noticed at the next ping, up to 2 minutes later. Until
then an idle process that holds waiters receives nothing, and it can re-subscribe after the
[90 seconds](recovery.md#recovery-state-durability) a reconnected publisher allows it. Set
`PingInterval` to 60 seconds or less in processes that hold waiters.

### NATS permissions

The NATS channel's user needs to publish and subscribe on
`{SubjectPrefix}.response.>` (responses, presence pings); publish and subscribe on the
connection's inbox prefix (`_INBOX.>` by default — replies to its own requests, and the
acknowledgement a waiter sends to the publisher's inbox); publish on `$KV.{RecoveryBucket}.>`
(registration writes); and the JetStream API
(`$JS.API.…`) for the bucket's stream `KV_{RecoveryBucket}`: stream info, stream create (unless
the bucket is provisioned out of band), message get (`$JS.API.STREAM.MSG.GET.KV_{RecoveryBucket}` —
every registration read goes to the stream leader; Direct Get is not used), stream purge
(delete-marker maintenance), and the ephemeral consumer create/delete behind the watchdog's key
listing. That listing also needs publish on `$JS.FC.KV_{RecoveryBucket}.>`: the server paces a long
one and waits there for the client's answers, so without it the watchdog's scan of a large bucket
stalls. `$JS.API.STREAM.LIST` lets the host check at its start that no stream captures the response
subjects; without it the start takes 5 seconds longer, and a warning says that this was not checked.

The publisher of a response names the subject its acknowledgement goes to, and a waiter publishes there
with the application's own rights; an empty message is a complete request to JetStream (`STREAM.PURGE`,
`STREAM.DELETE`). So a waiter acknowledges only to an inbox: a subject whose first part begins with
`_INBOX`, or one below its own connection's `NatsOpts.InboxPrefix`. Anything else gets no answer and one
warning per process, and a publisher that hears nothing waits out `DeliveryConfirmationTimeout`. Where the
hosts use inbox prefixes of their own, name them all `_INBOX_…`; a host with any other prefix logs a warning
at its start. Do not grant `allow_responses` in place of the inbox: it lets the user publish wherever a
sender points it.

The NATS transport's user needs to publish on the worker subject, on the dead-letter subject and on the
acknowledgements (`$JS.ACK.{stream}.{consumer}.>`), to subscribe on the inbox prefix, and to publish on
these JetStream API subjects of its streams (`$JS.API.` in front of each):

| Subject | For |
|---|---|
| `STREAM.INFO.{stream}`, `STREAM.CREATE.{stream}` | checking the worker, response and dead-letter streams and creating missing ones (`CreateStreams`). With `CreateStreams = false` only the first is used, for warnings |
| `CONSUMER.INFO.{stream}.{consumer}`, `CONSUMER.MSG.NEXT.{stream}.{consumer}` | using the durable consumers |
| `CONSUMER.CREATE.{stream}.{consumer}.{subject}` | creating a missing consumer, filtered to its subject. Without the last part when the consumer serves named reply targets as well, whose subjects its stream captures |
| `STREAM.MSG.GET.{stream}` | reading back the body of a message whose headers NATS.Net cannot parse. Without it such a message is dead-lettered without its body |

nats-server answers a request or subscription it does not permit with an error on the connection that the
failing call never sees. NATS.Net logs it at Error through `NatsOpts.LoggerFactory` (silent unless you set
it) and raises `INatsConnection.ServerError`. What a missing permission does:

- *publish on the response subjects:* every response fails at once with `The NATS user may not publish to
  '…'`, and the transport delivers it again.
- *subscribe on the response subjects:* no wait is created, so no trigger runs: `The NATS user may not
  subscribe to '…'`. When a server takes the permission away later, a wait without callbacks fails with that
  error. One with callbacks goes on, and so does a flow's step: its response is recovered, and an Error in
  the log says that this process no longer hears it. The server's limit of subscriptions for one connection
  (`max_subscriptions`, none by default) has the same effect for a new wait. Each wait in the process needs a
  subscription, and so does each fetch of the transport, which takes nothing while it gets none. So set the
  limit above `WorkerSubscriber.MaxWaitingJobs` plus all other waits of the process plus three.
- *publish on the inbox prefix:* the waiters' acknowledgements are lost. Every response counts as delivered
  only after `DeliveryConfirmationTimeout` and up to 2 more seconds, with the warning that nobody
  acknowledged it.
- *subscribe on the inbox prefix:* no request of this connection is ever answered. What this host publishes
  reaches a live waiter, but nobody can tell: the publish throws `RecoveryStateUnconfirmedException`, and the
  transport delivers the response again. Everything below fails. An Error names the inbox that the server
  refused, and the host warns at its start. Often the user was granted an inbox of its own; then set
  `NatsOpts.InboxPrefix` to it.
- *`$JS.API.STREAM.INFO.KV_{RecoveryBucket}`* (needed even when the bucket exists and `STREAM.CREATE` is
  granted): the bucket lookup times out and **every waiter registration fails**.
- *publish on `$KV.{RecoveryBucket}.>`:* no registration can be written, so every wait fails after some
  seconds with `No response received from the server`, before anything is triggered.
- *`$JS.API.STREAM.MSG.GET.KV_{RecoveryBucket}`:* every registration read times out. Waits still start,
  because the first registration of a correlation id is written without a read. But none is removed when its
  wait ends, which an Error reports once a minute, and a lost response is retried until it dead-letters.
- *`$JS.API.STREAM.PURGE.KV_{RecoveryBucket}`:* the watchdog warns on every scan and delete markers stay
  until the bucket's max age.
- *the transport's acknowledgements (`$JS.ACK.…`):* every job is delivered and run again after its ack
  wait, and is dead-lettered in the end. A warning for each names the subject.
- *anything else the transport needs:* its subscriber logs a warning at every attempt and consumes nothing
  until the permission is there.

NATS.Net reads the headers of all messages on the connection's one read loop, and a header name that is
repeated many times costs it time that grows with the square of their number: 390 KB of such header lines stop
everything else on the connection for some 30 seconds. So where you do not trust the systems that answer, keep
`max_payload` as small as your payloads allow; a quarter of the size is a sixteenth of the time.

A message larger than the server's `max_payload` (1 MiB
by default) cannot travel over the channel: it is reported as unprocessable at once (the ingress
fails the waiter or runs its failure callback instead of retrying), so size responses — or
`max_payload` — accordingly. The same ceiling applies to a correlation id's recovery registrations,
which share one KV value: `MaxRecoveryRegistrationsPerCorrelationId` (64 by default) keeps that
value well under it for registrations of up to about 16 KB each.

## Transport options

Options are set in the transport's registration callback. How each transport treats messages, attempts, dead
letters and a stop is in [transport semantics](transport-semantics.md); a complete registration for each is
in [provider-examples.md](provider-examples.md#transport-examples).

### In-memory transport

| Option | Default | What it does |
|---|---|---|
| `QueueCapacity` | 1 024 | Jobs that the queue holds. A publisher outside a job [waits while it is full](transport-semantics.md#in-memory). |
| `WorkerCount` | 1 | Jobs that run at once. Raise it only when jobs may run beside each other. |
| `MaxWaitingJobs` | 4 096 | Durable flows that may wait without keeping a worker; past it the workers [slow down](transport-semantics.md#in-memory). With `0` every waiting flow keeps its worker. |
| `InJobOverflowCapacity` | 4 096 | Jobs that running jobs may enqueue beyond a full queue. Past it such a publish [throws](transport-semantics.md#in-memory), and the job that made it is tried again. |
| `DelayedJobCapacity` | 4 096 | Delayed jobs held at once, the wake-ups of sleeping flows included. Set it above the number of flows that sleep, or one more [fails to](transport-semantics.md#in-memory). |
| `MaxDeliveryAttempts` | 5 | Tries of a job before it is dropped; there is no dead-letter queue. `0` tries for ever. |
| `RetryBaseDelay`, `RetryMaxDelay` | 2.5 seconds, 5 seconds | Pauses between the tries, each twice as long as the last. At the defaults a job outlasts an outage of 17.5 seconds. |
| `HostShutdownTimeout` | 30 seconds | Mirror of `HostOptions.ShutdownTimeout`: set both to the same value. After half of it the stop [gives up flows that only wait](transport-semantics.md#in-memory); `null` waits for as long as the host does. |

### Every broker and database transport

`WorkerSubscriber.` and `ResponseSubscriber.` stand in front of the options that each of the two subscribers
has for itself.

| Option | Transports | Default | What it does |
|---|---|---|---|
| `….UseAckAfterEnqueue(…)` | all | off | Early ACK (`AckMode`): a message is acknowledged before its handler runs, by as many workers (`BackgroundWorkerCount`) and from a queue as long (`BackgroundQueueCapacity`) as you say. A crash [loses such messages](transport-semantics.md#identical-everywhere). |
| `….BackgroundDrainTimeout` | all | 20 seconds | How long a stop waits for work that was acknowledged early; what is left then is [dead-lettered or reported](transport-semantics.md#identical-everywhere). RabbitMQ and Google Pub/Sub also wait this long at most for running handlers. |
| `….OnBackgroundFailure` | all | — | Is called when a message fails that was acknowledged already. On Azure Service Bus, SQS and Google Pub/Sub [this report holds the only copy](transport-semantics.md#what-onbackgroundfailure-receives); keep the body out of your logs. |
| `….MaxDeliveryAttempts` | all but SQS and Google Pub/Sub | 5; **RabbitMQ 0** | Tries of a message before it is a dead letter; `0` is no limit. On SQS and Pub/Sub the queue's or the subscription's own policy decides, on RabbitMQ [the type of the queue matters](transport-semantics.md#rabbitmq). |
| `….MaxConcurrency` | all but Kafka and Google Pub/Sub | jobs 1, responses 16 | Messages that one subscriber works on [at once](transport-semantics.md#identical-everywhere); on RabbitMQ not above `PrefetchCount`. Raise it for jobs only when they may run beside each other; with 1 for responses [recovery callbacks](recovery.md#make-resume-callbacks-re-entrant) run one at a time. |
| `….MaxWaitingJobs` | all but Kafka and Google Pub/Sub | 256 | Durable flows, or recovery callbacks, that may wait in process without holding up the queue. Past it the subscriber warns and [slows down](transport-semantics.md#identical-everywhere); with `0` every wait holds up the queue. |
| `ShutdownTimeout` | Azure Service Bus, Google Pub/Sub, SQS, RabbitMQ, PostgreSQL, MongoDB | 5 seconds | Limit for each step in which a stop closes something or waits for [a last settlement](transport-semantics.md#notes-per-transport). |
| `HostShutdownTimeout` | all | 30 seconds | Mirror of `HostOptions.ShutdownTimeout`: set both to the same value. The host does not start when [the stop could take longer](transport-semantics.md#identical-everywhere); `null` skips the check. |
| `DefaultReplyTargetName`, `ReplyTargets`, `AddReplyTarget(…)` | all | `default` | Addresses that a wait can hand to the remote system with `.WithReplyTarget(name)`. Only the transport's own response queue is read; [any other needs a consumer of yours](operations.md#best-practices). |
| `CorrelationIdHeader` | RabbitMQ, Kafka; NATS, PostgreSQL, SQL Server, MongoDB | `correlationId`; `AR-Correlation-Id` | Header with the correlation id, looked at before the body. |
| `CorrelationIdAttribute`, `CorrelationIdProperty`, `CorrelationIdField` | SQS and Google Pub/Sub, Azure Service Bus, Redis | `correlationId` | The same for these. |
| `CorrelationIdJsonPaths` | all | `CorrelationId`, `CustomParameters`, … | Where in the body the correlation id is looked for when no header has it. JSON inside a string is unwrapped. |
| `PublishMaxAttempts`, `PublishRetryBaseDelay`, `PublishRetryMaxDelay` | all but Google Pub/Sub and RabbitMQ | 3, 50 ms (SQS 500 ms), 1 s | How often a publish is tried, and the pauses between. [What is not tried again](#publishing-again) differs. |
| `SubscriberRetryBaseDelay`, `SubscriberRetryMaxDelay` | all | 100 ms (Azure Service Bus, RabbitMQ, SQS 250 ms), 5 s | Pauses before a subscriber that has failed begins anew. On RabbitMQ these count, not `NetworkRecoveryInterval`. |
| `DeadLetterEnabled` | Redis, NATS, Kafka, PostgreSQL, SQL Server, MongoDB | `true` | Keeps what is given up as a [dead letter](dead-letters.md). With `false` it is gone. |

<a id="publishing-again"></a>**Publishing again.** Inside your own transaction
[PostgreSQL and SQL Server](postgresql-and-sqlserver.md#publishing-a-job-in-your-transaction) try once.
[Azure Service Bus](transport-semantics.md#azure-service-bus) and [SQS](transport-semantics.md#sqs) do not
repeat a send that got no answer, and on [NATS](transport-semantics.md#nats) a publish that ends with a
`TimeoutException` may have been accepted. The dead-letter copy of a job that was acknowledged early is
tried for longer than these options say.

### Azure Service Bus options

| Option | Default | What it does |
|---|---|---|
| `ConnectionString` | — | The namespace. Leave it out when you register your own `ServiceBusClient`. |
| `WorkerQueue`, `ResponseQueue` | `asyncresponse-worker`, `asyncresponse-response` | Queues for jobs and responses. They have to differ, and not only in the case of their letters. |
| `….LockRenewalInterval` | 10 seconds | How often the lock of a message is renewed while its handler runs or its flow waits; below 5 minutes. With `null` [a slow handler loses its lock](transport-semantics.md#azure-service-bus), and the job runs twice. |
| `….RedeliveryDelay` | 5 seconds | Pause before the next attempt of a failed message; `0` makes none. It ends [before the lock does](transport-semantics.md#azure-service-bus), so the queue's `LockDuration` is the real limit. |
| `….PrefetchCount` | 0 | Messages fetched ahead. They are locked and never renewed, so leave it at 0 [where flows run](transport-semantics.md#azure-service-bus). |
| `MaxMessagesPerReceive`, `ReceiveWaitTime` | 16, 1 second | Most messages of one receive, and how long it waits for one. A receive never asks for more than [can start at once](transport-semantics.md#azure-service-bus). |

### Google Pub/Sub options

| Option | Default | What it does |
|---|---|---|
| `ProjectId`, `WorkerTopicId`, `WorkerSubscriptionId`, `ResponseTopicId`, `ResponseSubscriptionId` | — | The topic and the subscription of each role, all different. With one subscription only the other subscriber does not start, with none [the host does not](transport-semantics.md#google-pubsub). |
| `PublishTimeout` | 30 seconds | Longest wait for one publish. Past it a `TimeoutException` says whether the job [was not sent or may have been accepted](transport-semantics.md#google-pubsub). |
| `….MaxTotalAckExtension` | 60 minutes | How long a message is held for its handler, at least one minute. Set it above your longest job: past it [another replica gets the message too](transport-semantics.md#google-pubsub). |
| `….MaxOutstandingMessages`, `….MaxOutstandingBytes` | 1 000, 100 MB | Messages in hand at once, and so the handlers that run at once. Flows that wait count, and with the number used up [nothing more is received](transport-semantics.md#google-pubsub). |
| `….RedeliveryDelay` | 5 seconds | Pause before a failed message is given back, below `MaxTotalAckExtension`; `0` makes none. [Add a `RetryPolicy`](transport-semantics.md#google-pubsub) to the subscription, or the attempts are used up in 20 seconds. |
| `….ClientCount` | 1 | Streaming-pull connections. Each has the limits above for itself, so more of them hold messages that nobody works on. |

### Amazon SQS options

| Option | Default | What it does |
|---|---|---|
| `ServiceUrl`, `Region`, `AccessKey`, `SecretKey` | the SDK's own | Endpoint and credentials; a key without its secret is refused. Leave all out for the SDK's default chain, or register your own `IAmazonSQS`, which keeps [its own time limits](transport-semantics.md#sqs). |
| `WorkerQueue`, `ResponseQueue` | `asyncresponse-worker`, `asyncresponse-response` | Name or URL of each queue, not an ARN. A name ending in `.fifo` makes it a FIFO queue, on which [flows run one after the other](transport-semantics.md#sqs). |
| `FifoMessageGroupIdFallback` | `asyncresponse` | Message group of all jobs without a correlation id on a FIFO queue, those of durable flows first of all. |
| `CreateQueues` | `false` | Creates both queues, each with a dead-letter queue. In production point at [queues of your own](transport-semantics.md#sqs). |
| `DeadLetterQueueSuffix`, `MaxReceiveCount` | `-dlq`, 5 | Name and redrive policy of the queues that `CreateQueues` makes. Not below 3 where flows run: each crash [costs a waiting flow one receive](transport-semantics.md#sqs). |
| `….VisibilityTimeout` | `null` (the queue's) | How long a received message stays hidden. Set it above your longest job, or turn on the renewal, else [the job runs twice](transport-semantics.md#sqs). |
| `….VisibilityRenewalInterval` | `null` (off for jobs) | How often that is renewed while the handler runs or its flow waits; needs `VisibilityTimeout`. Turn it on [where durable flows wait for answers](transport-semantics.md#sqs). |
| `….RedeliveryDelay` | `null` | Pause before the next attempt of a failed message. Without it the message waits until its visibility timeout is over. |
| `MaxMessagesPerReceive`, `ReceiveWaitTime` | 10, 20 seconds | Most messages of one receive, and its longest wait, which is reached [only on a quiet queue](transport-semantics.md#sqs). `0` seconds polls with short pauses. |

### Kafka options

| Option | Default | What it does |
|---|---|---|
| `BootstrapServers`, `ClientId` | — | The brokers, separated by commas, and an optional client id. Whatever speaks Kafka's protocol works: Redpanda, Amazon MSK, WarpStream, Aiven, Confluent Cloud. |
| `TopicPrefix` | `asyncresponse` | Begins the names of the topics that you do not name yourself. |
| `WorkerTopic`, `ResponseTopic` | `{TopicPrefix}.transport.worker`, `.response` | Topics for jobs and responses. |
| `WorkerConsumerGroup`, `ResponseConsumerGroup` | `asyncresponse-workers`, `asyncresponse-responses` | Consumer groups, **not** derived from `TopicPrefix`: give each deployment its own. Choose them before the first start, because [a new name runs every plain job again](transport-semantics.md#kafka). |
| `FormerResponseConsumerGroups` | none | Earlier names of `ResponseConsumerGroup`. Without them [responses that were put back](transport-semantics.md#kafka) under the old name are skipped. |
| `WorkerTopicRetention` | 7 days | Mirror of the worker topic's `retention.ms`; `null` for a topic that keeps everything, else at least 1 s. When it says more than the topic keeps, [the wake-up of a waiting flow is deleted](transport-semantics.md#kafka). |
| `CreateTopics` | `true` | Creates missing topics; existing ones stay as they are. With `false` [your cluster has to have them](transport-semantics.md#kafka). |
| `TopicNumPartitions`, `TopicReplicationFactor` | 8, -1 | For topics that are created; -1 leaves either to the broker. The partitions are the most messages that a group handles at once, and [a waiting flow holds one](transport-semantics.md#kafka). |
| `….DetachHandlerAfter` | 1 second | How long the poll thread waits for a handler before it goes on with other partitions; `0` never waits. It decides [how much a replica runs at once](transport-semantics.md#kafka). |
| `….MaxPollInterval` | 5 minutes | Longest gap between two polls before the broker takes the partitions away. Handlers do not count; [what a start refuses](transport-semantics.md#kafka). |
| `….HandlerRetryBaseDelay`, `….HandlerRetryMaxDelay` | 2.5 seconds, 5 seconds | Pauses between the attempts of a message. Meanwhile its partition stands still, [9 to 18 seconds](transport-semantics.md#kafka) for one that always fails. |
| `….FaultDrainTimeout` | 5 seconds | How long a subscriber whose poll has failed waits for running handlers before it begins anew. What is not done by then [is delivered again](transport-semantics.md#kafka). |
| `DeadLetterTopic`, `DeadLetterTopicSuffix` | —, `.deadletter` | One topic for all dead letters, or the suffix behind the name of each topic. A copy that cannot be written [stops its partition](transport-semantics.md#kafka). |
| `OffsetCommitInterval` | 5 seconds | How often finished messages are committed. A crash repeats those since the last commit. |
| `….PollTimeout`, `….BackpressurePollDelay` | 200 ms, 50 ms | Longest wait of one poll, in steps of 1 s, and the short one while work in the process is to be looked after. |
| `OperationTimeout` | 10 seconds | Limit for calls of the admin client, and for a publish to wait [until a missing topic is there](transport-semantics.md#kafka). |
| `ConfigureProducer`, `ConfigureConsumer`, `ConfigureAdminClient` | — | Change the settings of the Confluent client, for security or compression. Those that would [lose or repeat messages](transport-semantics.md#kafka) are refused. |

### NATS options

| Option | Default | What it does |
|---|---|---|
| `SubjectPrefix` | `asyncresponse` | Begins the names of the subjects and streams that you do not name yourself ([limits](transport-semantics.md#nats)). |
| `WorkerSubject`, `ResponseSubject`, `DeadLetterSubject`, `WorkerStream`, `ResponseStream`, `DeadLetterStream` | from the prefix | Names of your own. |
| `WorkerConsumer`, `ResponseConsumer` | `asyncresponse-workers`, `asyncresponse-responses` | Names of the durable consumers. |
| `CreateStreams` | `true` | Creates missing streams and consumers. An existing one is never changed; [one that does not fit](transport-semantics.md#nats) is refused, and nothing is consumed until you repair it. |
| `StreamReplicas` | 1 | Replicas of the streams that are created, 1 to 5. On a cluster use 3 or 5, or a lost node takes the jobs along. |
| `StreamMaxMessages` | 100 000 (`null`: no limit) | Messages that a stream holds, for streams that are created. A full one [refuses publishes](transport-semantics.md#nats). |
| `DeadLetterStreamMaxMessages` | 100 000 (`null`: no limit) | Dead letters that are kept. The oldest ones go first. |
| `AckWait` | 30 seconds | How long a message may go without a sign of life before the server hands it out again, for consumers that are created. The transport [gives one every third of it](transport-semantics.md#nats). |
| `….BatchSize` | 16 | Messages of one fetch under early ACK, at most 1 000 000. Otherwise a fetch brings [no more than can start](transport-semantics.md#nats). |
| `….RedeliveryDelay` | 5 seconds | Pause before the next attempt of a failed message. |

### RabbitMQ options

| Option | Default | What it does |
|---|---|---|
| `ConnectionString`, or `HostName`, `Port`, `VirtualHost`, `UserName`, `Password` | `localhost`, 5672, `/`, `guest`, `guest` | The broker. Only an `amqps://` string turns on TLS, and it has to use [a name from the broker's certificate](transport-semantics.md#rabbitmq). |
| `ClientProvidedName`, `RequestedHeartbeat`, `AutomaticRecoveryEnabled`, `TopologyRecoveryEnabled`, `NetworkRecoveryInterval` | `AsyncResponse`, 30 s, `true`, `true`, 5 s | Settings of the client's connection. |
| `WorkerExchange`, `WorkerQueue`, `WorkerRoutingKey`, `ResponseExchange`, `ResponseQueue`, `ResponseRoutingKey` | `asyncresponse.worker` three times, `asyncresponse.response` three times | Exchange, queue and routing key of each role. A second deployment on the same virtual host needs [all three of its own](transport-semantics.md#rabbitmq), or both run every job. |
| `DeclareTopology` | `true` | Declares exchanges, queues and bindings. With `false` they are yours, and [a publish to a deleted queue fails](transport-semantics.md#rabbitmq). |
| `DeadLetterExchange`, `DeadLetterQueue`, `DeadLetterRoutingKey` | — | Where given-up messages go; without a key they keep their own. Set both of the first two: [without them the message is dropped](transport-semantics.md#rabbitmq). |
| `ParkQueue` | — | Last stop of a message that has used up its attempts in a retry cycle of yours. Set it with such a cycle [and only then](transport-semantics.md#rabbitmq). |
| `….PrefetchCount` | jobs 16, responses 64 | Messages that a subscriber holds at once, waiting flows not counted; not 0. Keep it small where jobs take minutes, and above [the longest burst for one wait](transport-semantics.md#rabbitmq). |
| `….RedeliveryDelay` | 5 seconds | Pause before the next attempt of a failed message, below `BrokerConsumerTimeout`; `0` makes none. The message [holds one of `PrefetchCount`](transport-semantics.md#rabbitmq) meanwhile. |
| `BrokerConsumerTimeout` | 30 minutes | Mirror of the broker's `consumer_timeout`; `null` where there is none. When it says more than the broker allows, [long jobs and flows are delivered twice](transport-semantics.md#rabbitmq). |
| `PublishTimeout` | 30 seconds | Longest wait for one publish, during a broker alarm too. Past it a `TimeoutException` says whether the job [was not sent or may have been accepted](transport-semantics.md#rabbitmq). |

### Redis options

| Option | Default | What it does |
|---|---|---|
| `KeyPrefix` | `asyncresponse` | Begins the names of the streams that you do not name yourself. On a cluster it needs [a hash tag](#redis-cluster) (`{app}`), the opposite of the channel's prefix. |
| `WorkerStream`, `ResponseStream`, `DeadLetterStream` | from the prefix | Names of your own. |
| `WorkerConsumerGroup`, `ResponseConsumerGroup` | `asyncresponse-workers`, `asyncresponse-responses` | Consumer groups. |
| `CreateConsumerGroups` | `true` | Creates missing groups, from the start of the stream: a new group [gets all that is still in it](transport-semantics.md#redis). |
| `ConsumerName` | generated | Name of this process in the groups. Set it only when every running process has another one: [two with the same share their entries](transport-semantics.md#redis). |
| `StreamMaxLength` | 100 000 (`null`: no limit) | Unfinished jobs that the worker stream holds. A full one [refuses publishes](transport-semantics.md#redis). |
| `DeadLetterStreamMaxLength`, `UseApproximateStreamTrimming` | 100 000 (`null`: no limit), `true` | Dead letters that are kept, the oldest go first, and whether Redis may keep a few more to save work. |
| `….PendingMessageMinIdleTime` | 30 seconds | How long an entry may go without a sign of life before a peer takes it, and the pause before the next attempt. Change it [by a factor of two at most](transport-semantics.md#redis) in one rolling deploy, or long jobs run twice. |
| `….PendingClaimInterval`, `….PendingClaimBatchSize` | 5 seconds, 16 | How often such entries are looked for, and how many are [listed at a time](transport-semantics.md#redis). |
| `….BatchSize` | 16 | Entries of one read under early ACK. Otherwise [one at a time](transport-semantics.md#redis). |
| `….EmptyPollDelay` | 50 ms | Pause after a read that found nothing. |
| `PayloadField` | `payload` | Field of an entry that has the message. |
| `OperationTimeout` | 10 seconds | Limit for one command of the transport. |

### Database transport options

PostgreSQL uses the `NpgsqlDataSource` that is registered. How the queue works is on
[PostgreSQL and SQL Server](postgresql-and-sqlserver.md#the-transport) and in
[transport semantics](transport-semantics.md#postgresql-sql-server-mongodb).

| Option | Transports | Default | What it does |
|---|---|---|---|
| `ConnectionString` | SQL Server | required | Has to name an existing database: the package creates schema, table and indexes only. |
| `ConnectionString`, `DatabaseName` | MongoDB | — | Used when neither `IMongoDatabase` nor `IMongoClient` is registered. For a replica set of one node add `directConnection=true`. |
| `SchemaName` | PostgreSQL, SQL Server | `public`, `dbo` | Schema of the table. |
| `MessageTable`, `MessageCollection` | all three | `asyncresponse_transport_messages` | [One table or collection](postgresql-and-sqlserver.md#the-queue-table) for jobs, responses and dead letters. |
| `WorkerQueue`, `ResponseQueue`, `DeadLetterQueue` | all three | `worker`, `response`, `deadletter` | Names of the queues in it, all different. |
| `AutoCreateSchema`, `AutoCreateIndexes` | PostgreSQL and SQL Server, MongoDB | `true` | Creates what is missing at the first use. With `false` your migrations own it ([tables](postgresql-and-sqlserver.md#a-schema-that-you-manage), [MongoDB's indexes](transport-semantics.md#postgresql-sql-server-mongodb)). |
| `LockTimeout` | all three | 30 seconds | How long a claimed row is held without a renewal; it is renewed every third of that. A job runs twice when an outage lasts for more than [about two thirds of it](transport-semantics.md#postgresql-sql-server-mongodb). |
| `….RedeliveryDelay` | all three | 5 seconds | Pause before the next attempt of a failed message. |
| `….EmptyPollDelay` | all three | 250 ms | Pause after a claim that found nothing, and so how late a job is found that no wake-up has announced. |
| `….BatchSize` | all three | 16 | Claims in a row under early ACK. |
| `DeadLetterRetention` | all three | `null` (for ever) | Age at which dead letters are [deleted](transport-semantics.md#postgresql-sql-server-mongodb). |
| `NotificationChannel` | PostgreSQL | `asyncresponse_transport_notify` | Name for the `NOTIFY` that wakes subscribers. [Somebody else who inserts jobs](postgresql.md#transport-architecture) should send one too. |
| `NotifyOnPublish` | PostgreSQL | `true` | Sends it with every publish. Inside your own transactions it [limits how many commit in a second](postgresql.md#transport-architecture); with `false` the next poll finds the job. |
| `UseChangeStreamWake` | MongoDB | `true` | Wakes subscribers with a change stream, which needs a replica set. Without it they [poll](transport-semantics.md#postgresql-sql-server-mongodb). |
| `UseOwnershipLedger` | MongoDB | `true` | [Claims the collection](#mongodb-ownership-ledger), so that another component on it fails at its start. |

<a id="mongodb-ownership-ledger"></a>**MongoDB ownership ledger.** Every MongoDB component (channel,
transport, durable flows) claims its effective collections — derived ones such as the channel's
`{MessageCollection}_counters` included — in a reserved `asyncresponse_ownership` collection at
first use, so two components misconfigured onto one collection (in one process or across hosts)
fail with an error naming both claimants. A durable-flow store on a collection that another component
has already claimed fails the host start. The claim runs whatever `AutoCreateIndexes` is set to. A
least-privilege deployment whose principal cannot write `asyncresponse_ownership` sets
`UseOwnershipLedger = false` on the channel, transport and durable-flow options and audits its
collection layout externally. Effective namespaces (`database.collection`, UTF-8 bytes) are
validated against MongoDB's sharded limit (235 bytes) at construction.

## Redis-compatible servers

The Redis channel (`AsyncResponse.Channels.Redis`) and Redis Streams transport
(`AsyncResponse.Transports.Redis`) talk RESP through `StackExchange.Redis` and use only widely
implemented commands, so they run unchanged on Redis-compatible servers:

| Component | Commands used | Portability |
|---|---|---|
| Channel | `SUBSCRIBE`/`PUBLISH`, `PUBSUB NUMSUB` (sent with every publish, and by the lost-subscriber probe) and `PUBSUB NUMPAT` (only when a publish reached somebody, and nobody is subscribed by name or that could not be counted), `GET`/`SET EX [NX]`/`DEL`, `SCAN`, `SCRIPT LOAD`/`EVALSHA` (removes the only registration of an id; without scripts a transaction does it), `WATCH`/`MULTI`/`EXEC` for the recovery-state CAS, and on Redis Cluster `CLUSTER NODES` (read by the recovery scan, and by the liveness probe only when a primary-flagged node has been disconnected past a 90 s failover grace; sent through `EVAL` unless the connection string has `allowAdmin=true`) | pub/sub, strings, `SCAN`, transactions — universally supported; scripts are optional |
| Transport | Streams: `XADD` (dead-letter stream with `MAXLEN ~`, no Redis 8 trim-mode token), `XGROUP CREATE`, `XREADGROUP`, `XPENDING … IDLE`, `XCLAIM` (incl. `JUSTID` and `RETRYCOUNT` for the in-flight heartbeat, and `IDLE` to give entries back at a stop), `XACK`, `XINFO GROUPS` (a full worker stream); `SCRIPT LOAD`/`EVALSHA` for the idempotent, capacity-checked worker publish (`XLEN`, `XPENDING`, `XTRIM … MINID`, `XADD`, `SET`), the worker settlement (`XACK` + `XDEL`) and the stop-time consumer retirement (`XGROUP DELCONSUMER`) — the ACL must allow scripts and these commands. A process that only consumes gets by without scripts: it settles with `XACK` and `XDEL` as two commands, and its consumer stays in the group when it stops. Without `XDEL` either, settled jobs stay in the worker stream until it is full (a Warning says so) | requires Redis Streams + consumer groups, Redis 6.2+ (`XPENDING … IDLE`, `XTRIM … MINID`) |

| Server | Channel | Transport | Notes |
|---|---|---|---|
| **Redis** 6.2+/8 | ✅ | ✅ | reference implementation; every CI run tests a current 8.x in full and repeats a smaller set of channel and transport tests on 6.2 |
| **Valkey** 7.2 / 8 | ✅ | ✅ | drop-in; every CI run repeats the same smaller set on Valkey 8 |
| **Dragonfly** | ✅ | ✅ | RESP-compatible; channel and transport validated against a live server (not through the Aspire harness, whose container contract it does not share) |
| **Garnet** 1.0 | ✅ | ❌ | pub/sub, strings, and `SCAN` work, so it is a valid **channel**; it has no stream commands, so pairing it with the Streams **transport** fails fast |
| **ElastiCache / MemoryDB / Azure Managed Redis** | ✅ | ✅ | managed Redis/Valkey — same command surface; cluster mode included (give the transport a hash-tagged `KeyPrefix`) |

No configuration change is needed — point `IConnectionMultiplexer` at the server. One server setting
matters: `maxmemory-policy noeviction`. Under any other policy a full server silently deletes recovery
registrations, and with `allkeys-*` whole transport streams with the jobs in them. Managed caches often
come with another policy, and a Redis that also serves as a cache needs one: use a separate instance.

<a id="redis-cluster"></a>**Redis Cluster.** Channel and transport need opposite prefixes. The transport's
keys have to lie on one node, because its scripts touch several of them, the marker of an idempotent publish
included: give `KeyPrefix` a hash tag (`{orders}`). A prefix or a stream name whose braces are no
well-formed tag is refused at the start. The channel's keys should be spread, so give its `KeyPrefix` none:
a tag would put every response channel and every registration on one node. `SUBSCRIBE` and `PUBLISH` for one
correlation id meet on the same node all the same (`RedisChannel.WithKeyRouting`), so the number of
subscribers, by which a lost waiter is told, stays right.
