# Channel, transport, and flow-store examples

[← Back to the documentation index](README.md)

AsyncResponse has three independent infrastructure choices:

1. one **channel** delivers responses to active waiters and stores lost-waiter recovery metadata;
2. one **transport** moves worker jobs and response-ingress messages;
3. one **durable-flow store** owns flow ledgers and completes the registration.

Choose exactly one of each. Even applications that do not yet start durable flows select a store;
`.WithInMemoryDurableFlows()` is the zero-infrastructure choice. The provider snippets below are
deliberately small and copyable; option defaults live in [configuration.md](configuration.md) and
delivery semantics in [transport-semantics.md](transport-semantics.md). Which versions of the servers the
packages need is in [server versions](before-production.md#server-versions).

**On this page**

- [Complete local setup](#complete-local-setup)
- [Channel examples](#channel-examples)
- [Transport examples](#transport-examples)
- [Durable-flow store examples](#durable-flow-store-examples)
- [Complete production composition](#complete-production-composition)

## Complete local setup

No external infrastructure and no additional package:

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport(options =>
    {
        options.QueueCapacity = 1_024;
        options.WorkerCount = 1;
    })
    .WithInMemoryDurableFlows();
```

The in-memory store satisfies the same atomic flow-state contract as provider stores, but its state
exists only for this process's lifetime.

## Channel examples

Each channel example uses the in-memory transport and flow store to isolate the channel choice.
Replace either one independently when jobs or flow ledgers must leave the process. Flows that must outlive it need
both replaced: a run whose wake-up was in the in-memory transport stands still after a restart.

| Channel | NuGet package | Required infrastructure |
|---|---|---|
| [In-memory](#in-memory-channel) | `AsyncResponse.Core` | None |
| [Redis](#redis-channel) | `AsyncResponse.Channels.Redis` | Shared `IConnectionMultiplexer` |
| [NATS](#nats-channel) | `AsyncResponse.Channels.NATS` | Shared `INatsConnection`; JetStream enabled |
| [PostgreSQL](#postgresql-channel) | `AsyncResponse.Channels.PostgreSQL` | Shared `NpgsqlDataSource` |
| [SQL Server](#sql-server-channel) | `AsyncResponse.Channels.SqlServer` | Existing database + connection string |
| [MongoDB](#mongodb-channel) | `AsyncResponse.Channels.MongoDB` | Connection string or shared Mongo client/database |

### In-memory channel

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel(options =>
        options.DefaultTimeout = TimeSpan.FromMinutes(10))
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

Waiters and recovery metadata exist only in this process.

### Redis channel

```csharp
using StackExchange.Redis;

var connectionString = builder.Configuration.GetConnectionString("Redis")
    ?? throw new InvalidOperationException("ConnectionStrings:Redis is required.");

builder.Services.AddSingleton<IConnectionMultiplexer>(
    _ => ConnectionMultiplexer.Connect(connectionString));

builder.Services.AddAsyncResponse()
    .WithRedisChannel(options =>
    {
        options.KeyPrefix = "orders";
        options.RecoveryStateExpiry = TimeSpan.FromDays(7);
        options.DefaultTimeout = TimeSpan.FromHours(12);
    })
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

Reuse the same multiplexer when the Redis Streams transport is also selected. `KeyPrefix` is a
deployment contract: every publisher and waiter must use the same value. Run Redis with
`maxmemory-policy noeviction`: under any other policy a full Redis deletes recovery registrations.

In processes that hold waiters, add `sharedSubscriptionConnection=true` to the connection string. A
waiter whose connection died silently is then back after about 21 seconds instead of 65, as long as the
process keeps sending commands. It needs RESP3, and it puts command replies under Redis's pub/sub
output limits: see [Redis pub/sub connection](configuration.md#redis-pubsub-connection).

### NATS channel

```csharp
using NATS.Client.Core;

var natsUrl = builder.Configuration["Nats:Url"] ?? "nats://localhost:4222";

builder.Services.AddSingleton<INatsConnection>(
    provider => new NatsConnection(new NatsOpts
    {
        Url = natsUrl,
        LoggerFactory = provider.GetRequiredService<ILoggerFactory>(), // NATS.Net logs nothing without it
        PingInterval = TimeSpan.FromSeconds(60), // finds a dead connection sooner than the default 2 minutes
        IgnoreAuthErrorAbort = true // otherwise two refused logins in a row end the connection for good
    }));

builder.Services.AddAsyncResponse()
    .WithNatsChannel(options =>
    {
        options.SubjectPrefix = "asyncresponse.orders"; // not "orders": your own streams may capture orders.>
        options.RecoveryBucket = "orders-recovery";
        options.RecoveryBucketReplicas = 1; // raise on a multi-node production cluster
    })
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

The response path uses NATS Core request/reply. Lost-waiter recovery uses a JetStream Key-Value
bucket, so JetStream must be enabled. Use one replica for a single-node development server.

Nothing but the channel's waiters may listen on `{SubjectPrefix}.response.>`, neither a JetStream
stream nor a wildcard subscriber (`nats sub ">"`, an audit service): while one does, lost responses are
redelivered instead of recovered. A stream keeps the host from starting, with an error that names it; of a
subscriber a warning tells at the start. See [recovery-state durability](recovery.md#recovery-state-durability).

The connection may have a serializer registry of your own (`NatsOpts.SerializerRegistry`). The channel
and the transport always write and read plain UTF-8 text.

Set `NatsOpts.IgnoreAuthErrorAbort = true` wherever the server checks logins. Without it NATS.Net gives a
connection up for good when the same login is refused twice in a row, which a server whose authentication
comes back a few seconds after the server itself is enough for. The process then takes no jobs and no
responses until it is restarted; an Error in the log says so.

For TLS use `tls://` URLs. A `nats://` URL upgrades only if the server's plaintext greeting offers TLS,
so it can stay in plaintext. One `tls://` or `wss://` URL in a comma-separated list requires TLS for
every server. List every server of a cluster: over TLS, a nats-server older than 2.12 does not announce
the others on connect.

### PostgreSQL channel

```csharp
using Npgsql;

var connectionString = builder.Configuration.GetConnectionString("PostgreSQL")
    ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

builder.Services.AddAsyncResponse()
    .WithPostgreSqlChannel(options =>
    {
        options.SchemaName = "public";
        options.NotificationChannel = "orders_asyncresponse";
        options.AutoCreateSchema = true;
    })
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

`LISTEN/NOTIFY` is only a wake signal; retained table rows remain the source of truth. Reuse the same
data source with the PostgreSQL transport and flow store when they are selected.

### SQL Server channel

```csharp
var connectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithSqlServerChannel(options =>
    {
        options.ConnectionString = connectionString;
        options.SchemaName = "dbo";
        options.AutoCreateSchema = true;
    })
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

The database must already exist. The package creates its schema, tables, and indexes when
`AutoCreateSchema` is enabled.

### MongoDB channel

```csharp
var connectionString = builder.Configuration.GetConnectionString("MongoDB")
    ?? throw new InvalidOperationException("ConnectionStrings:MongoDB is required.");

builder.Services.AddAsyncResponse()
    .WithMongoDbChannel(options =>
    {
        options.ConnectionString = connectionString;
        options.DatabaseName = "orders";
        options.AutoCreateIndexes = true;
        options.UseChangeStreams = true;
    })
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

The channel requires MongoDB 4.4 or newer. Change-stream wake needs a replica set (a single-node
replica set is enough); on a standalone server, or with `UseChangeStreams = false`, it falls back
to polling, with one query for up to 1,000 open waits per poll (see
[MongoDB channel](configuration.md#mongodb-channel)). A registered
`IMongoDatabase`, or an `IMongoClient` plus `DatabaseName`, is reused automatically.

The MongoDB driver waits for a reply without a limit unless you configure one (`socketTimeoutMS`),
so the channel limits its calls itself and drops the connection of one that runs over: 30 s for a
read, 30 s plus the `wtimeout` (10 s by default) for a write, half of `DeliveryConfirmationTimeout`,
at least 1 s and at most 2.5 s, for a poll for the acknowledgement, and 5 minutes for the watchdog's scan. An insert
that is given up is repeated under the same message id, as often as `PublishMaxAttempts` allows, so
the waiter receives one copy. The first use waits 30 s for its indexes. A build that takes longer goes
on in the background, and so does the channel, whose lookups are slower until it is done.

## Transport examples

Each transport example uses the in-memory channel and flow store to isolate worker delivery.
Replace either one independently when waiter recovery or flow ledgers must survive a restart. Replace the channel as
well before you run a second replica: any replica may take a response from the queue, and an in-memory channel knows only
the waits of its own process, so what another replica takes is acknowledged and lost (startup warns about it).

| Transport | NuGet package | Required infrastructure |
|---|---|---|
| [In-memory](#in-memory-transport) | `AsyncResponse.Core` | None |
| [Redis Streams](#redis-streams-transport) | `AsyncResponse.Transports.Redis` | Shared `IConnectionMultiplexer` |
| [RabbitMQ](#rabbitmq-transport) | `AsyncResponse.Transports.RabbitMQ` | RabbitMQ connection |
| [Azure Service Bus](#azure-service-bus-transport) | `AsyncResponse.Transports.AzureServiceBus` | Connection string or shared `ServiceBusClient` |
| [Google Pub/Sub](#google-pubsub-transport) | `AsyncResponse.Transports.GooglePubSub` | Project, topics, subscriptions, credentials |
| [AWS SQS](#aws-sqs-transport) | `AsyncResponse.Transports.SQS` | AWS SDK credentials/region or shared `IAmazonSQS` |
| [Kafka](#kafka-transport) | `AsyncResponse.Transports.Kafka` | Kafka-compatible bootstrap servers |
| [NATS JetStream](#nats-jetstream-transport) | `AsyncResponse.Transports.NATS` | Shared `INatsConnection`; JetStream enabled |
| [PostgreSQL](#postgresql-transport) | `AsyncResponse.Transports.PostgreSQL` | Shared `NpgsqlDataSource` |
| [SQL Server](#sql-server-transport) | `AsyncResponse.Transports.SqlServer` | Existing database + connection string |
| [MongoDB](#mongodb-transport) | `AsyncResponse.Transports.MongoDB` | Connection string or shared Mongo client/database |

### In-memory transport

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport(options =>
    {
        options.QueueCapacity = 1_024; // PublishAsync waits asynchronously when full
        options.WorkerCount = 4;       // independent jobs may run concurrently
    })
    .WithInMemoryDurableFlows();
```

### Redis Streams transport

```csharp
using StackExchange.Redis;

var connectionString = builder.Configuration.GetConnectionString("Redis")
    ?? throw new InvalidOperationException("ConnectionStrings:Redis is required.");

builder.Services.AddSingleton<IConnectionMultiplexer>(
    _ => ConnectionMultiplexer.Connect(connectionString));

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithRedisTransport(options =>
    {
        options.KeyPrefix = "orders";
        options.WorkerConsumerGroup = "orders-workers";
        options.ResponseConsumerGroup = "orders-responses";
        options.StreamMaxLength = 100_000;
    })
    .WithInMemoryDurableFlows();
```

The transport uses consumer groups, pending-entry reclaim, and a dead-letter stream. It requires
Redis 6.2 or later, or a [compatible server](configuration.md#redis-compatible-servers) that
implements the Streams command set. Reuse the same multiplexer when the Redis channel is selected. Run
Redis with `maxmemory-policy noeviction`: under an `allkeys-*` policy a full Redis deletes whole streams
with every job in them.

`StreamMaxLength` is the worker stream's capacity. Once the worker consumer group has that many
unsettled entries, a publish is **refused** (`RedisServerException` starting
`ASYNCRESPONSE_STREAM_FULL`, after `PublishMaxAttempts`) and nothing is evicted, so size it well
above the deepest backlog a worker outage can build, or set `null` for no limit (see
[Redis semantics](transport-semantics.md#redis)). Jobs that are running may enqueue further ones up to
twice that number, so plan the memory for it. The library does not bound the response stream. Whoever
writes to it trims it, by age (`XADD … MINID ~ …`) and never by length, which would take responses
that nobody has read yet. Leave `ConsumerName` unset (a unique name
is generated per process, and a stopping subscriber removes it from the group once it has no
pending entries) unless your orchestrator guarantees a unique value per running process.

### RabbitMQ transport

```csharp
var connectionString = builder.Configuration.GetConnectionString("RabbitMQ")
    ?? throw new InvalidOperationException("ConnectionStrings:RabbitMQ is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithRabbitMqTransport(options =>
    {
        options.ConnectionString = connectionString;
        options.WorkerExchange = "orders.worker";
        options.WorkerQueue = "orders.worker";
        options.WorkerRoutingKey = "orders.worker";
        options.ResponseExchange = "orders.response";
        options.ResponseQueue = "orders.response";
        options.ResponseRoutingKey = "orders.response";
        options.DeadLetterExchange = "orders.dead"; // without one, a message that is given up is dropped
        options.DeadLetterQueue = "orders.dead";
        options.WorkerSubscriber.MaxDeliveryAttempts = 5; // the default, 0, never gives up; needs quorum queues, see below
        options.ResponseSubscriber.MaxDeliveryAttempts = 5;
        options.DeclareTopology = true;
    })
    .WithInMemoryDurableFlows();
```

`DeclareTopology = true` creates the durable exchanges, queues, and bindings, plus the configured
`DeadLetterExchange`, `DeadLetterQueue`, and `ParkQueue`. Set it to `false` when infrastructure
tooling owns those resources.

Give every deployment that shares a virtual host all six names of its own. Queue names alone do not
separate two deployments: both queues are bound to the one default exchange with the one default
routing key, so each gets a copy of every job, and both run it.

`MaxDeliveryAttempts` is `0` by default, and a message that fails then comes back for ever, `RedeliveryDelay`
apart (on RabbitMQ 4.0-4.2 a quorum queue ends that after 20). The cap of 5 needs **quorum queues**, which
count the attempts of a failing handler. `DeclareTopology` names no queue type, and a queue keeps the type it
was created with: so set the default queue type of the virtual host to `quorum` before the first start. On a
classic queue a cap above 2 also needs a TTL-retry dead-letter cycle, which the library never declares (see
[RabbitMQ semantics](transport-semantics.md#rabbitmq)).

### Azure Service Bus transport

```csharp
var connectionString = builder.Configuration.GetConnectionString("AzureServiceBus")
    ?? throw new InvalidOperationException("ConnectionStrings:AzureServiceBus is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithAzureServiceBusTransport(options =>
    {
        options.ConnectionString = connectionString;
        options.WorkerQueue = "orders-worker";
        options.ResponseQueue = "orders-response";
        options.CorrelationIdProperty = "correlationId";
    })
    .WithInMemoryDurableFlows();
```

Register a singleton `ServiceBusClient` instead of setting `ConnectionString` when the application
uses Azure Identity or custom client options. Worker and response queues must be distinct.

### Google Pub/Sub transport

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithGooglePubSubTransport(options =>
    {
        options.ProjectId = "my-gcp-project";
        options.WorkerTopicId = "orders-worker";
        options.WorkerSubscriptionId = "orders-worker-sub";
        options.ResponseTopicId = "orders-response";
        options.ResponseSubscriptionId = "orders-response-sub";
    })
    .WithInMemoryDurableFlows();
```

Provision the topics and subscriptions separately. Google application-default credentials are used
by the client libraries. Give each subscription a `DeadLetterPolicy`, which limits redelivery, and a
`RetryPolicy` with a minimum backoff of 10 s, so that a short outage does not use the limit up.

### AWS SQS transport

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithSqsTransport(options =>
    {
        options.Region = "eu-central-1";
        options.WorkerQueue = "orders-worker";
        options.ResponseQueue = "orders-response";
        options.CreateQueues = true;  // convenient for development; prefer IaC in production
        options.MaxReceiveCount = 5;  // redrive to the provisioned DLQs after five receives
        // Off by default: another replica then gets the message of a long job, or of a flow that waits.
        options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromMinutes(5);
        options.WorkerSubscriber.VisibilityRenewalInterval = TimeSpan.FromMinutes(1);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(30); // for a failed job, not the five minutes
    })
    .WithInMemoryDurableFlows();
```

Omit endpoint and credentials to use the AWS SDK default chain, set `ServiceUrl` for LocalStack or a proxy,
or register one `IAmazonSQS` for the application (with `AWSSDK.Extensions.NETCore.Setup`, for example).
Queue names ending in `.fifo` opt into FIFO publishing; the correlation id becomes the message-group id.

### Kafka transport

```csharp
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
    ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithKafkaTransport(options =>
    {
        options.BootstrapServers = bootstrapServers;
        options.TopicPrefix = "orders";
        options.WorkerConsumerGroup = "orders-workers";     // groups are not derived from TopicPrefix
        options.ResponseConsumerGroup = "orders-responses";
        options.TopicNumPartitions = 12;
        options.CreateTopics = true;
    })
    .WithInMemoryDurableFlows();
```

The package speaks the Kafka protocol and also works with Redpanda, Amazon MSK, WarpStream, Aiven,
and Confluent Cloud. Correlation ids are message keys, so ordering and head-of-line blocking are
per partition. One replica runs jobs shorter than `DetachHandlerAfter` (1 s) one at a time, however
many partitions it has ([how much runs at once](transport-semantics.md#kafka)). Give each deployment
sharing a cluster its own consumer groups, or a member change in one rebalances the others.

### NATS JetStream transport

```csharp
using NATS.Client.Core;

var natsUrl = builder.Configuration["Nats:Url"] ?? "nats://localhost:4222";

builder.Services.AddSingleton<INatsConnection>(
    provider => new NatsConnection(new NatsOpts
    {
        Url = natsUrl,
        LoggerFactory = provider.GetRequiredService<ILoggerFactory>(), // NATS.Net logs nothing without it
        IgnoreAuthErrorAbort = true // otherwise two refused logins in a row end the connection for good
    }));

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithNatsTransport(options =>
    {
        options.SubjectPrefix = "asyncresponse.orders"; // subjects no other stream captures
        options.CreateStreams = true;
        options.StreamMaxMessages = 100_000;
    })
    .WithInMemoryDurableFlows();
```

Reuse the same `INatsConnection` when the NATS channel is selected. The transport uses durable
JetStream consumers with explicit ACK and delayed NAK redelivery. For TLS URLs see the
[NATS channel](#nats-channel).

### PostgreSQL transport

```csharp
using Npgsql;

var connectionString = builder.Configuration.GetConnectionString("PostgreSQL")
    ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithPostgreSqlTransport(options =>
    {
        options.SchemaName = "public";
        options.MessageTable = "asyncresponse_transport_messages";
        options.NotificationChannel = "orders_transport";
        options.AutoCreateSchema = true;
    })
    .WithInMemoryDurableFlows();
```

Competing workers claim rows with `FOR UPDATE SKIP LOCKED`; `LISTEN/NOTIFY` wakes idle subscribers.

### SQL Server transport

```csharp
var connectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithSqlServerTransport(options =>
    {
        options.ConnectionString = connectionString;
        options.SchemaName = "dbo";
        options.MessageTable = "asyncresponse_transport_messages";
        options.AutoCreateSchema = true;
    })
    .WithInMemoryDurableFlows();
```

Competing workers claim rows with `UPDLOCK`, `ROWLOCK`, and `READPAST`. The target database must
already exist.

### MongoDB transport

```csharp
var connectionString = builder.Configuration.GetConnectionString("MongoDB")
    ?? throw new InvalidOperationException("ConnectionStrings:MongoDB is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithMongoDbTransport(options =>
    {
        options.ConnectionString = connectionString;
        options.DatabaseName = "orders";
        options.MessageCollection = "asyncresponse_transport_messages";
        options.AutoCreateIndexes = true;
        options.UseChangeStreamWake = true;
    })
    .WithInMemoryDurableFlows();
```

Messages are claimed atomically with `findOneAndUpdate`. Change-stream wake needs a replica set
and falls back to polling on a standalone server.

## Durable-flow store examples

The flow-store guide keeps the state-store examples together with their atomicity, schema, client
lifetime, and expiry requirements:

| Store | NuGet package | Copy/paste example |
|---|---|---|
| In-memory | `AsyncResponse.Core` | [In-memory](durable-flow-state-stores.md#in-memory) |
| SQL Server | `AsyncResponse.DurableFlows.SqlServer` | [SQL Server](durable-flow-state-stores.md#sql-server) |
| PostgreSQL | `AsyncResponse.DurableFlows.PostgreSQL` | [PostgreSQL](durable-flow-state-stores.md#postgresql) |
| MySQL / MariaDB | `AsyncResponse.DurableFlows.MySql` | [MySQL or MariaDB](durable-flow-state-stores.md#mysql-or-mariadb) |
| SQLite | `AsyncResponse.DurableFlows.Sqlite` | [SQLite](durable-flow-state-stores.md#sqlite) |
| Oracle | `AsyncResponse.DurableFlows.Oracle` | [Oracle](durable-flow-state-stores.md#oracle) |
| MongoDB | `AsyncResponse.DurableFlows.MongoDB` | [MongoDB](durable-flow-state-stores.md#mongodb) |
| Azure Cosmos DB | `AsyncResponse.DurableFlows.Cosmos` | [Azure Cosmos DB](durable-flow-state-stores.md#azure-cosmos-db) |
| DynamoDB | `AsyncResponse.DurableFlows.DynamoDB` | [DynamoDB](durable-flow-state-stores.md#dynamodb) |
| Entity Framework Core | `AsyncResponse.DurableFlows.EFCore` | [EF Core](durable-flow-state-stores.md#entity-framework-core) |
| Application-owned | `AsyncResponse.Core` | [Custom atomic store](durable-flow-state-stores.md#application-owned-store) |

Flow-code examples are organized separately by behavior: [local and awaited steps](durable-flows.md),
[child flows](durable-flows.md#child-flows), [compensation](durable-flows.md#compensation),
[production patterns](durable-flows.md#cookbook-patterns-from-production-flows), and
[testing](durable-flows.md#testing-your-flows).

## Complete production composition

This example puts all three choices together: Redis owns waiter recovery, RabbitMQ moves worker and
response messages, and PostgreSQL stores atomic durable-flow ledgers.

```bash
dotnet add package AsyncResponse.Core
dotnet add package AsyncResponse.Channels.Redis
dotnet add package AsyncResponse.Transports.RabbitMQ
dotnet add package AsyncResponse.DurableFlows.PostgreSQL
```

```csharp
using StackExchange.Redis;

var redisConnectionString = builder.Configuration.GetConnectionString("Redis")
    ?? throw new InvalidOperationException("ConnectionStrings:Redis is required.");
var rabbitConnectionString = builder.Configuration.GetConnectionString("RabbitMQ")
    ?? throw new InvalidOperationException("ConnectionStrings:RabbitMQ is required.");
var postgresConnectionString = builder.Configuration.GetConnectionString("PostgreSQL")
    ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

builder.Services.AddSingleton<IConnectionMultiplexer>(
    _ => ConnectionMultiplexer.Connect(redisConnectionString));
builder.Services.AddScoped<TenantProvisioningFlow>();

builder.Services.AddAsyncResponse()
    .WithRedisChannel(options =>
    {
        options.KeyPrefix = "orders";
        options.RecoveryStateExpiry = TimeSpan.FromDays(14);
    })
    .WithRabbitMqTransport(options =>
    {
        options.ConnectionString = rabbitConnectionString;
        // All six belong to this deployment: another one bound to the same exchange and routing key
        // would get a copy of every job and response, whatever its queues are called.
        options.WorkerExchange = "orders-worker";
        options.WorkerRoutingKey = "orders-worker";
        options.WorkerQueue = "orders-worker";
        options.ResponseExchange = "orders-response";
        options.ResponseRoutingKey = "orders-response";
        options.ResponseQueue = "orders-response";
        // Without a dead-letter exchange a message that is given up is dropped, and without a cap
        // none is ever given up. The cap needs quorum queues (see below).
        options.DeadLetterExchange = "orders-dead";
        options.DeadLetterQueue = "orders-dead";
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.ResponseSubscriber.MaxDeliveryAttempts = 5;
    })
    .WithPostgreSqlDurableFlows(options =>
    {
        // Above the channel's effective default waiter timeout (DefaultTimeout, else
        // RecoveryStateExpiry = 14 days above). Awaited steps are covered either way; a wait made
        // through IAsyncResponseBuilder inside a StepAsync body is not, so startup warns otherwise.
        options.StateExpiry = TimeSpan.FromDays(30);
        options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1);
        options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(20);
        options.ConnectionString = postgresConnectionString;
        options.SchemaName = "public";
        options.TableName = "asyncresponse_flow_state";
    });
```

Two settings are on the servers. The cap of five attempts needs quorum queues: set the default queue type of
the RabbitMQ virtual host to `quorum` before the first start (see [RabbitMQ transport](#rabbitmq-transport)).
Redis needs `maxmemory-policy noeviction`, or it deletes recovery registrations when it is full. The other
rules are in the checklist [Before production](before-production.md).

Durable flows are checkpointed and replica-fenced, but their external side effects remain
at-least-once. Make step bodies and remote triggers idempotent.
