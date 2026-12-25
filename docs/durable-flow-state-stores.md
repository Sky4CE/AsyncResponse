# Durable-flow state stores

[← Back to the documentation index](README.md)

Durable flows keep a small JSON ledger for each run. That ledger is the source of truth for
completed steps, pending waits, run status, optimistic revision, and execution ownership. Choosing
the store is therefore a correctness decision, not just a persistence detail.

**On this page**

- [Choose a store](#choose-a-store)
- [The safety model](#the-safety-model-is-mandatory)
- [Registration and client lifetimes](#registration-and-client-lifetimes)
- [Transactions and replicas](#transactions-and-replicas)
- [Provider examples](#provider-examples)
- [Schema ownership and fail-fast behavior](#schema-ownership-and-fail-fast-behavior)
- [Expiry and cleanup](#expiry-and-cleanup)
- [Custom-store checklist](#custom-store-checklist)

`AddAsyncResponse()` does **not** select storage implicitly. Every application chooses exactly one
store; startup fails fast when the choice is missing. The store callback also owns the common flow
settings, so engine and provider configuration stay together:

```csharp
var connectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithSqlServerChannel(options =>
        options.ConnectionString = connectionString)
    .WithSqlServerTransport(options =>
        options.ConnectionString = connectionString)
    .WithSqlServerDurableFlows(options =>
    {
        options.StateExpiry = TimeSpan.FromDays(14);
        options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1);
        options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(20);
        options.ConnectionString = connectionString;
        options.SchemaName = "dbo";
        options.TableName = "asyncresponse_flow_state";
    });
```

For tests, applications not yet starting flows, and deliberately one-process flows, select the
process-local store:

```csharp
builder.Services
    .AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

The flow API is covered in [durable-flows.md](durable-flows.md). Package option defaults are in
[configuration.md](configuration.md#durable-flow-state-store-package-options). Channel and transport
registrations are in [provider-examples.md](provider-examples.md).

## Choose a store

| Provider | NuGet package | Registration | Clock authority | Best fit |
|---|---|---|---|---|
| In-memory | `AsyncResponse.Core` | `WithInMemoryDurableFlows()` | App (one process) | Tests, development, one process; state is lost on restart |
| SQL Server | `AsyncResponse.DurableFlows.SqlServer` | `WithSqlServerDurableFlows(...)` | Database | Existing SQL Server applications |
| PostgreSQL | `AsyncResponse.DurableFlows.PostgreSQL` | `WithPostgreSqlDurableFlows(...)` | Database | Existing PostgreSQL applications |
| MySQL / MariaDB | `AsyncResponse.DurableFlows.MySql` | `WithMySqlDurableFlows(...)` | Database | Existing MySQL or MariaDB applications |
| SQLite | `AsyncResponse.DurableFlows.Sqlite` | `WithSqliteDurableFlows(...)` | App (single node) | One-node services whose ledgers have to survive a restart; [what it takes for the runs](#sqlite) |
| Oracle | `AsyncResponse.DurableFlows.Oracle` | `WithOracleDurableFlows(...)` | Database | Existing Oracle applications |
| MongoDB | `AsyncResponse.DurableFlows.MongoDB` | `WithMongoDbDurableFlows(...)` | Database | Document-store applications; native TTL cleanup |
| Azure Cosmos DB | `AsyncResponse.DurableFlows.Cosmos` | `WithCosmosDurableFlows(...)` | App — sync worker clocks | Cosmos-native applications; per-item TTL |
| DynamoDB | `AsyncResponse.DurableFlows.DynamoDB` | `WithDynamoDbDurableFlows(...)` | App — sync worker clocks | AWS-native applications; conditional writes and native TTL |
| Entity Framework Core | `AsyncResponse.DurableFlows.EFCore` | `WithEFCoreDurableFlows<TDbContext>()` | App — sync worker clocks | Put the ledger in an existing relational `DbContext` and migration pipeline |
| Application-owned | `AsyncResponse.Core` | `WithDurableFlows<TStore>()` | Your choice | A storage system not covered above |

Prefer the database your application already operates. A separate workflow database is not
required, and the flow store is independent of the response channel and worker transport. The store keeps
the ledgers only: what wakes a run is a job of the worker transport, so runs go on after a restart by themselves
only with a transport that outlives the process as well.

**Clock authority** is who evaluates lease and expiry comparisons. *Database* stores run that math
on the database server's clock, so worker clock skew cannot fence two nodes onto the same lease.
(For MongoDB this includes flow creation, which reads the server clock via the `hello` command.
On a sharded cluster the clock is that of the router, `mongos`, so keep the routers synchronized.
The store therefore needs MongoDB 4.4.2 or newer: the driver refuses servers before 4.4, and 4.4.0
and 4.4.1 do not know `hello`.)
*App* stores (Cosmos, DynamoDB, EFCore) compare against `DateTime.UtcNow` on the worker because
their storage APIs offer no usable server-clock expression — a deliberate, documented trade-off in
each store's source. Multi-node deployments on an app-clock store must keep worker clocks
NTP-synchronized well inside `ExecutionLeaseDuration`; if you cannot guarantee that, prefer a
database-clock store. SQLite and in-memory are single-node by nature, so the app clock is exact
there.

## The safety model is mandatory

There is one `IFlowStateStore` contract. Every implementation must provide the atomic operations
below; the three members with a default body are optional to override but part of the contract:

```csharp
public interface IFlowStateStore
{
    // Optional (default: no-op). Deterministic, I/O-free checks run before a start is published.
    void ValidateCreate(string flowId, FlowState state, TimeSpan ttl) { }

    Task<bool> TryCreateAsync(
        string flowId, FlowState state, TimeSpan ttl,
        CancellationToken cancellationToken = default);

    Task<FlowState?> LoadAsync(
        string flowId,
        CancellationToken cancellationToken = default);

    // Optional (default: LoadAsync). See invariant 7.
    Task<FlowState?> LoadCurrentAsync(
        string flowId,
        CancellationToken cancellationToken = default);

    Task<bool> TryUpdateAsync(
        string flowId, FlowState state, long expectedRevision, TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default);

    Task<bool> TryAcquireLeaseAsync(
        string flowId, string leaseId, TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    Task<bool> TryRenewLeaseAsync(
        string flowId, string leaseId, TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    Task ReleaseLeaseAsync(
        string flowId, string leaseId,
        CancellationToken cancellationToken = default);

    // Optional (default: null, "this store cannot report leases"). See invariant 6.
    Task<FlowLeaseObservation?> ObserveLeaseAsync(
        string flowId,
        CancellationToken cancellationToken = default);

    Task<bool> TryDeleteAsync(
        string flowId,
        CancellationToken cancellationToken = default);
}
```

The required invariants are:

1. `TryCreateAsync` is insert-if-absent. An expired record may be replaced, but two callers can
   never both create the same live `flowId`. New ledgers start at revision `0`.
2. `TryUpdateAsync` is compare-and-swap. It succeeds only when the stored revision equals
   `expectedRevision`, and the new state revision is exactly `expectedRevision + 1`.
3. When an update supplies `leaseId`, the same unexpired lease must still own the ledger. A stale
   executor therefore cannot checkpoint after another replica takes over.
4. Acquire succeeds only for an unowned or expired lease, or for the id that already owns it: the engine
   repeats an acquire whose answer was lost. Renew succeeds only for the current,
   unexpired owner. Release never clears another owner's lease.
5. Loads treat expired records as absent (`null`). A record that is present but cannot be trusted
   — malformed JSON, an unrecognized schema version, a revision inside the JSON that disagrees
   with the stored one, a flow id inside the JSON that is not the key — is **not** absent: it
   throws `FlowStateUnreadableException`, because callers acknowledge a wake-up on `null` and an
   acknowledged wake-up strands the run that is still in the table. For the same reason `null`
   must be authoritative: a store whose plain reads can miss a present record confirms the
   absence before reporting it, and throws when it cannot.
6. `ObserveLeaseAsync` reports the lease **as persisted** — owner and absolute UTC expiry — without
   judging whether it has lapsed: an expired lease nobody has re-acquired is still reported, a
   ledger nobody holds (or an absent one) is `FlowLeaseObservation.Unheld`, and `null` means only
   "this store cannot report leases". Every built-in store implements it. See
   [Lease contention and deployments that change the lease duration](#lease-contention-and-deployments-that-change-the-lease-duration).
7. `LoadCurrentAsync` reflects every write the store acknowledged before the call, including
   another process's. The engine uses it wherever a load's answer lets it acknowledge a delivery
   **without writing** — where no revision or lease fence would correct a stale read: a recovered
   response that matched no pending step or found the run finished, a failure signal that did not
   fail the run, a wake-up of a run that does not read `Running`, `ResumeAsync` and `SuspendAsync`, the read-back after a
   start's create found an existing ledger, a re-attaching step checking whether recovery already
   completed it, settling whether a cancelled checkpoint committed, **every** read a parent makes
   of the child flow it awaits (it memoizes that outcome under fences that cover only itself),
   a parked child's ancestor walk before it stops, and every awaited step waiting for its response,
   one minute into the wait and then at gaps of up to 15 minutes. Finished statuses need it too: after a finished
   run's ledger is deleted and its id reused, an older copy shows the *previous* run. The default
   (`LoadAsync`) is right for a backend whose reads cannot return an older copy of a present
   record; a store that cannot deliver the guarantee on some backend configuration should refuse
   that configuration at provisioning, as the Cosmos DB store does.

**Every member has to end by itself**, with an exception where the backend does not answer. The engine
puts a time limit on the renewal and the release of the lease only. A load or a checkpoint that never
returns keeps its execution open for as long as the process lives, and the renewals that go on beside it
keep every other replica from taking the run over. The built-in stores rely on their driver's command
timeout, or bring a limit of their own; do not set `Command Timeout=0` in their connection strings.

**A failure has to say whether the backend is away.** The engine waits for a store that is down and repeats what
failed, for `MaxLeaseContentionWait` (1 hour) at most
([what happens when things die](durable-flows.md#what-happens-when-things-die)). Any other failure ends the
attempt, and the wait of a flow as soon as its lease is over. The built-in stores know their driver's errors. For a
store of your own, or a decorator, the engine goes by the exception or anything inside it: a `TimeoutException`, a
`SocketException`, an `IOException`, or a `DbException` whose `IsTransient` is true is an outage. Wrap what your
client throws into one of these where it is none.

Decorators around a store must forward `LoadCurrentAsync` and `ObserveLeaseAsync` — the interface
defaults silently downgrade the inner store. There is no weaker compatibility path and no
process-local fallback for an incomplete custom store, so single-node tests and multi-replica
production share one correctness model. The in-memory store satisfies the same contract inside one
process; it cannot make state survive or coordinate a different process.

Fencing prevents two healthy workers from checkpointing one run concurrently. It does not make an
external side effect and the following checkpoint one transaction; steps and triggers must still be
idempotent.

### Initial-state preflight

`IDurableFlows.StartAsync` calls `ValidateCreate` before publishing the start job. Every bundled
store checks the same deterministic state and size constraints as its create path without
contacting the database (Cosmos DB measures the complete escaped document), so an oversized initial
ledger fails the start with `FlowStateTooLargeException` and nothing enqueued. The preflight is not
a reservation: transient faults belong in the real write, the published job still creates the
ledger if the starter crashes or its own write fails transiently, and `TryCreateAsync` must enforce
the same validation for callers that bypass the starter. A deterministic size or argument error
from the starter's post-publish write is propagated even when a custom store did not preflight it.

### Lease contention and deployments that change the lease duration

A wake-up that finds the execution lease held cannot tell, from the failed acquire alone, whether
the holder is executing or died inside its unexpired lease window. Acknowledging it in the second
case drops the run's only wake-up, so the engine acknowledges a contended wake-up as a duplicate
**only on evidence from the store**, never because its own lease window elapsed:

- it records the first `ObserveLeaseAsync` result and keeps polling, every
  `ExecutionLeaseRenewInterval` or 2 seconds, whichever is shorter;
- a later observation with a **different owner**, or the **same owner and a later expiry**, can
  only have been written by a worker that acquired or renewed the lease meanwhile — a live holder.
  When that holder is driven by a *different* job, its own unacknowledged job covers the run, and
  the wake-up is acknowledged, typically within one renewal interval. When the lease records
  **this delivery's own job** (a broker in-flight ceiling lapsed under the running handler), the
  delivery is the last copy of the wake-up. A transport with delayed delivery does not wait for that proof:
  the job is published again at the first look, to come back one renewal interval past the lease, whether its
  holder lives or not. Where nothing can take the message back for the holder (an SQS FIFO queue, Google Pub/Sub
  with a `DeadLetterPolicy`), the job is published anew from its second delivery on. The copy carries a later
  `NotBeforeUtc` than the message it replaces, and a process acknowledges a message without a word when it has
  published a later copy of it already: an acknowledgement that the broker did not carry out leaves no second chain
  of copies. Elsewhere it is handed back at once with
  `DurableFlowLeaseContendedException` (`IsHeldByOwnJob`), for the transport to look at again later — see
  [what happens when things die](durable-flows.md#what-happens-when-things-die). All of this holds for a run
  that is `Suspended`, too, for as long as an execution has it: the run may be let go before that execution
  has noticed. A lease or job that carries no job identity cannot be told apart and is acknowledged as a duplicate;
- an observation that **never changes** is a dead holder's lease. The wake-up waits for the
  *persisted* expiry, then acquires the lease and executes from the last checkpoint;
- if neither happens within one local lease window past the persisted expiry (a store clock far
  from this host's, or a store that reports a lease it will not hand over), the wake-up fails with
  `DurableFlowLeaseContendedException` and the worker transport redelivers it;
- the persisted expiry can extend the wait at most `DurableFlowOptions.MaxLeaseContentionWait`
  (default 1 hour) past the moment the wake-up started waiting, so a store clock far ahead of this
  host (or a shifted expiry column) cannot keep the delivery waiting indefinitely.
  Past the budget the wake-up fails the same way and is redelivered. This host's own lease window
  (`ExecutionLeaseDuration + ExecutionLeaseRenewInterval`) is always waited, whatever the budget.

This is what makes **changing `ExecutionLeaseDuration` between deployments safe**: the wait is
bounded by the lease the previous deployment actually wrote, not by the new configuration, so a
successor configured with a 30-second lease that meets a crashed owner's 10-minute lease waits out
the 10 minutes. A deployment that issues leases longer than `MaxLeaseContentionWait` should raise
that budget in step; otherwise a wake-up behind such a lease is handed back at the budget and
spends delivery attempts until the lease lapses.

On a broker that counts every delivery and lets nobody set the count back (NATS, SQS, Azure Service
Bus, Google Pub/Sub with a `DeadLetterPolicy`), a wake-up that has been delivered before does not wait like
this for a dead holder's lease, one that has not been renewed for longer than `ExecutionLeaseRenewInterval`.
It is published anew and acknowledged, and the fresh message waits in its place: otherwise a job that kills
one process after the other would use up the delivery attempts of every flow that waits meanwhile.

**A run that gets no further keeps its message.** Every fresh message begins with a delivery count of one,
and with one after the other a flow whose own code ends the process would never reach the limit of its
transport. So the ledger has the number of executions in a row that have led nowhere
(`FlowState.AttemptsWithoutProgress`). A step, timer or child flow that completes, or a value stored under a
new key, takes it back to none. An execution that takes up a wait again which an earlier one began does not
count, unless flow code goes on without what it waited for. From the fifth on nothing is published anew: the
deliveries count, and the limit ends the run, after about nine executions where five deliveries are allowed.
The one exception is a wait that has lasted until it is
[handed over](timers-and-scheduling.md#timers-that-wait-in-process): a run that goes round does not get there.
Until such a run gets further, the crashes of others count for it as well. A host that does not know the
number (an older version during a rolling deploy) drops it when it writes the ledger, and counting starts over.

Two operational consequences:

- the handler of a contended wake-up can stay parked for as long as the longest lease still
  persisted, up to `MaxLeaseContentionWait`. Transports redeliver a job whose visibility or lock
  lapses meanwhile; the extra delivery waits the same way and the first one to acquire the lease
  wins;
- an application-owned store that leaves `ObserveLeaseAsync` at its default gives the engine no
  evidence. It still takes over a dead holder's lease inside its own lease window, but a wake-up
  that stays contended through that window is **never acknowledged**: it throws
  `DurableFlowLeaseContendedException`, so duplicates of a long-running execution burn transport
  delivery attempts and can dead-letter. Implement the method — it is one read of two columns.

### When a renewal fails

The holder renews its lease every `ExecutionLeaseRenewInterval` (20 s) for as long as it runs. A renewal
that gets no answer counts as failed after a third of `ExecutionLeaseDuration`, or after half the time that
the lease has left if that is less, but not under a second. One that has failed is made again, after a pause
that grows, up to the interval or half of the time that is left, so that another try always comes before the
end of the lease. While a flow only waits, a lease that has run out all the same is asked for again every
few seconds, for up to `MaxLeaseContentionWait`.

## Registration and client lifetimes

Built-in provider packages register their store as a singleton. Provisioning metadata is cached
once per process, and expensive control-plane calls are not repeated for every flow execution.

Provider packages reuse an application-registered client when present, including
`NpgsqlDataSource`, `IMongoDatabase`/`IMongoClient`, `CosmosClient`, and `IAmazonDynamoDB`. Otherwise
they create and own a client from the configured options. They do not expose that internally
created client as an unrelated bare DI service.

`WithDurableFlows<TStore>()` uses a scoped default for an application-owned store, so it can take scoped
services. Its members are called concurrently, though, and while flow code runs: open a connection or a
context **per call** (EF Core: `IDbContextFactory<TContext>`) instead of holding the scope's `DbContext`,
which allows one operation at a time and which a flow's own steps may be using. The one call that comes
at any moment, the lease renewal, always goes through an instance from a scope of its own (a
singleton store is asked directly). What still overlaps on the execution's instance is a ledger look during
an awaited step and a call the engine has stopped waiting for.

To use another lifetime or a factory, register `TStore` **before** the call: the extension forwards `IFlowStateStore` to your
registration and mirrors its lifetime as seen at that point in the chain. A registration added or
re-lifetimed afterwards leaves the forward stale (worst case a scoped forward to a singleton store,
which the first execution scope disposes); startup compares the two and fails fast with the fix.

Register exactly one durable-flow store. Startup validation rejects both missing and multiple store
selections.

## Transactions and replicas

This section is about the SQL and EF Core stores.

**They never join your transaction.** Every connection such a store opens stays outside the ambient
`System.Transactions` transaction (`TransactionScope`), whatever the connection string says about
enlisting. The ledger is the engine's own record: a checkpoint is durable as soon as it is written, a
scope that rolls back does not undo it, and a statement of the store that fails does not abort your
transaction. `StartAsync` may be called inside a scope: what can join the transaction there is the start
job, never the ledger (see
[Starting a flow inside a transaction](durable-flows.md#starting-a-flow-inside-a-transaction)). Two
things follow for everything else:

- in flow code, open a scope inside a step, around that step's own writes, never around the step itself:
  a completed step stays completed when a scope around it rolls back;
- a store call inside a scope (`GetStateAsync`, for example) uses a connection of its own next to yours,
  so a pool limited to a single connection is not enough there.

On SQL Server the stores also run at READ COMMITTED whatever isolation level a pooled session was left
with, so transactions of yours that use Snapshot or Serializable may share the connection string. The
SQL Server store sets the level inside its own statements; the EF Core store needs one more round trip
per operation for it. The PostgreSQL store does the same, without a round trip more, where
`default_transaction_isolation` is raised for the role, for the database or in the connection string. The
EF Core store puts each of its writes into a READ COMMITTED transaction there, which costs one more round
trip. Both ask for the setting once: a level that is raised while a host runs is noticed after its restart,
and until then checkpoints of different runs may refuse each other (`40001`), which costs a pause and a warning.

**A connection that fails for a moment costs no call.** When a connection is closed at its start (by a proxy
whose server is away, by a server that has just restarted) the PostgreSQL and SQL Server stores open another:
up to five attempts in quick succession. They do the same when one is lost under a load or a lease call. A create,
a checkpoint or a delete that was already sent they do not repeat: nobody knows then whether it was applied.

**Point the store at the writer.** A load that finds no ledger means "no such flow", and the engine
acknowledges the run's wake-up on that answer. A replica that has not applied the ledger yet would strand
the run with it. Give the store a connection that reads and writes on one primary:

- **PostgreSQL:** with several hosts in the connection string, or a registered
  `NpgsqlMultiHostDataSource`, the store opens the primary by itself. A single host name must not stand
  for a load balancer over standbys.
- **MySQL and MariaDB:** name one host: the writer, or an address that moves with it (a cluster's writer
  endpoint, a proxy, a DNS name). A list (`Server=a,b`) is **refused when the host starts**, whatever
  `Load Balance` says: MySqlConnector does not tell a writer from a replica, goes on to the next host when
  one is away for a moment, and stays there. Several routers or proxies in front of one writer need one
  name as well; a DNS name with all their addresses will do, since MySqlConnector tries each. On a Galera
  cluster the other nodes apply a write a moment later: use one node for the store, or run the cluster with
  `wsrep_sync_wait = 7`. On an InnoDB Cluster (group replication) of MySQL 8.0 set
  `group_replication_consistency = BEFORE_ON_PRIMARY_FAILOVER`, the default since 8.4: without it a newly
  elected primary answers before it has applied everything the old one had committed. Do not put the store
  behind a proxy that sends reads elsewhere.
- **SQL Server:** no `ApplicationIntent=ReadOnly`. **Oracle:** the primary's service, not a standby's.
- **EF Core:** a context that no interceptor or configuration routes to a read replica.

**A server that takes no writes cannot say "no such flow".** After a failover behind one address, pooled
connections may still lead to the former primary, which is a standby now: it refuses every write and
answers every read. The stores therefore believe "there is none", and what they see of a run's lease, only
from a server that takes writes. From any other the operation fails with an error that says so, the engine
tries again after 10 seconds, and the pool is emptied (at most every 10 seconds), so that the next connection goes
where the address leads by then. A write that is refused as read-only empties the pool as well, and so does
a Galera node that has dropped out of its cluster. Every relational store does this but SQLite, which has no
second server. Two things to know:

- MySQL and MariaDB: a server with `read_only = ON` counts as a replica, even for an account that may
  write there. Turn the setting off on the primary. PostgreSQL: so does a role that is read-only by its own
  setting (`default_transaction_read_only = on`), also on the primary. A page that only shows runs needs
  another way to be safe, such as a role with `SELECT` alone.
- EF Core: SQL Server, PostgreSQL, MySQL and Oracle are recognised by their provider's name. On PostgreSQL
  the store has the server end the refused session, which empties its pool also where a data source owns
  that. With a database per tenant each has its own pool, and each is emptied by its own refusal.

## Provider examples

Every provider has a complete registration example below. The examples use an in-memory channel and
transport so the state-store choice is easy to see. **Do not deploy them like that:** with the in-memory transport
every run that is in flight at a deploy or a crash stays `Running` and stands still until
`ResumeAsync(flowId)`, whatever the store is, and startup warns about it. Replace those two calls with the
channel and transport that fit your deployment ([provider examples](provider-examples.md)).

### In-memory

No additional package is required. This store implements the full atomic contract, but only inside
one process and only for that process's lifetime.

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithInMemoryDurableFlows();
```

### SQL Server

```csharp
var connectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithSqlServerDurableFlows(options =>
    {
        options.ConnectionString = connectionString;
        options.SchemaName = "dbo";
        options.TableName = "asyncresponse_flow_state";
        options.AutoCreateSchema = true; // set false after deploying your own migration
    });
```

The connection string must name an existing database. Automatic provisioning creates the schema,
table, and expiry index, not the database itself. (What happens when a table is there without the index is
[below](#schema-ownership-and-fail-fast-behavior).)

The store opens its connections from a pool of its own, so `Max Pool Size` counts for that one separately, and
`Min Pool Size` not at all. After an outage it is back as soon as the server is: for up to a minute it then takes
connections from a second pool, while SqlClient's first one still repeats the old error. A login that the server
refuses, with a password that has been changed for example, is tried again after 5 seconds at first and once a minute
in the end, because each attempt may count towards a lock-out. A connection string that sets
`Pool Blocking Period` to `AlwaysBlock` or `NeverBlock` is used as it is instead.

The ledger column (`state_json`) can be encrypted with
Always Encrypted, if you create the table yourself and set `Column Encryption Setting=Enabled` in the
connection string. The store then cannot read the ledger as a stream, and one of 16 MB takes about ten
seconds to load. With `AutoCreateSchema = false` this is the table to create:

```sql
CREATE TABLE dbo.asyncresponse_flow_state (
    flow_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
    state_json nvarchar(max) NOT NULL,
    expires_at_utc datetime2 NOT NULL,
    updated_at_utc datetime2 NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    lease_id nvarchar(64) NULL,
    lease_expires_at_utc datetime2 NULL
);
CREATE INDEX asyncresponse_flow_state_expires_idx ON dbo.asyncresponse_flow_state (expires_at_utc);
```

The binary collation and the primary key on `flow_id` alone are required, and so is the full precision
of `datetime2`. Wider `nvarchar` columns are fine. Once the table exists, the login needs only data
rights on it, with `AutoCreateSchema = true` too (see
[Rights of the runtime login](sqlserver.md#rights-of-the-runtime-login)).

The store asks the server itself (`@@ROWCOUNT`) how many rows a statement changed. So a trigger of yours on
the table does not disturb it, nor do sessions that start with NOCOUNT on (`sp_configure 'user options',
512`).

### PostgreSQL

The store can build its own data source from `options.ConnectionString`. Reusing one application-wide
`NpgsqlDataSource` also lets the PostgreSQL channel, transport, and flow store share the same pool:

```csharp
using Npgsql;

var connectionString = builder.Configuration.GetConnectionString("PostgreSQL")
    ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithPostgreSqlDurableFlows(options =>
    {
        options.SchemaName = "public";
        options.TableName = "asyncresponse_flow_state";
        options.AutoCreateSchema = true; // set false after deploying your own migration
    });
```

Without the shared data source, set `options.ConnectionString = connectionString` in
`WithPostgreSqlDurableFlows(...)` instead. Beside a registered data source that option is not used, and the store
logs a warning. If the ledgers are to have a database of their own all the same, register the store yourself, ahead
of `WithPostgreSqlDurableFlows(...)`:

```csharp
builder.Services.AddSingleton(services => new PostgreSqlFlowStateStore(
    NpgsqlDataSource.Create(ledgerConnectionString),
    services.GetRequiredService<IOptions<PostgreSqlDurableFlowOptions>>(),
    ownsDataSource: true,
    services.GetService<ILogger<PostgreSqlFlowStateStore>>()));
```

With `AutoCreateSchema = false` this is the table to create:

```sql
CREATE TABLE public.asyncresponse_flow_state (
    flow_id text NOT NULL PRIMARY KEY,
    state_json text NOT NULL,
    expires_at_utc timestamptz NOT NULL,
    updated_at_utc timestamptz NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    lease_id text NULL,
    lease_expires_at_utc timestamptz NULL
);
CREATE INDEX asyncresponse_flow_state_expires_idx ON public.asyncresponse_flow_state (expires_at_utc);
```

`flow_id` and `lease_id` may also be `character varying` of at least 400 and 64 characters, which is
what the EF Core mapping creates, so a table can move from that store to this one. `state_json` must be
`text`, not `jsonb` ([why](#schema-ownership-and-fail-fast-behavior)).

The role needs `USAGE` on the schema and `SELECT`, `INSERT`, `UPDATE`, `DELETE` on the table. That is
enough with `AutoCreateSchema = true` too once the table exists: the store looks first and runs DDL only
for what is missing. To create the table it needs `CREATE` on the schema, and `CREATE` on the database only if
the schema does not exist either.

### MySQL or MariaDB

```csharp
var connectionString = builder.Configuration.GetConnectionString("MySql")
    ?? throw new InvalidOperationException("ConnectionStrings:MySql is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithMySqlDurableFlows(options =>
    {
        options.ConnectionString = connectionString;
        options.TableName = "asyncresponse_flow_state";
        options.AutoCreateSchema = true;
    });
```

With `AutoCreateSchema = false` the table is yours to provision. Two properties of it are
load-bearing, and the store verifies both [at startup](#schema-ownership-and-fail-fast-behavior) rather
than letting them fail silently later:

```sql
CREATE TABLE asyncresponse_flow_state (
    -- Binary collation: the default folds case, which makes two flow ids the library treats as
    -- distinct collide on the key.
    flow_id varchar(400) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    -- utf8mb4 here too: the ledger JSON embeds the same arbitrary text as flow ids, and a
    -- narrower inherited charset truncates or rejects non-Latin state. The store verifies this.
    state_json longtext CHARACTER SET utf8mb4 NOT NULL,
    expires_at_utc datetime(6) NOT NULL,
    updated_at_utc datetime(6) NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    lease_id varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    lease_expires_at_utc datetime(6) NULL,
    INDEX asyncresponse_flow_state_expires_idx (expires_at_utc)
);
```

The **primary key on the whole of `flow_id`** is the one to keep if you change anything: starting a
flow is an insert-if-absent, and the store learns that a ledger already exists from MySQL's
duplicate-key error. Without that key nothing reports the duplicate, so two concurrent starts of the
same flow id both succeed and the flow runs twice. Any single-column unique index does the job; a
composite one does not, and neither does a **prefix** key (`UNIQUE (flow_id(100))`) — a common way
to fit an index under MySQL's key-length limit, but it constrains only the first *n* characters, so
two distinct ids sharing that prefix collide and the second flow never starts. Startup verification
refuses all three, along with columns too narrow or too coarse to hold what the store writes. A
duplicate-key error (`1062`) is confirmed as "this flow id exists" on the connection the create
already holds, so concurrent identical starts never need a second pooled connection.

The connection string must not set `UseAffectedRows=true`: it turns MySqlConnector's row counts
from rows *matched* into rows *changed*, and an UPDATE that rewrites identical values (a lease
renewal landing in the same microsecond) would read as a lost lease. The store refuses it from the
string alone, **when the host starts** — not on the first operation, by which time `StartAsync` has
already published and returned an id for a run that can never execute. A list of hosts is refused the same
way ([why](#transactions-and-replicas)).

Two settings of the server fail the host start too, because no ledger can be kept under them:

- `autocommit = 0`, in the server's configuration or its `init_connect`: the store writes with single
  statements, and none of them would ever be committed;
- a `sql_mode` and a connection string that disagree about the backslash: with `NO_BACKSLASH_ESCAPES` the
  string needs `No Backslash Escapes=true`, without it the string must not have that option.

A table that a build from before mid-August 2026 created on a server whose default character set is
not `utf8mb4` still has `state_json` in that character set. With `AutoCreateSchema = true` the store
converts the column once, at its first operation. The `ALTER TABLE` copies the table and blocks its
writes meanwhile (the store allows it an hour), so on a large table run it by hand before the rollout:
`ALTER TABLE asyncresponse_flow_state MODIFY state_json longtext CHARACTER SET utf8mb4 NOT NULL;`

**Ledger size.** A MySQL write is limited not by `longtext` (4 GB) but by the server's
`max_allowed_packet` — 4 MB on MySQL 5.7, 16 MB on MariaDB, 64 MB on MySQL 8.0 — which the whole
statement must fit, with the ledger's quotes and backslashes escaped (doubled; only the quotes when
the connection string sets `No Backslash Escapes=true`). The store reads `@@max_allowed_packet` once
per process: at host start, which waits at most five seconds for it, or else when the store first
verifies its table. From then on it refuses a ledger whose escaped size exceeds the packet, less
64 KiB, with a `FlowStateTooLargeException` that names `max_allowed_packet` — in addition to
`MaxStateBytes` when you set one — instead of the server's opaque "packet bigger than
'max_allowed_packet'" error, which the executor would retry into the dead-letter queue. A limit that it
could not read, or that is lower by now, it learns from the first large ledger that the server does not
take. If a ledger outgrows it, raise the server variable and restart every process that uses the store, or
keep large payloads out of flow state.

### SQLite

> The store sets `PRAGMA journal_mode=WAL` when it auto-creates the schema: concurrent flow
> executors on one node are exactly the workload WAL exists for (readers never block behind a
> writer). The mode persists in the database file. If you provision the database yourself
> (`AutoCreateSchema = false`) — or host the EF Core store on SQLite — run the pragma once when
> creating the file.

SQLite keeps the ledgers over a restart without a separate server; the file remains local to one host. The runs go on
by themselves after that only if the worker transport outlives the process as well, and every transport that does
needs a server. So on one node:

- run a server for the transport next to the service (PostgreSQL, Redis or NATS on the same machine will do), or
- keep the ids of the runs you start, and when the service starts call `ResumeAsync` for each whose
  `GetStateAsync` still reads `Running`. Without either, a run that was in flight stands still.

SQLite creates the file, but never the folder it is in. A folder that does not exist, because a volume was not
mounted for example, fails the host start.

The store opens a connection for every operation, so the connection string has to name a database that
two connections share. `Data Source=:memory:` is refused when the host starts: every connection would get
an empty database of its own. For a test in memory use
`Data Source=a-name;Mode=Memory;Cache=Shared`, and keep one connection to it open for as long as the runs
are needed: SQLite drops the database with the last one.

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithSqliteDurableFlows(options =>
    {
        options.ConnectionString = "Data Source=asyncresponse-flow-state.db";
        options.TableName = "asyncresponse_flow_state";
    });
```

With `AutoCreateSchema = false` the table is yours to provision. Two properties of it are
load-bearing, and the store verifies both — by SQLite **affinity**, not exact spelling, so any
declaration that behaves like this passes — rather than letting them fail silently later:

```sql
CREATE TABLE asyncresponse_flow_state (
    flow_id TEXT NOT NULL PRIMARY KEY,
    state_json TEXT NOT NULL,
    expires_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT NULL,
    lease_expires_at_utc TEXT NULL
);
CREATE INDEX asyncresponse_flow_state_expires_idx ON asyncresponse_flow_state (expires_at_utc);
```

`flow_id` must also keep SQLite's default **BINARY** collation. `COLLATE NOCASE` (on the column or
the primary key) folds `Order-A1` and `order-a1` onto one row, so two distinct runs share a ledger
and each overwrites the other's checkpoints. `PRAGMA table_info` does not report a collation, so the
store parses the stored `CREATE TABLE` text and refuses a folding one at startup.

The **primary key on `flow_id` alone** is the one to keep if you change anything: starting a flow
targets `ON CONFLICT(flow_id)`, which needs a uniqueness constraint on exactly that column.
**`TEXT` affinity on `expires_at_utc` and `lease_expires_at_utc`** matters just as much: expiry and
lease fencing compare the stored ISO-8601 strings lexicographically, and a numeric affinity
silently coerces digit-only values and breaks that ordering.

Verification runs while the host starts. An absent database or table is assumed not yet migrated and
re-checked by each operation until it is there; a present table with the wrong shape — a missing
column, a mismatched affinity or nullability, no single-column primary key, or an extra `NOT NULL`
column with no default — throws with the fix.

### Oracle

```csharp
var connectionString = builder.Configuration.GetConnectionString("Oracle")
    ?? throw new InvalidOperationException("ConnectionStrings:Oracle is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithOracleDurableFlows(options =>
    {
        options.ConnectionString = connectionString;
        options.TableName = "ASYNCRESPONSE_FLOW_STATE";
        options.AutoCreateSchema = true;
    });
```

With `AutoCreateSchema = false` this is the table to create:

```sql
CREATE TABLE ASYNCRESPONSE_FLOW_STATE (
    flow_id NVARCHAR2(400) NOT NULL PRIMARY KEY,
    state_json NCLOB NOT NULL,
    expires_at_utc TIMESTAMP(6) NOT NULL,
    updated_at_utc TIMESTAMP(6) NOT NULL,
    revision NUMBER(19) DEFAULT 0 NOT NULL,
    lease_id NVARCHAR2(64) NULL,
    lease_expires_at_utc TIMESTAMP(6) NULL
);
CREATE INDEX ASYNCRESPONSE_FLOW_STATE_EXPIRES_IDX ON ASYNCRESPONSE_FLOW_STATE (expires_at_utc);
```

The national character types are required (`VARCHAR2` and `CLOB` cannot hold every character on every
database), and so is an enabled unique key on `flow_id` alone. Wider and more precise columns are fine.
`TableName` may also be a synonym, private or public, for a table in another schema; the store then
creates no table of its own. The store looks first and runs DDL only for what is missing, so a user with
`SELECT`, `INSERT`, `UPDATE` and `DELETE` alone can use a finished table with `AutoCreateSchema = true`
too. (`READ` in place of `SELECT` is not enough: the store locks a row before it changes it.) The store
writes the name without quotes, so it has to begin with a letter and may not be a reserved word of
Oracle's SQL (`SESSION`, `ORDER`, …). The host start refuses any other.

Oracle waits for a locked row without a limit, and ODP.NET can only ask it to stop, with a signal that
port forwarders, proxies and firewalls may drop and that a server which is gone does not answer. The
store therefore keeps limits of its own, so that an edit somebody has not committed, or a dead
connection, does not hold a worker for good:

| Limit | Default | What ends then |
|---|---|---|
| The wait for a run's locked row | 25 seconds | The checkpoint, lease change or delete fails with `ORA-30006`; nothing of it is applied later, and the engine tries again for as long as the lease lasts. (The prune does not wait: it leaves a locked row for the next time) |
| A command | 30 seconds | The driver asks the server to stop (`ORA-01013`) |
| An operation, its connection included | 55 seconds | The store stops waiting for the driver and throws a `TimeoutException`; the connection goes back to the pool when the driver is done with it |
| One attempt to renew a run's lease, its connection included | A third of the lease | The same, and the engine tries again on another connection while the lease still runs |

To use others set `OracleConfiguration.CommandTimeout` before the first connection; it applies to every
ODP.NET command of the process. The first limit is 5 seconds less than that. The third one is the
connection string's `Connection Timeout` (15 by default), the command timeout and 10 seconds more. In an
attempt to renew a lease the others are shortened to fit. The check at first use and an index build have
longer.

The store needs Oracle Database 19c or later, as its client library does, and is tested with Free 23 only.
Startup rejects a `TableName` that collides with its own derived index name (a 128-character name already
ending `_EXPIRES_IDX`), since tables and indexes share one namespace and the collision would silently leave the
expiry index uncreated.

Give the store its own connection string, one no other component runs `ALTER SESSION` on. The
startup check that refuses linguistic comparison (`NLS_COMP=LINGUISTIC` with a folding `NLS_SORT`)
reads one pooled session, and ODP.NET returns pooled sessions with their altered NLS state intact,
so a component sharing the pool could later lend the store a session whose `flow_id =` predicates
fold case. A distinct connection string gets its own pool. Leave the isolation level of the store's user at
READ COMMITTED, Oracle's default, too: where a logon trigger sets SERIALIZABLE, Oracle refuses a change that
meets another one of the same run (`ORA-08177`), and the store has to repeat it.

### MongoDB

```csharp
var connectionString = builder.Configuration.GetConnectionString("MongoDB")
    ?? throw new InvalidOperationException("ConnectionStrings:MongoDB is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithMongoDbDurableFlows(options =>
    {
        options.ConnectionString = connectionString;
        options.DatabaseName = "orders";
        options.CollectionName = "asyncresponse_flow_state";
        options.AutoCreateIndexes = true;
    });
```

If the application already registers `IMongoDatabase`, the store reuses it and only
`CollectionName` is needed; with a registered `IMongoClient`, configure `DatabaseName`. A `ConnectionString`
beside either has no effect, and the store says so in a warning. By default
the store also claims its collection in the reserved `asyncresponse_ownership` collection, so
another AsyncResponse component misconfigured onto the same collection is refused
([ownership ledger](configuration.md#mongodb-ownership-ledger), `UseOwnershipLedger`).

**Read and write concerns are pinned, whatever the registered connection says:**

- Ledger reads go to the **primary**. A `readPreference=secondaryPreferred` connection would
  otherwise read a lagging secondary, where a stale revision replays a checkpointed step and a
  not-yet-replicated ledger reads as absent — the one answer that acknowledges a wake-up.
- Ledger writes (creates, checkpoints, lease acquire/renew/release, deletes) use `w: "majority"`.
  Under an inherited `w=1` a failover can roll back the lease a worker executes under or the step
  result it just recorded. The majority write is **bounded**: an inherited `wtimeoutMS` (and
  `journal`) is kept, otherwise the store applies a 10 s `wtimeout`, so a primary-secondary-arbiter
  set with its secondary down fails writes instead of blocking them. A lapsed `wtimeout` fails the
  write as retriable even though the primary applied it; the revision and lease fences make the
  retry safe. Restore the secondary (or remove the arbiter) rather than lowering the write concern.
- Index creation (`AutoCreateIndexes = true`) uses `w: 1`: under `w: "majority"` even a
  `createIndexes` with nothing to build waits for majority acknowledgement, so a host started while
  the set could not reach a majority failed every operation — reads included — until it recovered.
  Index DDL is idempotent; a build a failover rolled back reruns at the next start.
- Ordinary loads keep the registered read concern — primary reads see every write the store
  acknowledged, and the fences reject whatever a stale read would decide. `LoadCurrentAsync`
  (invariant 7 above) reads with **`linearizable`** read concern instead, because a primary deposed
  by a partition can still serve reads until it notices, and only a linearizable read refuses
  there. A plain `LoadAsync` that finds **no** live ledger repeats the read the same way before
  answering "absent"; a load that finds its ledger costs nothing extra.
- Linearizable reads are bounded by `maxTimeMS` (10 s): on a degraded set they fail rather than
  block, and the engine asks again (`IDurableFlows.ResumeAsync` surfaces the failure to its
  caller; a re-attach check falls through to the normal wait). A standalone server, or a
  Mongo-compatible service that refuses the `linearizable` level itself, gets the plain read from
  the first refusal on; a timeout, step-down, or recovering node is never mistaken for such a
  refusal.

**Every call has a time limit of its own.** The MongoDB driver waits for a reply without one unless you
configure it (`socketTimeoutMS`). On a connection that a firewall dropped without a reset, a call would last
until the operating system gives up, about 15 minutes on Linux. So the store gives a read up after 30 seconds,
and a write after 30 seconds plus its `wtimeout`, with a `TimeoutException`, and the driver drops the connection
with it. What becomes of a write that was given up is unknown; its revision and lease keep a late one from
harming the run. A checkpoint that is given up is tried again for as long as the run's lease lasts. After that the
delivery is repeated and goes on from the ledger as it is then, and a step whose result was not stored runs again. The first
use waits 30 seconds for the TTL index too. A build that takes longer goes on in the background, and so do the
flows; expired ledgers stay until it is done.

**Amazon DocumentDB is not supported.** The store compares every expiry and lease with the server's clock inside
the query (`$expr` with `$$NOW`), and its checkpoints and lease writes are pipeline updates with a `$set` stage.
[AWS's list of supported operators](https://docs.aws.amazon.com/documentdb/latest/developerguide/mongo-apis.html)
names `$$NOW` for no engine version, and the `$set` stage from 8.0 on only, not for elastic clusters. A host would
start there, but every load, create and checkpoint would fail. On AWS use the [DynamoDB](#dynamodb) store or a
relational one.

The MongoDB channel and transport apply their own bounded write concerns — see
[transport semantics](transport-semantics.md).

The collection must keep the default **simple** collation. A collection created with a default
collation builds its `_id` index (the flow id) under it, so case- or accent-variant ids would
collide. The store checks the `_id` index on either `AutoCreateIndexes` setting (with `true`, only
when its credentials may list indexes) and refuses a folding collation. The `_id` index cannot be
rebuilt: recreate the collection without a collation and copy the documents.

The ledger's instants are always written as BSON dates, whatever `DateTime` serializer the host
registered globally: expiry and lease filters compare them with `$$NOW`, and the TTL monitor reaps
only dates. A document whose `expires_at_utc` is missing or not a date is refused as unreadable
(`FlowStateUnreadableException`), never read as absent or replaced by a create.

**Hosts that registered a non-date `DateTime` serializer globally** (for example
`BsonSerializer.RegisterSerializer(new DateTimeSerializer(BsonType.String))`, or a `Document` or
`Int64` representation) under older releases may hold ledgers whose `expires_at_utc` is not a
date. The TTL monitor never reaps them and no create replaces them, so every reuse of such an id —
a caller-chosen id or a scheduler occurrence — hits an unreadable ledger: `StartAsync` returns the
id with a warning, the start job fails with `FlowStateUnreadableException` until it is
dead-lettered, and `GetStateAsync` throws. Once no run needs them, delete them (add an `_id`
condition to clear one flow; the exception's reason carries the same command):

```javascript
db.getCollection("asyncresponse_flow_state").deleteMany({ expires_at_utc: { $not: { $type: "date" } } })
```

The ledger's `revision` is always written as a number, whatever format the host registered for
`long`. Under a host-wide string format, earlier releases created ledgers whose revision is text and
then refused every checkpoint after the first. Such a ledger is still read, and its next checkpoint
replaces the text.

With `AutoCreateIndexes = false` the store verifies that the provisioned collection carries a TTL
index on `expires_at_utc` (`createIndex({ expires_at_utc: 1 }, { expireAfterSeconds: 0 })`) and fails
with an actionable error when it is missing — that index is the store's only cleanup mechanism. One with
a `partialFilterExpression` does not count, because it leaves the ledgers that do not match. With either
setting the store refuses a collection without that TTL index but with **another ascending index on
`expires_at_utc` alone**: beside a plain one MongoDB does not take the TTL index, and before 5.0 not beside
one with other options either. Drop that index, which the store does not use.

The collation, the TTL index and the collection's owner are checked **when the host starts**, where a
refusal fails the start, and again at the store's first operation. The host start only reads: the TTL
index and the ownership claim are written at first use. A database that cannot be read within ten
seconds is logged at Warning and left to the first operation, so an unreachable MongoDB does not block
host startup.

### Azure Cosmos DB

```csharp
var connectionString = builder.Configuration.GetConnectionString("Cosmos")
    ?? throw new InvalidOperationException("ConnectionStrings:Cosmos is required.");

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithCosmosDurableFlows(options =>
    {
        options.ConnectionString = connectionString;
        options.DatabaseName = "orders";
        options.ContainerName = "asyncresponse_flow_state";
        options.PartitionKeyPath = "/flowId";
        options.AutoCreateContainer = true;
    });
```

An application-registered `CosmosClient` is reused automatically; omit `ConnectionString` in that
case; the store says so in a warning when both are there. An existing container must already use the
configured partition key, and no other beside it, and have TTL enabled (`DefaultTimeToLive = -1`; a
container created without it has none).

**Index nothing.** The store creates its container without an index on any property: each would be paid for
with every checkpoint and lease renewal, and the store's only query goes by `id`, which is always indexed.
Give a container of your own the same policy (mode `none` is not possible, since TTL needs `consistent`);
that of an existing one can be changed at any time.

```json
{ "indexingMode": "consistent", "automatic": true, "includedPaths": [], "excludedPaths": [{ "path": "/*" }] }
```

**The account, the container and the client are checked when the host starts**, where a refusal fails the
start, and again at the store's first operation. That is where a deploy sees it, because
`IDurableFlows.StartAsync` tolerates store faults after its publish: in a process that never runs the hosted
services, a start on a refused setup returns the id with a warning, and the job fails in the workers until it
is dead-lettered. Refused are an account that does not meet the requirements below, a container with another
partition key or without TTL, with `AutoCreateContainer = false` a missing container, and a `CosmosClient`
whose serializer does not write the ledger's property names. The host start only reads: a missing database or
container is created at the first operation. An account or container that cannot be read within ten seconds is
logged at Warning and left to the first operation, so an unreachable Cosmos DB does not block host startup.

#### Account requirements

The store's first operation reads the account, before it creates or validates anything on it,
and **refuses to run** — every operation throws `InvalidOperationException` naming the cause,
until the configuration is fixed — unless both hold:

| Requirement | Why | How to meet it |
|---|---|---|
| Reads run at **Session** or **Strong** consistency: the `CosmosClient`'s own `ConsistencyLevel` override when it sets one, else the account default. The client's `ReadConsistencyStrategy` wins over both, so it must not weaken them | Below Session a read carries no session token, so the read behind `LoadCurrentAsync` can still be served by a lagging replica. The engine acknowledges deliveries on that read without writing: a recovered response, a failure signal or a resume is then dropped against an older copy of the ledger. | Run the account at Session (the Cosmos DB default) or Strong. On a Bounded Staleness account set `CosmosClientOptions.ConsistencyLevel = ConsistencyLevel.Session`; a client can weaken the account's level, never strengthen it. Leave `ReadConsistencyStrategy` unset on the client and set it on your own requests instead. `Eventual` and `LatestCommitted` are refused, and so is `Session` in gateway mode on a Strong account, where the SDK sends no session token. |
| The account has **one write region** | An ETag-fenced write that succeeds in one region does not exclude the same write succeeding in another. Two workers can each acquire the same execution lease and run the same flow; the account resolves the conflict last-writer-wins after both have run. | Use an account with a single write region (read regions are fine). |

An account that cannot be read establishes neither requirement: the operation fails with the
account read's own exception and the next operation asks again.

`CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration` (default `false`) turns the refusal into
a warning. It exists for the **Cosmos DB emulator**, whose account default is Eventual and cannot be
raised by the client, and for tests; with it set the store gives none of the guarantees above — do
not set it for a production account.

```csharp
.WithCosmosDurableFlows(options =>
{
    options.DatabaseName = "orders";

    // Local development against the emulator only.
    options.AllowUnsafeAccountConfiguration = builder.Environment.IsDevelopment();
});
```

#### Rights

With the account's keys, as in a connection string, there is nothing to grant. An identity of Microsoft Entra ID
needs the built-in role *Cosmos DB Built-in Data Contributor*, or a role with the data actions
`Microsoft.DocumentDB/databaseAccounts/readMetadata` and, below
`Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers`, `items/*`, `executeQuery` and `readChangeFeed` (the
SDK needs the last one for queries). `readMetadata` is not optional: each process reads the account and the
container before its first ledger operation, and without the right every operation fails with `403`.

No data role can create a database or a container. With one, provision both yourself and set
`AutoCreateContainer = false`.

#### Document size

`MaxStateBytes` (1 900 000 bytes by default) bounds the **document** Cosmos receives, not just the
ledger: the ledger JSON travels inside it as the `stateJson` string, so every quote and backslash
is escaped a second time (a 1.2 MB ledger of escaped characters is a 2.4 MB document, over the 2 MB
item cap). The ledger JSON alone is checked first as a cheap pre-check; the complete document is
then measured through the host's custom Cosmos serializer when one is configured, or — for the SDK
default — by writing the known document fields with Newtonsoft's `JsonTextWriter` (same escaping,
date formatting, and null handling, no reflection, so the path stays trim/AOT-safe). An oversized
document fails the write with `FlowStateTooLargeException` naming the document size. The ledger-growth
warning (`LedgerSizeWarningBytes`) and the checkpoint-size metric judge the document as well.

#### Reads that must be current

Every ledger operation treats only a `404` with sub-status `0` as a possibly absent flow. Cosmos
also answers `404` while the ledger still exists — `1002` (`ReadSessionNotAvailable`: the replicas
in reach are behind the client's session token) and `1003`/`1004` (container or database
recreated) — and those surface as errors, so the wake-up is retried instead of acknowledged and an
update or lease call does not misread them as a lost lease.

A sub-status `0` is still only one replica's answer: Session consistency is read-your-writes for
the writing client only, so **another process** can read a replica that has not applied the write
yet (a plain `404`, or an older document). Cosmos cannot strengthen a single read, so the reads
that can acknowledge a delivery first go through the **write path**: a conditional
`PatchItemAsync` whose `If-Match` can never hold. The write region's primary answers `404` for "no
such ledger" and `412` for "exists", and the SDK records the `412`'s session token, so the read
that follows cannot be served by a replica behind it.

- `LoadAsync` probes only when its read says the ledger is absent or logically expired. If the
  write path keeps reporting the ledger present while reads keep answering `404`, the ledger is
  present but hidden by its server `ttl`, so the load reports "no state" (below Session
  consistency — reachable only with `AllowUnsafeAccountConfiguration` — nothing a read returns can
  prove absence, so it throws `FlowStateUnreadableException` instead).
- `ObserveLeaseAsync` probes before every observation — a stale baseline would make an old renewal
  look like proof of a live holder. That costs one bodiless request per contention poll.
- `LoadCurrentAsync` probes before every read, covering every case in
  [invariant 7](#the-safety-model-is-mandatory).

This holds at **Session** (made current by the recorded token) and **Strong** consistency. Weaker
levels send no session token on reads, and multiple write regions have no single authoritative
write path — which is why provisioning refuses both (see
[account requirements](#account-requirements)).

#### Other behavior

- Document instants are normalized to UTC as they are read, so a registered serializer with local
  time-zone handling (Newtonsoft `DateTimeZoneHandling.Local`) cannot shift expiry and lease
  decisions by the host's offset. A document without `expiresAtUtc` is refused as unreadable —
  never read as absent, replaced, checkpointed, or leased.
- Lease maintenance (acquire, the renewal heartbeat, release) never moves the ledger body: it reads
  a projection of the lease fields and `_etag` with a partition-scoped query by `id` and applies a
  conditional `PatchItemAsync` of `leaseId`, `leaseExpiresAtUtc`, and `ttl`, fenced by `IfMatchEtag`.
  Wire and CPU cost are O(lease fields); the request-unit charge still follows the service's accounting for the whole
  document, so measure RU on your own ledger sizes. A projection without `_etag` (a serializer that
  hides system properties) throws rather than reporting the lease free. Checkpoints
  (`TryUpdateAsync`) replace the document.
- A write between a lease call's read and its patch (usually the holder's own checkpoint) fails the
  patch with `412`, and the store retries after a short jittered pause. A renewal whose attempts
  all lose that race while the lease still reads held and live throws instead of answering
  `false`, so the engine retries it rather than abandoning a healthy execution; an acquire that
  keeps losing still answers `false`.
- In gateway mode the SDK sends a write again after a dropped connection. When the first copy had
  been applied, the second one meets its ETag and gets `412`. The store then finds the ledger it sent
  (same revision, same JSON, same lease) and counts the checkpoint as written instead of as a race
  lost to another worker.
- While a partition moves its primary (a failover, an upgrade), the SDK fails a request that needs
  the primary with `503`, sub-status `21015`, within moments and before sending anything. A container over
  its throughput answers `429` without carrying the request out, and the SDK repeats it nine times, for at
  most 30 seconds, before it passes that on. After either the store repeats a load, a look at a lease, a
  create, a checkpoint, a lease acquire or the write-path probe described above until about 15 seconds have
  passed since the first try, with growing pauses and never before the time the service names. A write
  reads the revision, expiry, lease and ETag again each time. Past that, and for every other error, the
  exception surfaces and the transport redelivers the wake-up. A lease renewal is retried by the engine
  until the lease deadline, and beyond it while the flow only waits.

#### Throttling

Every checkpoint and every lease write is charged for the whole document, so a few flows with large ledgers
are enough to throttle a small container, and with `Throughput` unset a container that the store creates has
the service's default. A short spell only slows the flows down (see above). A longer one costs more than time:
a checkpoint that is still refused in the end fails its delivery, and the redelivery runs the finished step
again, on a container that is busy already. So watch the container's `429` rate, and give it more throughput or
autoscale before that happens. On your own `CosmosClient`, `MaxRetryAttemptsOnRateLimitedRequests` and
`MaxRetryWaitTimeOnRateLimitedRequests` set how long the SDK itself keeps trying.

### DynamoDB

The package reuses a registered `IAmazonDynamoDB`; otherwise it uses the normal AWS SDK credential
and region chain (see [retries](#retries) for how the two differ).

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithDynamoDbDurableFlows(options =>
    {
        options.TableName = "AsyncResponseFlowState";
        options.AutoCreateTable = true;       // use infrastructure-as-code in production
        options.EnableTimeToLive = true;
        options.TimeToLiveAttributeName = "expires_at";
    });
```

Run every worker against **one Region's replica** of the table. With a global table in the default
multi-Region eventual consistency mode, conditional writes and `ConsistentRead` are evaluated
against the local Region's replica and concurrent writes to one item resolve last-writer-wins, so
workers in two Regions can both win the same create, lease acquire, or revision-checked
checkpoint — the run executes twice and one checkpoint silently replaces the other. This is the
same hole as a Cosmos DB account with multiple write regions.

The store looks at the table **when the host starts** and refuses one it cannot use, which fails the
start: a table with another key, one with TTL on another attribute, and, with
`AutoCreateTable = false`, a missing table or one without TTL. The host start only reads; the table is
created and TTL enabled at first use, which waits up to 30 seconds for a new table to become visible
and active. A table that cannot be read within ten seconds is logged at Warning and verified by the
first operation, so an unreachable DynamoDB does not block host startup.

A table that is being changed (status `UPDATING`: auto scaling, another capacity mode, a new index or
replica) stays available, and the store uses it as it is. Only where the store has to enable TTL itself does
it wait for the change to end, again for up to 30 seconds.

#### Rights

The role needs these actions on the table:

| Actions | For |
|---|---|
| `dynamodb:DescribeTable`, `dynamodb:DescribeTimeToLive` | The check of the table, at host start and before the first ledger operation of each process |
| `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem` | The ledgers |
| `dynamodb:DeleteItem` | `IFlowStateStore.TryDeleteAsync`, which the engine itself never calls |
| `dynamodb:CreateTable`, `dynamodb:UpdateTimeToLive` | `AutoCreateTable = true` only: a missing table, and TTL on one that has none |

The first row is not optional. With rights on the items alone every operation fails with
`AccessDeniedException`; at host start that shows as a warning that the table could not be read.
`DescribeTimeToLive` is left out only with `AutoCreateTable = true` and `EnableTimeToLive = false`.

#### Cost

DynamoDB charges a write by the size of the whole item, one unit for each started KB, and the lease is in the
item that holds the ledger. So a flow that runs, or waits in process, pays for its whole ledger every
`ExecutionLeaseRenewInterval` (20 seconds): 100 KB are 5 units per second, and the 256 flows that a host
keeps waiting by default (`MaxWaitingJobs`) need 1,280 while nothing happens. Keep ledgers small, and where
many flows wait long raise `ExecutionLeaseDuration` and `ExecutionLeaseRenewInterval` together; a run whose
process has died then waits longer for another one.

#### Retries

A ledger write that fails abandons the execution, and the redelivery runs the finished step again,
so the client should ride out a short outage by itself. The AWS SDK no longer does that by default:
since AWSSDK.Core 4.0.103 a DynamoDB client retries a `5xx` answer or a refused connection three
times within 0.2 seconds, where earlier versions retried ten times over about a minute.

- **The client the package creates** retries at least ten times: about 13 seconds of backoff on
  average and 26 at most, longer for throttling. `AWS_MAX_ATTEMPTS`, or `max_attempts` in the shared
  AWS configuration, can raise the count but not lower it. Each try waits at most 10 seconds for its
  answer, and 5 of them for a connection. The SDK's own limit is 100 seconds, so a single lost answer
  would hold a checkpoint for longer than the default execution lease.
- **A client you register** is used exactly as you configured it, so set the count and the limits yourself:

```csharp
builder.Services.AddSingleton<IAmazonDynamoDB>(_ =>
    new AmazonDynamoDBClient(new AmazonDynamoDBConfig
    {
        MaxErrorRetry = 10,
        Timeout = TimeSpan.FromSeconds(10),
        ConnectTimeout = TimeSpan.FromSeconds(5)
    }));
```

The SDK's retry quota applies on top. All DynamoDB clients of one endpoint in a process share it; it
covers about 35 such retries, and successful calls refill it. When more than three or four calls fail
at the same time it runs out first, and the remaining retries are skipped. A busy worker that must
ride such an outage out can register its own client with `ThrottleRetries = false`; every call then
uses all of its retries, so each `StartAsync` during a long outage waits them out too.

The SDK repeats a write whose answer it did not get, whether or not DynamoDB had applied it, and the
copy of an applied checkpoint then fails its own condition. The store asks for the item together with
that failure (`ReturnValuesOnConditionCheckFailure`, which consumes no read capacity) and counts the
checkpoint as written when the item holds exactly what it sent: same revision, same JSON, same lease.

### Entity Framework Core

The ledger becomes part of the application's own relational model and migration pipeline. The
store works with any EF Core relational provider.

```csharp
using AsyncResponse.DurableFlows.EFCore;
using Microsoft.EntityFrameworkCore;

public sealed class AppDbContext(DbContextOptions<AppDbContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);
        modelBuilder.ConfigureAsyncResponseDurableFlows(
            // Flow ids are compared ORDINALLY, so the key column must be case-sensitive. This
            // package runs no DDL and cannot know your provider — and the SQL Server and MySQL
            // defaults are case-INSENSITIVE, which folds "flow-a" and "FLOW-A" onto one key.
            // The bundled SQL Server/MySQL stores pin this in their own DDL; the PostgreSQL
            // store verifies the column's collation is deterministic.
            flowIdCollation: AsyncResponseFlowIdCollations.PostgreSql);
    }
}

var connectionString = builder.Configuration.GetConnectionString("PostgreSQL")
    ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

builder.Services.AddDbContextFactory<AppDbContext>(options =>
    options.UseNpgsql(connectionString));

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithEFCoreDurableFlows<AppDbContext>();
```

The EF Core store prefers `IDbContextFactory<TContext>` when registered; otherwise it creates a
scope for `TContext`, and parallel flow executions never share a context. Reads are no-tracking,
and conditional updates and deletes execute in the database and decide from the affected-row count,
so a provider that reports none (SQL Server sessions with NOCOUNT on by default) fails with an
actionable `InvalidOperationException` instead of reading every write as lost. Every store query
calls `IgnoreQueryFilters()`: the ledger is keyed by flow id alone, and an application-wide filter
(a tenant filter on every entity type) would otherwise hide rows and make the worker's create
collide with a row it cannot see. The `revision` column keeps its `DEFAULT 0` in migrations, but
every insert names it, so a table provisioned without the default works too. On SQL Server and
PostgreSQL that insert is a statement of the store's own: `SaveChanges` interceptors do not see it,
command interceptors do. Where the model maps other columns into the table as well, EF Core saves the row.

After adding `ConfigureAsyncResponseDurableFlows()`, generate and deploy a normal EF migration.
The package never creates or alters the schema itself.

The host start refuses a context whose provider is not relational (`UseInMemoryDatabase`, the Cosmos DB
provider): the store's updates and deletes exist for relational ones only.

**Keep `state_json` unlimited.** The ledger grows with every step. A model-wide convention such as
`configurationBuilder.Properties<string>().HaveMaxLength(256)` reaches its column too, and some
providers limit a plain string by themselves (Oracle's maps it to `NVARCHAR2(2000)`): small runs work,
and the first larger checkpoint fails after its step has run. The store therefore **fails the host
start** when the column's own type ends below 524,288 characters, MySQL's `text` (65,535) included. (A
length of the model that does not reach the column is fine: SQL Server's provider turns one above 4,000
into `nvarchar(max)`.) Lift it after the mapping, and add a migration:

```csharp
modelBuilder.ConfigureAsyncResponseDurableFlows(/* … */);
modelBuilder.Entity<DurableFlowStateRecord>()
    .Property(record => record.StateJson)
    .HasMaxLength(-1);              // Oracle: .HasColumnType("NCLOB")
```

A limited column is accepted when `MaxStateBytes` is set at or below its length: a larger ledger is then
refused by name before it is written.

A context with `EnableRetryOnFailure()` is fine. Its strategy sends a statement again when the answer was
lost, whether or not the server had applied it; a checkpoint whose second copy matches no row counts as
written when the ledger is exactly the one it sent (same revision, same JSON, same lease). Without it the
store itself repeats, a few times, a statement that the server says it has rolled back (a deadlock or a
serialization failure).

On SQL Server prefer the [SQL Server package](#sql-server) in two cases, because EF Core writes the
statements here:

- **You have a trigger on the ledger's table.** The row count that EF Core reports includes the rows the
  trigger changed elsewhere, so a lease or a checkpoint that was refused can read as granted, and two
  workers run one flow. Such a trigger must begin with `SET NOCOUNT ON`.
- **Your ledgers are large.** SqlClient reads a long text value from the start again with every packet when it
  is asked for the value at once, as EF Core does. The time grows with the square of the size: about half a
  second at 4 MB, ten seconds at 16 MB.

On Oracle prefer the [Oracle package](#oracle): the limits described there are its own. A context has only
the driver's command timeout, if one is set at all, and that does not end a wait where the driver's signal
is dropped on the way.

Lazy-loading proxies (`UseLazyLoadingProxies()`) are fine. Change-tracking proxies
(`UseChangeTrackingProxies()`) require every mapped property to be `virtual`, which
`DurableFlowStateRecord`'s are not: give the ledger its own `DbContext` there.

**Set `flowIdCollation`.** The schema is yours, so the `flow_id` collation is too, and on SQL
Server and MySQL the database default is case-insensitive: two ids differing only in case become
one primary key, so the second `StartAsync` fails as a duplicate and a load returns the other run's
state. Pass the constant for your provider (`AsyncResponseFlowIdCollations.SqlServer` / `.MySql` /
`.PostgreSql` / `.Sqlite`). On SQL Server and MySQL the store **fails the host start** if the
mapping declares no collation or one that is not binary (`_BIN2` on SQL Server, `_bin` on MySQL) — a
merely case-sensitive one still folds accents (`_CS_AI`) or full-width forms (any collation without
`_WS`). A context that does not map the ledger at all fails the start the same way. The mapping also makes
`flow_id` a Unicode column, whatever the model's convention for strings is; a `varchar` that you put there
afterwards is refused on SQL Server, unless its collation is a UTF-8 one. These checks
read only the model, so no database is contacted; a context that cannot be created while the host
starts (a factory that needs a request scope) is logged and left to the store's first operation.

On MySQL and MariaDB the host start also asks the server, for five seconds at most, whether its sessions
commit by themselves, and refuses `autocommit = 0` ([why](#mysql-or-mariadb)).

### Application-owned store

Use the custom registration only when none of the provider packages fits. The store must implement
the complete contract [above](#the-safety-model-is-mandatory) — see the
[custom-store checklist](#custom-store-checklist) — and registration adds no weaker fallback.

```csharp
builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithDurableFlows<MyFlowStateStore>(options =>
    {
        options.StateExpiry = TimeSpan.FromDays(14);
        options.ExecutionLeaseDuration = TimeSpan.FromMinutes(1);
        options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(20);
    });
```

`MyFlowStateStore` is registered as scoped by default. For another lifetime or a factory,
pre-register it before the chain (see [client lifetimes](#registration-and-client-lifetimes)):

```csharp
builder.Services.AddSingleton<MyFlowStateStore>();

builder.Services.AddAsyncResponse()
    .WithInMemoryChannel()
    .WithInMemoryTransport()
    .WithDurableFlows<MyFlowStateStore>();
```

## Schema ownership and fail-fast behavior

Provider `AutoCreate...` options are convenient for local development. In production, prefer
migrations or infrastructure-as-code and disable automatic DDL where available.

The current relational shape is:

```text
flow_id              string(400) primary key (case-sensitive/binary collation)
state_json           large text (PostgreSQL: text, NOT jsonb)
expires_at_utc       UTC timestamp
updated_at_utc       UTC timestamp
revision             64-bit integer, not null
lease_id             nullable string(64)
lease_expires_at_utc nullable UTC timestamp
index on expires_at_utc
```

The complete DDL for each database is in its section above.

Document stores persist the same fields. DynamoDB uses `flow_id` as the partition key, Unix seconds
for the TTL attribute, and Unix milliseconds for lease expiry.

On PostgreSQL `state_json` is `text`, not `jsonb`: `jsonb` rejects the `\u0000` escape
`System.Text.Json` emits for U+0000 (SQLSTATE 22P05), so such a ledger could never be written.
Nothing queries inside the ledger, so `text` costs nothing. With `AutoCreateSchema = true` an
existing `jsonb` column is converted in place on first use — an `ALTER TABLE` that rewrites the
table under an ACCESS EXCLUSIVE lock and blocks every flow operation on every host while it runs,
so on a large table run it by hand before the rollout. With your own migration, deploy
`ALTER TABLE ... ALTER COLUMN state_json TYPE text USING state_json::text`; the startup verifier
rejects a `jsonb` column with that instruction.

The PostgreSQL store's first look at its table waits 5 s for a lock that somebody holds on it. Then that
operation fails, and the next one looks again. Its startup DDL shares the channel's and transport's
bounds (see [PostgreSQL › Schema creation](postgresql.md#schema-creation)): lock waits, the schema's advisory
lock included, are bounded by a 5 s `lock_timeout`; the conversion runs in its own transaction under the
table's advisory lock with an hour-long command timeout; and a failed attempt is retried after a jittered
30–60 s window, during which that host's flow operations fail at once, naming the cause.

**The expiry index serves the prune alone, so no flow fails over it.** A table that a store creates has it
from the start. For a table that is there without one, the SQL Server, PostgreSQL and Oracle stores with
`AutoCreateSchema = true` look for it ahead of a prune: any index whose first column is `expires_at_utc`
will do, whatever its name. If there is none they build it, on one host at a time, with up to an hour for the
build. SQL Server and PostgreSQL wait at most 5 s for the table's lock; Oracle does not wait. An attempt that
fails (the login may only read and write rows, somebody has rows of the table open, the disk is full) is a
warning in the log. A later prune tries again, 30–60 s later at the earliest; until then every prune reads
the whole table. While the index is being built the table's writes wait for it, so create it yourself ahead
of the rollout when the table is large. MySQL and MariaDB get no such look. There a missing index makes the
prune slow as well, and with `binlog_format = STATEMENT` every live run also stays locked until the prune is
over, so keep the index.

**Creating or migrating the table from the application.** A store that refuses its table (on the document
stores its collection, container or DynamoDB table) fails the host start at once, before a subscriber has
taken a job. So it has to be right by then. Do the work in one of these places:

- before the host runs;
- in `IHostedLifecycleService.StartingAsync` of a hosted service: the host calls it on every service
  before the first `StartAsync`, whatever the order of registration, also with
  `HostOptions.ServicesStartConcurrently`;
- in `StartAsync` of a hosted service registered **before** `AddAsyncResponse()`, unless the host starts its
  services concurrently.

The same holds for a response channel that checks its server at host start.

The library does not silently upgrade an incomplete concurrency schema:

- SQL packages create the complete table when missing. They do not add revision or lease columns to a
  table that lacks them; deploy the correct migration before the application.
- The SQL packages verify an existing table's shape while the host starts, with automatic DDL or
  without. A table they refuse **fails the host start**, naming the column and the fix: found by the
  first operation alone, every `StartAsync` would return an id for a job that ends in the dead-letter
  queue. The check runs no DDL and does not keep a host from starting for any other reason: an absent
  table, or a server that does not answer within five seconds (a warning is logged), is left to the
  first operation.
  String widths are minimums: a `flow_id nvarchar(450)`, a `lease_id nvarchar(100)` or, on PostgreSQL,
  a `flow_id character varying(400)` passes, a narrower column does not; the binary `flow_id` collation
  and full-precision timestamps are required, a `revision` default is not. The expiry index is
  performance-only, and a missing one never fails startup. With `AutoCreateSchema = false` PostgreSQL logs
  a warning when no index is named `{table}_expires_idx` (harmless if your migration indexed
  `expires_at_utc` under another name), and in either mode when it exists but is not valid and ready (a
  running or failed `CREATE INDEX CONCURRENTLY` — drop and recreate a failed one) or is one that no prune can use
  (partial, or led by another column); the other packages do not check theirs then.
- A connection string that the SQL packages' client cannot parse (a misspelt keyword, a number that is
  none) fails the host start as well, naming the option and what the client objects to, never the string.
- MongoDB creates the TTL index when missing and, with `AutoCreateIndexes = false`, verifies when the
  host starts that an equivalent one exists. It never drops or rewrites an application-owned index; an
  equivalent TTL index under another name (such as `expires_at_utc_1`) is accepted, and another index that
  can keep the TTL index out fails the host start.
- Cosmos auto-create uses the configured partition key and enables per-item TTL on a new container.
  An existing container must already use that partition key and have TTL enabled, or the host start fails;
  so does a missing one with `AutoCreateContainer = false`.
- DynamoDB validates, when the host starts, that TTL is enabled (or being enabled) on the configured
  attribute; a table with TTL on another attribute fails clearly. With `AutoCreateTable = false` the
  check runs regardless of `EnableTimeToLive`, which only governs whether auto-creation enables TTL —
  the store has no application-side pruning, so a table without TTL would grow without bound.
- EF Core never runs DDL.

Persisted state has two revision copies: the indexed/provider field and the value inside
`state_json`. A record where they disagree, or whose `state_json` names a different flow id than
its key, is refused as unreadable (`FlowStateUnreadableException`) — never reported as absent, since
"absent" acknowledges its wake-up. MongoDB, Cosmos DB, and DynamoDB records without a physical
revision are rejected the same way, so a malformed or partially migrated record never enters
execution with a fabricated revision.

## Expiry and cleanup

`StateExpiry` is an idle TTL (default 14 days): every successful checkpoint refreshes it, so it
limits the gap between checkpoints, not total flow duration — see
[durable-flows.md](durable-flows.md#storage-where-flow-state-lives) for how to size it. Loads always
filter expired state; physical cleanup is separate:

| Store | Cleanup |
|---|---|
| PostgreSQL, SQL Server, MySQL, SQLite, Oracle, EF Core | Opportunistic expired-row prune on flow creation, throttled by `PruneInterval` (default 5 minutes), draining 1000-row batches while they come back full for up to `PruneBudget` (default 2 seconds; zero = one batch). The flow start that it rides on waits for it, so the budget also limits what that start can take longer. A `PruneInterval` of zero prunes at every flow creation. It leaves out rows that another session has locked, so it does not wait for them; on servers that cannot do that (MySQL before 8.0.1, MariaDB before 10.6) it waits for a second. A lock on a whole page or on the table is another matter on SQL Server, which takes such locks itself for a moment where it clears deleted rows away: the prune deletes everything around it and goes on trying for as long as its budget lasts; what is left then is reported like a backlog. A failed prune (a deadlock victim, a lost connection) is skipped until the next interval and never fails the `StartAsync` it rides on. Deleted rows are counted on the `AsyncResponse` meter; failures, and a lapsed budget with rows remaining, are counted and logged at Warning. The prune re-checks expiry on every row it deletes, so a ledger a concurrent create just replaced in place is never removed |
| MongoDB | TTL index on `expires_at_utc`; reads still filter because Mongo's TTL monitor is periodic |
| Cosmos DB | Container TTL plus a per-item `ttl` value |
| DynamoDB | Native TTL on `TimeToLiveAttributeName`; expiry is rounded up to avoid shortening the requested lifetime |
| In-memory | Expired entries are removed on access or replacement, and flow creation sweeps all expired entries at most once per minute of the engine clock |

Keep `StateExpiry` longer than the longest legitimate period without a checkpoint. Deleting a
ledger or allowing it to expire while a flow is suspended makes its outcome unknowable.

## Custom-store checklist

Before using a custom store in production, test all of these against the real backend:

- many concurrent creates for one id produce exactly one winner;
- stale revision updates return `false` and never overwrite newer JSON;
- an update your client library sent twice, because the first answer was lost, returns `true` when the
  stored ledger is the one it sent: `false` tells the engine that another writer won, and it gives the
  execution up;
- an update carrying the wrong or expired lease returns `false`;
- a lease cannot be renewed or released by another owner;
- takeover works after lease expiry;
- `ObserveLeaseAsync` returns the persisted owner and expiry raw: `Unheld` before any acquire,
  after a release, and for a missing flow (never `null`); a strictly later expiry after every
  renewal; and the old owner, unchanged, for a lease that has expired but not been re-acquired;
- `LoadAsync` answers `null` only for a ledger that is authoritatively absent (or expired), because
  the engine acknowledges a wake-up — and a recovered response — on it. A backend whose plain reads
  can miss a present record (replica or session reads, a deposed primary) confirms the absence
  first and throws when it cannot, as the Cosmos DB (write-path probe) and MongoDB (`linearizable`
  re-read) stores do;
- `LoadCurrentAsync` meets [invariant 7](#the-safety-model-is-mandatory) — override the default when
  your backend's reads can return an older copy of a present record;
- decorators forward `LoadCurrentAsync` and `ObserveLeaseAsync`;
- TTL refresh and expired-record replacement are atomic;
- **unreadable is not missing:** malformed JSON, an unknown schema version, a revision inside the
  JSON that disagrees with the stored one, and a stored `flowId` that is not the key all throw
  `FlowStateUnreadableException`, never return `null` — otherwise a rolling deployment (an older
  replica reading a newer row) or a corrupt row acknowledges a live flow's only wake-up;
- the store stamps the TTL it is given: the engine already raises it to reach
  `FlowState.RetainUntilUtc` for non-terminal runs;
- `flow_id` compares **ordinally**: a case- or accent-insensitive collation folds distinct runs onto
  one row (the built-in stores verify the deployed collation at startup);
- `ValidateCreate` covers your deterministic limits (see [initial-state preflight](#initial-state-preflight));
- two calls on one instance at the same time both succeed (the lease is renewed, and an awaited step's
  ledger is read, while flow code and checkpoints run);
- a store that chooses its database by a propagated tenant finds a run under the context its worker job
  brought along, and gets the checkpoints under the one the run was started with, so both must lead to the
  same database: start and resume a run under its tenant, and do not change the tenant in flow code;
- cancellation reaches network/database operations;
- every member ends by itself when the backend accepts a request and never answers (drop the packets of an
  open connection to test it): some drivers wait for as long as the operating system does unless told otherwise;
- transient failures do not fall back to unconditional writes.

Execution leases use absolute UTC expiry. Keep hosts time-synchronized and set
`ExecutionLeaseDuration` comfortably above clock skew, network jitter, and the renewal interval.

The built-in stores run the same atomic create/revision/lease contract suite against their real
providers in integration tests. Reusing one of them is the shortest path to a replica-safe store.
