# SQL Server channel and transport

[← Back to README](../README.md)

`AsyncResponse.Channels.SqlServer` and `AsyncResponse.Transports.SqlServer` let one Microsoft SQL
Server database act as both the durable response/recovery channel and the worker/response-ingress
transport. They are separate NuGet packages because apps often want only one side: for example,
SQL Server for recovery but an external broker for worker dispatch, or Redis/NATS for responses but
SQL Server for a simple durable worker queue. The design mirrors the [PostgreSQL pair](postgresql.md);
this page covers what differs because of what SQL Server does and does not provide.

## Channel architecture

SQL Server has no `LISTEN/NOTIFY`, so the channel wakes active waiters with an **adaptive polling
sweep** instead of a server push. Service Broker and `SqlDependency` are deliberately not used: DBAs
frequently disable them, and `SqlDependency` is effectively legacy.

- Publishing writes the serialized response envelope to `asyncresponse_channel_messages`.
- **Same-process delivery never waits for the sweep**: the publisher dispatches directly to local
  waiters and confirms through an in-memory completion.
- A single dispatch loop sweeps the message table for the subscribed correlation ids every
  `ActivePollInterval` (default 250 ms) **while any waiter is subscribed**, and backs off to
  `IdlePollInterval` (default 2 s) while the channel is idle. Cross-process deliveries normally land
  on the next active poll; backlog, backpressure, and late-commit reconciliation can add intervals.
- A new waiter re-arms the tight interval and triggers a targeted scan of its own correlation id, so
  a response stored before the waiter subscribed is picked up at once.
- The poll deadline is **absolute**: local publishes and new waiters trigger targeted scans but do
  not postpone the next sweep, so a process that keeps publishing to its own waiters still sweeps
  every `ActivePollInterval` and responses written by other processes land on schedule.
- The sweep keeps a stable `created_at, id` cursor per correlation across passes, with bounded pages
  per pass and periodic reconciliation for late commits (see [Operational notes](#operational-notes)).

Active waiters write rows to `asyncresponse_channel_subscribers`; one channel-level loop snapshots
the registrations still active locally and extends only those rows, in bounded SQL batches per
heartbeat interval. A publisher first checks for live subscribers. If none exist, it routes to
lost-subscriber recovery, unless waits are registered for the id and none of them has a recovery
callback: it then stores the response for `MessageRetention`, for a waiter that is alive but cut off
from the database. Otherwise it inserts a message row and waits for delivery confirmation:

1. Same-process delivery completes an in-memory confirmation immediately.
2. Cross-process delivery sets `acked_at` (plus `acked_seq`, drawn from the message table's own
   `SEQUENCE`, `{message_table}_ack_seq`), which the publisher polls as a fallback.
3. If no waiter confirms before `DeliveryConfirmationTimeout` and a registration of the id has a
   recovery callback, the publisher atomically sets `recovery_claimed = 1` while `acked_at IS NULL`
   and dispatches the persisted recovery callback. Without a callback nobody else can take the
   response, so it stays stored and its waiter takes it when it is ready, for example once a slow
   `Until` predicate has finished with an earlier message. A response that no registered callback
   takes, such as progress, is stored again for the waiter.

That last claim is the race guard: a slow live waiter and the recovery callback cannot both own the
same response. Row expiries and delivery watermarks use the database clock (`SYSUTCDATETIME()`), so
app-side clock skew cannot drop or resurrect messages. `acked_seq` and each subscription's
registration draw from the same monotonic sequence, which separates "acked before this waiter
registered" (history, not redelivered) from "acked to a fan-out group including this waiter"
(delivered) even within one server-clock tick. The one conservative residual: a claim whose sequence
draw stalled across ticks resolves as history, never as a replayed response. The same-process fast
path honors this too: an idempotent duplicate publish (a retry carrying the same message id)
dispatches with the stored row's settlement columns, so it cannot replay an already-consumed
response to a waiter that registered after the ack.

## Recovery state

`asyncresponse_recovery_state` stores one row per waiter registration, keyed by correlation id and
registration id. Shared-correlation waits therefore survive redeploys: if several waiters registered
callbacks for the same correlation id, a late response dispatches all stored registrations.

A registration is written once, when the waiter is created, and is not refreshed while the waiter
lives. It expires `RecoveryStateExpiry` later — or, for a waiter whose timeout (explicit, or
`DefaultTimeout`) is longer than that, when the wait itself ends, so the tail of a long wait keeps
its recovery.

The Core watchdog scans the same table through `IRecoveryStateScanner` and checks live waiters through
`IActiveSubscriberProbe`, so `AddAsyncResponseRecoveryCheck()` works with SQL Server exactly like
Redis, NATS, PostgreSQL, or MongoDB.

## Transport architecture

The transport uses one queue table, `asyncresponse_transport_messages`, with a logical `queue` column:

| Logical queue | Default | Purpose |
|---|---|---|
| `WorkerQueue` | `worker` | Serialized `WorkerJobEnvelope` rows consumed by `SqlServerWorkerSubscriber`. |
| `ResponseQueue` | `response` | Raw response JSON rows consumed by `SqlServerResponseIngressSubscriber`. |
| `DeadLetterQueue` | `deadletter` | Poison rows and failures that happen after early ACK. |

Subscribers claim work with `UPDLOCK, ROWLOCK, READPAST` — SQL Server's equivalent of PostgreSQL's
`FOR UPDATE SKIP LOCKED` — increment `attempts`, and set a row-local `lock_id`/`locked_until`.
`AckAfterHandlerCompletes` deletes the row after the handler succeeds and releases it for redelivery
on failure. Both settlements are fenced on `lock_id`, so they are idempotent, and a transient fault
on one (a deadlock victim, a timeout, a broken pooled connection) is retried until `LockTimeout` has
passed. So an outage shorter than about two thirds of the lease does not make a finished job run
again. Once the host is stopping there is a third of `LockTimeout` for it, but no more than 5 s. A try
that gets no answer is given up after a quarter of `LockTimeout`, the later ones after half, and
repeated on another connection. A release while the subscriber is stopping is not retried; the lease
lapses to the same effect. `AckAfterEnqueue` deletes the row after it enters a bounded background
queue; if the handler later fails, the original row is already acknowledged, so the dispatcher writes a
dead-letter row, for which it tries as long as for an ACK, and invokes `OnBackgroundFailure`.
Dead-lettering a poison row moves it in one transaction. A publish that is retried because its reply
was lost keeps its id. The insert adds a row only if that id is absent (`WHERE NOT EXISTS`, always
read at READ COMMITTED), and when two attempts both find it absent the primary key lets one in and
the other counts as success; so there is no second row while the first is still in the queue. If a
subscriber has already finished that job and deleted its row, the retry inserts it again and the job
runs again: delivery is at least once.

There is no cross-process publish notification: a publish wakes same-process subscribers through an
in-process signal, and other processes pick the row up within `WorkerSubscriber.EmptyPollDelay` /
`ResponseSubscriber.EmptyPollDelay` (default 250 ms). A NAK and a delayed publish raise no wake: the
row is not claimable until its delay has passed, and the next poll after that picks it up.

After a failover behind a name that moves to the new primary (a failover group, a DNS name),
connections opened before it moved lead to the former primary, whose database is read-only by now. When
that refuses a write (3906), the transport clears the pool of its connection string, at most once every
10 s, and its next attempt goes where the name leads by then. SQL Server refuses a write only when there
is a row to change, and a database that lags behind may not have the row yet. So an ACK, a release or a
renewal that finds no row there does not count: it is repeated on another connection. Nor does a claim
that finds none: it fails there, instead of reporting an empty queue for ever.

The claim orders by `(available_at, created_at)` — availability order, which equals publish order
for every row that was neither delayed nor released for retry — and the dequeue index
`{message_table}_ready_idx` is keyed on exactly `(queue, available_at, created_at)`, so a claim is
one ordered index seek that stops at the first unleased row. It passes over the leased rows ahead of
that one, but not over those of durable flows that wait: with every renewal of its lease the row of a
waiting flow moves to the end of the lease (`available_at`).

The three logical queues share one table and are told apart by `queue` alone, so the claim matches
it exactly: `queue = @queue AND queue + N'.' = @queue + N'.' COLLATE Latin1_General_100_BIN2`. SQL
Server pads the shorter operand of an equality comparison with spaces under *every* collation,
binary ones included, so without the sentinel `worker ` would answer a query for `worker`; the
explicit collation stops a column on a case-insensitive default from answering with `WORKER`. The
plain comparison is kept as the driver so the index is still seeked.

Lease renewal reads its row count from `SELECT @@ROWCOUNT`, so a server-wide `SET NOCOUNT ON`
(`sp_configure 'user options', 512`) cannot make a successful renewal look like a lost lease.

Response ingress reads the correlation id from `CorrelationIdHeader` first, then from configured JSON
paths such as `CorrelationId`, `CustomParameters.CorrelationId`, and nested JSON strings.

## Schema creation

Both packages can create their schema, tables, and indexes on startup (`AutoCreateSchema = true`,
the default). Channel, transport, and the SQL Server durable-flow store take the same
transaction-scoped application lock (`sp_getapplock`, resource `asyncresponse:ddl:{SchemaName}`)
before DDL runs, so concurrent app instances never race each other through the `IF NOT EXISTS`
guards. The transport holds it only for the schema and the table: its index builds, whose run time
grows with the table, run afterwards in their own transaction under a table-scoped lock
(`asyncresponse:ddl:{SchemaName}.{MessageTable}`), so the other stores' startup DDL never waits for
them. In the transport, one attempt runs at a time, shared by every operation waiting for it; a
caller's cancellation ends only that caller's wait and does not roll back an index build. The
channel runs its DDL on the calling operation's own token, one attempt at a time; the operations that
wait for it share its failure instead of making an attempt each.

The packages do **not** create the database: point `ConnectionString` at an existing database (the
sample app ships a small provisioner that creates it for containers/dev). Set
`AutoCreateSchema = false` when migrations own the schema. Keep channel and transport table names
distinct even when they share the same schema.

When your migration owns the transport table, match this shape (the channel's tables are in
[Creating the channel tables yourself](#creating-the-channel-tables-yourself)):

```sql
CREATE TABLE dbo.asyncresponse_transport_messages (
    id uniqueidentifier NOT NULL PRIMARY KEY NONCLUSTERED,
    queue nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL,
    payload_json nvarchar(max) NOT NULL,
    headers_json nvarchar(max) NOT NULL DEFAULT N'{}',
    created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    available_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    locked_until datetime2 NULL,
    lock_id uniqueidentifier NULL,
    attempts int NOT NULL DEFAULT 0,
    dead_letter_reason nvarchar(max) NULL
);
CREATE INDEX asyncresponse_transport_messages_ready_idx
    ON dbo.asyncresponse_transport_messages (queue, available_at, created_at);
CREATE INDEX asyncresponse_transport_messages_created_idx
    ON dbo.asyncresponse_transport_messages (created_at);
```

Both packages verify their relations against the catalog at first use — with
`AutoCreateSchema = false` as with `true` (after their own DDL). An absent table is assumed not yet
migrated and re-checked on the next operation: until then the channel's operations fail naming the
tables to create, and the transport's with SQL Server's own error. A present table with the wrong
shape throws with the fix instead of failing at the first publish or claim. What verification checks:

- **Column types, including scale.** A bare `datetime2` is `datetime2(7)`; a reduced scale
  (`datetime2(3)`) is rejected, because SQL Server rounds on store and a lower-scale column could
  round a timestamp below an already-observed watermark.
- **Column defaults**, exactly as the scripts show them: `created_at` and `recovery_claimed` in the
  channel; `headers_json`, `created_at`, `available_at`, and `attempts` in the transport. A login
  without `VIEW DEFINITION` cannot read their text; verification then checks only that a default
  exists (see [Rights of the runtime login](#rights-of-the-runtime-login)).
- **Primary keys by key columns only**, so adding your own clustered index (for example on
  `created_at`) beside the nonclustered PK is accepted.
- **Binary collation on identity columns** — the channel's `correlation_id`, and the durable-flow
  store's `flow_id` — see [Operational notes](#operational-notes).
- **The transport's `queue` column only on a table the store created**, where it must be exactly
  `nvarchar(200) COLLATE Latin1_General_100_BIN2`. On a table your migration owns the claim
  predicate supplies the binary collation and defeats padding itself, so a `varchar` or
  case-insensitive `queue` is accepted as-is (nvarchar is still recommended: queue names are
  Unicode).
- **Transport indexes only on a table the store created** (the name-only `IF NOT EXISTS` guard would
  otherwise accept a same-name index with the wrong definition). On a table your migration owns the
  indexes are yours: they carry claim performance, not correctness, and the store **warns** at
  first use when no enabled, unfiltered index is keyed `(queue, available_at, created_at)` — under
  any name — since every claim would then sort the ready set under `UPDLOCK`.
- **The channel's ack sequence** as the monotonic clock it is: `bigint`, `INCREMENT BY 1`,
  `NO CYCLE`, and the `bigint` maximum as `MAXVALUE` (a restricted maximum would pass startup and
  exhaust mid-production with error 11728).

### Creating the channel tables yourself

With `AutoCreateSchema = false` the channel needs these three tables, the sequence, and the four
indexes before its first operation (names shown for the defaults):

```sql
CREATE TABLE dbo.asyncresponse_recovery_state (
    correlation_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL,
    registration_id uniqueidentifier NOT NULL,
    state_json nvarchar(max) NOT NULL,
    expires_at datetime2 NOT NULL,
    registered_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (correlation_id, registration_id)
);
CREATE INDEX asyncresponse_recovery_state_expires_idx
    ON dbo.asyncresponse_recovery_state (expires_at);

CREATE TABLE dbo.asyncresponse_channel_messages (
    id uniqueidentifier NOT NULL PRIMARY KEY NONCLUSTERED,
    correlation_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL,
    envelope_json nvarchar(max) NOT NULL,
    created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    expires_at datetime2 NOT NULL,
    acked_at datetime2 NULL,
    acked_seq bigint NULL,
    recovery_claimed bit NOT NULL DEFAULT 0
);
CREATE SEQUENCE dbo.asyncresponse_channel_messages_ack_seq AS bigint START WITH 1;
CREATE INDEX asyncresponse_channel_messages_correlation_created_idx
    ON dbo.asyncresponse_channel_messages (correlation_id, created_at);
CREATE INDEX asyncresponse_channel_messages_expires_idx
    ON dbo.asyncresponse_channel_messages (expires_at);

CREATE TABLE dbo.asyncresponse_channel_subscribers (
    correlation_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL,
    registration_id uniqueidentifier NOT NULL,
    instance_id nvarchar(200) NOT NULL,
    expires_at datetime2 NOT NULL,
    PRIMARY KEY (correlation_id, registration_id)
);
CREATE INDEX asyncresponse_channel_subscribers_expires_idx
    ON dbo.asyncresponse_channel_subscribers (expires_at);
```

The sequence and the indexes are looked up by name: `{message_table}_ack_seq`,
`{message_table}_correlation_created_idx`, and `{table}_expires_idx`. The indexes must be rowstore,
non-unique, and unfiltered, over exactly these columns. The default of `registered_at` is optional.
An extra column is accepted when an insert that does not name it still succeeds: nullable,
defaulted, identity, or computed.

### Rights of the runtime login

The login in `ConnectionString` needs only data rights once the objects exist:

| Object | Rights |
|---|---|
| The channel's three tables, the transport's queue table, the durable-flow table | `SELECT`, `INSERT`, `UPDATE`, `DELETE` |
| The channel's sequence `{message_table}_ack_seq` | `UPDATE` (for `NEXT VALUE FOR`) |

Membership in `db_datareader` and `db_datawriter` covers all of it. That is enough with
`AutoCreateSchema = true` too, as long as there is nothing left to create: rights to create the
schema, tables, indexes, and the sequence are needed for the first start, and for an upgrade that
adds something ([Upgrading a manually managed schema](#upgrading-a-manually-managed-schema) lists
what). SQL Server hides an object from a login that has no rights on it, so a forgotten grant is
reported as a missing table or sequence.

Such a login cannot read the text of a column default: SQL Server shows it only with
`VIEW DEFINITION` (or `ALTER` or `CONTROL`) on the table. Verification then accepts any default on
the columns that need one, so a table you created yourself with a different one goes unnoticed.
`GRANT VIEW DEFINITION ON SCHEMA::dbo TO [app_user];` brings the full check back.

### Rights of a remote responder

A remote system that answers through the response queue has to insert rows into the transport's table.
The worker queue is in the same table, and a row there is a job: it can call any service registered in
your container, unless [an allowlist](security.md#callback-authorization-opt-in-allowlist) says
otherwise. So the right to answer is also the right to run jobs, until the database tells the two apart.
Give the remote system a login of its own and add a security policy that lets every other user but your
application insert responses only (names shown for the defaults; `app_user` is the user your application
connects as, and `dbo` is what a `sysadmin` and the login that owns the database connect as):

```sql
CREATE LOGIN responder WITH PASSWORD = 'choose-one';
CREATE USER responder FOR LOGIN responder;
GRANT INSERT ON dbo.asyncresponse_transport_messages TO responder;
GO
CREATE FUNCTION dbo.asyncresponse_may_insert(@queue nvarchar(200))
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN SELECT 1 AS allowed
       WHERE USER_NAME() IN (N'dbo', N'app_user')
          OR @queue + N'.' = N'response.' COLLATE Latin1_General_100_BIN2;
GO
CREATE SECURITY POLICY dbo.asyncresponse_responders
    ADD BLOCK PREDICATE dbo.asyncresponse_may_insert(queue)
    ON dbo.asyncresponse_transport_messages AFTER INSERT;
```

If you have [named reply targets](operations.md), list the queue of each. An insert into any other queue
then fails with error 33504 (`… has a block predicate that conflicts with this operation`). SQL Server
cannot limit the right to insert to some columns, so a responder can fill in the transport's own columns
too, such as `attempts`. That only concerns its own row: the claim copes with any value.

### Upgrading a manually managed schema

Schemas created by earlier builds need the changes below. With `AutoCreateSchema = true` the store
applies them itself on first start; with `AutoCreateSchema = false` it fails (or, for the dequeue
index, warns) with the statement to run.

**Channel ack sequence.** The message table needs `acked_seq` and its sequence (names shown for the
default `dbo.asyncresponse_channel_messages`; the sequence is always `{message_table}_ack_seq` in the
same schema):

```sql
IF COL_LENGTH(N'dbo.asyncresponse_channel_messages', N'acked_seq') IS NULL
    ALTER TABLE dbo.asyncresponse_channel_messages ADD acked_seq bigint NULL;
IF NOT EXISTS (SELECT 1 FROM sys.sequences
               WHERE name = N'asyncresponse_channel_messages_ack_seq' AND schema_id = SCHEMA_ID(N'dbo'))
    CREATE SEQUENCE dbo.asyncresponse_channel_messages_ack_seq AS bigint START WITH 1;
```

The column is nullable and the migration is safe to run while older hosts are still up: rows they
ack carry no sequence and fall back to the timestamp watermark rule.

**Transport dequeue index.** The claim needs `{message_table}_ready_idx` over
`(queue, available_at, created_at)`. The previous `{message_table}_claim_idx` over
`(queue, available_at, locked_until, created_at)` cannot serve the claim's order: the plan either
sorted the whole ready set — U-locking every row it scanned, so competing `READPAST` claimers
skipped them all and slept — or walked the `created_at` index through other queues' rows, so
draining a burst of K rows cost O(K²). The previous build's `_claim_idx` does not satisfy the
missing-index warning. Create the new index, and drop the old one once no host runs the previous
build:

```sql
CREATE INDEX asyncresponse_transport_messages_ready_idx
    ON dbo.asyncresponse_transport_messages (queue, available_at, created_at)
    WITH (ONLINE = ON); -- where the edition supports it; omit the WITH clause otherwise
DROP INDEX IF EXISTS asyncresponse_transport_messages_claim_idx ON dbo.asyncresponse_transport_messages;
```

On an auto-created schema the store builds a missing `_ready_idx` (or `_created_idx`) itself and
never drops the old index. That build is a plain, offline `CREATE INDEX` under the table's own
application lock: it blocks every write to the queue table (publishes, claims, acks, NAKs, lease
renewals — older hosts' included) while it runs, under an hour-long command timeout instead of
SqlClient's 30 s. Its lock wait is bounded by a 5 s `LOCK_TIMEOUT`; on a busy table (a long-running
transaction, an index rebuild, a bulk load, another host's build) each attempt queues every write
behind it for those 5 s, then fails without changing anything and retries after a jittered 30–60 s
window, during which the host's transport operations fail at once, naming the lock wait. A build
that fails any other way — a full log (9002) or filegroup (1105), an exceeded command timeout — is
retried after the same window. A transient connection fault on the table-lock step (severity 20 or
above, a reset connection, an Azure failover error) latches nothing, and the next operation retries
at once. Find the holder in `sys.dm_tran_locks` joined to `sys.dm_exec_sessions`. On a large table
(retained dead letters, parked durable-flow timers) create the index **before** rolling out, with
`ONLINE = ON` where your edition supports it (Enterprise, Developer, Azure SQL); the store then
builds nothing.

## Configuration checklist

```csharp
builder.Services.AddAsyncResponse()
    .WithSqlServerChannel(options =>
    {
        options.ConnectionString = builder.Configuration.GetConnectionString("SqlServer");
        options.SchemaName = "dbo";
        options.RecoveryStateTable = "asyncresponse_recovery_state";
        options.MessageTable = "asyncresponse_channel_messages";
        options.SubscriberTable = "asyncresponse_channel_subscribers";
        options.DeliveryConfirmationTimeout = TimeSpan.FromSeconds(5);
        options.ActivePollInterval = TimeSpan.FromMilliseconds(250);
        options.IdlePollInterval = TimeSpan.FromSeconds(2);
    })
    .WithSqlServerTransport(options =>
    {
        options.ConnectionString = builder.Configuration.GetConnectionString("SqlServer");
        options.SchemaName = "dbo";
        options.MessageTable = "asyncresponse_transport_messages";
        options.WorkerQueue = "worker";
        options.ResponseQueue = "response";
        options.DeadLetterQueue = "deadletter";
        // Early ACK (WorkerSubscriber.UseAckAfterEnqueue) with durable flows also needs
        // AllowEarlyAckWorkerSubscriber = true — see transport-semantics.md.
    })
    .WithSqlServerDurableFlows(options =>
    {
        options.ConnectionString = builder.Configuration.GetConnectionString("SqlServer");
        options.SchemaName = "dbo";
        options.TableName = "asyncresponse_flow_state";
        options.StateExpiry = TimeSpan.FromDays(14);
    });
```

Apart from `ConnectionString` (required), the values shown are the defaults. Every option and its
default is listed in [configuration.md](configuration.md#channel-options).

Connection-string notes:

| Setting | Why |
|---|---|
| `Max Pool Size` | Size deliberately for all app instances sharing the same server; early-ACK load can otherwise exhaust SQL Server's worker/connection budget. SqlClient keeps one pool per distinct connection string, and the channel always connects with `Enlist=false` and `Pool Blocking Period=AlwaysBlock`, so it has a pool of its own even when the transport, the durable-flow store, and your application use the same string; the limit applies to each pool, and to the second one the channel uses for a short time after a failed login (see *Failover* below). |
| `TrustServerCertificate=True` | Needed against dev/CI containers with self-signed certificates; use a real certificate in production instead. |
| `Database=...` | Must name an existing database — the packages create schema/tables, never the database. |

## Operational notes

- **Identifiers.** Use simple SQL Server identifiers for schema/table names: letters, digits, and
  underscores, not starting with a digit, at most 128 characters (`sysname`). Derived names —
  `{MessageTable}_ack_seq` and the `*_idx` indexes — reserve their suffix space by truncating the
  table stem, and validation rejects a channel configuration whose tables collide with each other
  or with the derived sequence name. Catalog verification also catches a name occupied by another
  component's object when stores share a schema.
- **Identity columns need a binary collation.** `correlation_id` (channel) and `flow_id`
  (durable-flow store) are compared ordinally; any non-binary collation folds something the library
  treats as distinct (case under `_CI_`, accents under `_AI_`). Auto-created tables get
  `COLLATE Latin1_General_100_BIN2`; verification rejects an operator-provisioned column whose
  collation is not `_BIN`/`_BIN2`. Because `=` pads trailing spaces under every collation, the
  library rejects correlation ids that begin or end with a space.
- **Correlation id length.** `correlation_id` is `nvarchar(400)`, matching
  `AsyncResponseChannelOptions.MaxCorrelationIdLength` (400); every channel rejects longer ids.
- **Poll intervals.** `ActivePollInterval` bounds cross-process response latency; `IdlePollInterval`
  bounds idle database load. Same-process deliveries never wait for either.
- **Heartbeats.** Keep `SubscriberHeartbeatInterval` (default 10 s) lower than
  `SubscriberHeartbeatTimeout` (default 30 s); publishers use the subscriber rows to decide whether
  to wait for live delivery. Rows no longer in the process's active snapshot are allowed to expire
  even if cleanup deletion failed. A round renews up to 1,000 rows per statement, and each statement
  may take half of the time between the interval and the timeout (10 s on defaults, never less than
  1 s), so one that hangs on a dead connection ends while the rows are still valid. Until then it is
  repeated beside itself on another connection, after 2.5, 7.5 and 17.5 s on defaults, because one
  failover can leave a whole pool of dead connections behind. After a statement
  cut short that way the limit doubles, within the time the rows have left, so a slow database still
  gets the renewal through. A statement that fails does not stop the round, so the rows behind it are
  renewed all the same. A failed round is retried on a short backoff (at most 1 s, never later than
  the interval); the first failure of a run logs a warning, later ones at most one per interval.
  A publish from the waiter's own process treats its live local subscription as live even while the
  row has lapsed. A statement locks the rows it writes and no others, so the heartbeat of a busy host
  does not hold up registrations and heartbeats of the other hosts, and hosts that all create their
  rows again at the same moment, as after an outage longer than the rows last, do not deadlock (1205).
- **Forward cursor.** Normal scans keep a forward `created_at, id` cursor per local subscription
  group. Caught-up polls revisit only the last database-clock tick, so a same-timestamp message with
  a lower random id is still picked up. A new subscription moves the cursor back to one second before
  its own start, because its own watermark decides what it can be given (one that ends moves
  nothing); acknowledged messages remain eligible for legitimate cross-process fan-out. A scan
  starts reading at the cursor, so a caught-up poll costs the same however many messages the
  correlation id has kept. To hold the server to that plan it names
  `{message_table}_correlation_created_idx` in a `FORCESEEK` hint: do not drop, rename or disable
  that index while hosts are running.
- **Late-commit lookback.** `created_at` is stamped when a response's INSERT runs, not when it
  commits, so a response can become visible *behind* a cursor that already read a later row. For a
  while after the cursor moves (twice the window), a pass revisits a lookback window behind it —
  half of `DeliveryConfirmationTimeout`, at most 2 s — and the next full sweep (every poll under the
  default `FullSweepInterval = null`) delivers it within its publisher's confirmation budget. The
  whole window is revisited at most once per poll interval (or once per lookback, if longer) per
  correlation id; passes in between read the last tick only and schedule a rescan. A commit slower
  than the window is left to history reconciliation and can route to recovery. Rows read again are
  not re-queued.
- **History reconciliation.** `HistoryReconciliationInterval` (default 5 s after the last completed
  reconciliation) starts a retained-history pass, one page per dispatch pass, so large histories add
  poll intervals to the discovery of late commits; it is linear in retained rows. A value above half
  of `DeliveryConfirmationTimeout` is treated as that half (2.5 s on defaults) unless the half is
  within one `ActivePollInterval`: without a push wake, a commit slower than the lookback is found by
  nothing else, and it has to be found before its publisher gives up on live delivery. Size waiter
  timeouts and `MessageRetention` accordingly. The interval, the lookback window, and seen-message
  aging run on the real monotonic clock, never on an injected `TimeProvider`.
- **Read time limit.** One loop looks for the responses of every waiter in the process, so no single
  read may hold it up. It waits at most half of `DeliveryConfirmationTimeout` (2.5 s on defaults) for
  a page of one id's messages, counts a longer read as a transient failure of that id, and goes
  on with the other ids. The read itself goes on without the loop, for the whole
  `DeliveryConfirmationTimeout` in all, and the id's next pass takes its rows, so a page that is
  merely slow (large envelopes, an overloaded database) still arrives. That limit doubles for a
  correlation id each time one of its reads runs into it, at most 16 times. A read that stays silent
  for three quarters of `DeliveryConfirmationTimeout` is repeated beside it on another connection, again
  and again, so that dead pooled connections do not cost a command timeout (30 s) each. Pages of retained
  history, and the envelopes of acknowledged messages, are read in the same way; while a page of history
  is on its way, the id's new responses arrive as ever.
  With a `DeliveryConfirmationTimeout` below 2 s the loop waits up to 30 s for any read.
- **Paging and backpressure.** `PendingMessageBatchSize` (default 64) sets the page size; a
  correlation gets at most 16 forward pages plus one reconciliation page per pass before yielding, and
  no further forward page once the pass has read for half of `DeliveryConfirmationTimeout`.
  Delivery is serialized per correlation id on a bounded (1,024-item) executor that the sweep admits
  to **without waiting**: when one id's executor is full (a waiter wedged in a slow `Until` predicate
  under a progress flood), the rest of that id's rows stay unclaimed in order and only that id is
  rescanned after one poll interval, while every other id keeps delivering. A failed delivery claim
  rewinds the cursor to its row at once, and a claim without an answer for half of
  `DeliveryConfirmationTimeout` is repeated beside it on another connection. The payload bodies of
  acknowledged and recovery-claimed rows are hydrated only when a waiter needs them, in statements of
  at most 1,000 ids (SQL Server's 2,100-parameter cap).
- **Sweep failures.** A pass, whether a full sweep or one over the ids this process has just
  published to, dispatches up to 8 correlation ids at a time, and one id's failure does not stop the
  others. When the first 8 ids of a pass all fail with a transient fault (the database is down), the
  rest of the pass is skipped and the logged exception carries the first 3 failures. With
  `FullSweepInterval` set, a sweep cut short this way, and an id whose own pass failed transiently,
  is retried after `min(FullSweepInterval, DeliveryConfirmationTimeout / 4)` instead of the full
  throttle. Pool exhaustion (SqlClient's "Timeout expired … obtaining a connection from the pool", an
  `InvalidOperationException`) is raised as a transient `TimeoutException`, so the retry policies and
  this breaker count it. A sweep that visited a waiter without failures is recorded on the
  `asyncresponse.channel.sweep.duration` histogram; one longer than half of
  `DeliveryConfirmationTimeout` logs a warning (at most once a minute), because past that point
  responses only the sweep delivers can be claimed for lost-subscriber recovery under live waiters.
- **Confirmation budget.** Keep `DeliveryConfirmationTimeout` long enough for the slowest expected
  live delivery (including one cross-process `ActivePollInterval` and a busy `Until` predicate), but
  short enough that a truly lost subscriber routes to recovery promptly. It takes responses away
  only from waits with a recovery callback; the others keep theirs. When a confirmation poll fails, or
  takes a second or longer, the waiter gets the whole time again from when the database answers, once
  per publish, which then takes up to three times as long: the waiter's process may notice later that
  the database is back. The poll sweep is how every
  cross-process response is delivered, so an `ActivePollInterval` or `FullSweepInterval` above half
  of `DeliveryConfirmationTimeout` logs a warning when the channel is constructed: a response can
  then reach its publisher's deadline before a sweep visits it, and is claimed for recovery while
  its waiter is live.
- **Stopping the host.** A delivery claim already sent when the channel is disposed is allowed to
  finish, for up to `DisposalDrainTimeout`, and the waiter receives its response. If that claim
  fails or does not finish, nobody knows whether the database applied it, so the waiter faults with
  `AsyncResponseIndeterminateDeliveryException` instead of being cancelled: a durable flow then
  restarts the step rather than waiting for a response that may already be consumed. So does a
  waiter that ends, by a stop, its timeout or its disposal, after a claim whose reply was lost,
  unless a later claim has found out what became of it. A claim not sent yet, because it is still
  waiting for a connection, has taken nothing: its waiter is cancelled like any other, and the
  response goes to recovery. A database that does not answer does not hold the waiters up: the
  channel waits for its own loops for 5 s at most, and then ends the waits.
- **Database outages.** When a response cannot be published because the database is unreachable or
  failing over, the ingress retries for a few seconds and then leaves the message to the transport,
  which delivers it again or dead-letters it by its own policy. The waiter is not failed with the
  database's error. That covers every failed connection attempt, whatever its reason, and a server
  that cannot take the write at the moment (see *Transient faults*). An error that retrying cannot
  fix, such as an envelope the database refuses, is still sent to the waiter as the response's
  failure. A direct `SetResponse` caller gets the driver's own exception either way, or an
  `InvalidOperationException` that says so when it was a database without writes that knew of no waiter
  (see *Failover* below).
- **After an outage.** A waiter's row expires when no heartbeat reaches the database for
  `SubscriberHeartbeatTimeout`, and a publisher can be back before the waiter has renewed it. After
  an outage long enough to cost waiters their rows, a publisher that counts no waiter therefore does
  not run a recovery callback right away. For the time that a live waiter may need to renew its row
  (20 s on defaults, see [recovery.md](recovery.md#database-channels-a-subscriber-count-of-zero-after-an-outage))
  after the database has answered its process again, the publish waits and counts again every second. The response goes to the waiter as soon as
  its row is back, or to the callback at the end; no delivery attempt is spent on that. When the host
  stops meanwhile, the publish fails with `RecoveryStateUnconfirmedException`, and the transport
  delivers the response again. A response transport on the same database only starts to deliver when
  the database is back; one on another server spends attempts during the outage, except Kafka and
  RabbitMQ, which count none for up to [four minutes](recovery.md#recovery-state-durability). Outages in quick
  succession share
  one such period, so a database that keeps going away does not put callbacks off for ever. The
  publisher only knows about outages its own process has run into: one that made no store call while
  the database was away runs the callback at once. A publish whose stored response has disappeared
  before a waiter took it, as a failover to a replica without the latest commits can do, fails the
  same way instead of counting as delivered.
- **Failover.** SqlClient answers every open with the last error for a while after a failed connect
  (`Pool Blocking Period`, 5 s at first and up to a minute later), whether or not the server is back.
  That keeps the waiters of a process from trying a login each, so the channel turns it on whatever
  the configured connection string says; sessions the pool still has go on being used. But the
  channel's subscriber rows live for 30 s only, so it logs in past the pool by itself, one attempt at
  a time, at intervals that grow from a few milliseconds to a second, and it starts the pool afresh as
  soon as that works, at most once every 10 s. When the pool refuses again within that time, the
  channel's callers take their connections from a second pool until it works again. A login the server
  refuses (18456) is tried less and less often, every half minute in the end: a lock-out policy counts
  each attempt. When any statement of the channel is refused because the database is read-only (3906, a
  former primary that is a readable secondary now), the channel clears both pools, at most once every
  10 s, and the next attempt goes where the server's name leads by then. A secondary goes on answering
  reads but may lack the newest rows, so the channel does not believe one that no waiter is there, which
  waits are registered, or that a response is still stored. Such a question fails like a refused write, and
  the publish with it, so the transport delivers the response again. The same goes for a write that finds no
  row there, because SQL Server refuses a write only when there is a row to change: the claim for a recovery
  callback, or a repeated insert. The delete of a finished wait's rows is repeated once on a new connection.
  The transport and the durable-flow store keep the connection string's own setting, because they may
  share your application's pool. Set `Pool Blocking Period=NeverBlock` there: without it a process can
  stay away from a server that is back for up to a minute, longer than a claimed message's `LockTimeout`
  (30 s) and about as long as a flow's lease (60 s).
- **Ambient transactions.** The channel's connections are opened with `Enlist=false`, whatever the
  configured connection string says, so its statements never join an ambient `System.Transactions`
  transaction (`TransactionScope`). Every channel statement is its own autocommit by design — a
  delivery or recovery claim, a subscriber row and a published response must be visible to other
  processes immediately, and the publish protocol (insert, then wait for another process to claim
  the row) cannot complete inside a transaction that commits later. So a response published inside
  a scope is stored and delivered at once and is **not** undone if the scope rolls back; publish it
  after the commit when it must depend on the outcome. The channel's background loops never run in
  the context of the request that created the first waiter (its `Activity`, log scope or
  transaction).
- **Publishing in a transaction.** The transport's publish does follow the configured `Enlist`
  setting, so a job published inside a `TransactionScope` commits or rolls back with the scope. This
  works only while the scope has one connection: use the transport's connection string for your own
  statements, and close your connection before you publish, so that SqlClient hands the publish the
  connection you used. A second one needs a distributed transaction, which .NET supports on Windows
  only, and there only with `TransactionManager.ImplicitDistributedTransactions` turned on;
  otherwise the publish fails. Inside a scope a publish is tried once, whatever `PublishMaxAttempts`
  says. If it fails, let the scope roll back and repeat your whole unit of work: after some errors,
  a deadlock (1205) among them, the server has already rolled the transaction back, and whatever you
  still run in the scope would commit on its own. A publish locks nothing but its own row, so an
  open scope holds up neither the publishes nor the acknowledgements of others. The two pieces of
  work that ride on a publish stay out of the caller's transaction: the dead-letter prune, which
  starts in the background once the transaction has ended (during it, the prune could wait for locks
  the transaction holds), and the startup DDL (rolled back with the caller, it would take the table
  away from a store that believes it exists). A pooled session keeps the isolation level its last
  user set, and SQL Server refuses `READPAST` under SERIALIZABLE, which a `TransactionScope` has by
  default; the transport's claim and prune therefore set READ COMMITTED for themselves, so your
  transactions may share the transport's connection string.
- **Transient faults.** Deadlock 1205, lock timeout 1222, snapshot conflict 3960, Azure SQL
  throttling codes, a server that is starting, stopping or failing over (a read-only database 3906,
  one still recovering 922, an availability replica in the wrong role 976 and 983), one that is out
  of memory, disk or log space (severity 17), and broken connections are retried with bounded backoff
  on a publish's count of live waiters, on the response insert, the recovery claim at the end of the
  confirmation wait, and the transport enqueue; the confirmation poll reads them as "not yet delivered"
  until its deadline. Subscriber registration is not retried: a failure there fails the waiter
  registration, before its trigger runs.
- **Dead-letter retention.** Set the transport's `DeadLetterRetention` if operators do not inspect
  dead-letter rows indefinitely. The prune runs after a publish at most once a minute per process,
  in `DELETE TOP (1000)` batches drained for up to 2 s, and never fails the publish it follows. The
  channel's expired-row prunes use the same bounded loop, throttled by `PruneInterval`. They ride on
  publishes, registrations and recovery lookups, remove the expired rows of every correlation id,
  those a crashed process left behind among them, skip rows another session holds, and wait at most
  half a second for any other lock. In a deadlock with a statement that renews a row they are the ones
  to give way (`DEADLOCK_PRIORITY LOW`). Each batch turns `NOCOUNT` off for itself, so a server-wide
  `SET NOCOUNT ON` cannot end a drain after one batch.
- **Monitoring.** Watch table size, dead-letter count, connection usage, and lock waits from your
  database tooling. AsyncResponse reports library metrics, not database-native queue depth.
