# PostgreSQL channel and transport

[← Back to README](../README.md)

`AsyncResponse.Channels.PostgreSQL` and `AsyncResponse.Transports.PostgreSQL` let one PostgreSQL
database act as both the durable response/recovery channel and the worker/response-ingress transport.
They are separate NuGet packages because apps often want only one side: for example, PostgreSQL for
recovery but an external broker for worker dispatch, or Redis/NATS for responses but PostgreSQL for a
simple durable worker queue. The [SQL Server pair](sqlserver.md) mirrors this design.

## Channel architecture

The channel keeps payloads out of `NOTIFY`. Publishing writes the serialized response envelope to
`asyncresponse_channel_messages`, then sends a notification whose payload is only the correlation
id (at most 400 characters, `AsyncResponseChannelOptions.MaxCorrelationIdLength`, so always under
PostgreSQL's 8,000-byte payload limit). Local listener loops load pending rows from the table and
deliver them to live waiters.

`NOTIFY` is only a wake hint. Signals are coalesced in a bounded in-process channel, and the
periodic safety sweep remains authoritative. For each subscribed correlation id the reader keeps a
stable `created_at, id` keyset cursor across dispatch passes, with bounded pages per pass and
periodic reconciliation for late commits, so terminal responses beyond the first progress batch
are reached without monopolizing other correlations.

Active waiters write rows to `asyncresponse_channel_subscribers`; one channel-level loop snapshots
the registrations still active locally and extends only those rows, with one statement per
heartbeat interval. A publisher first checks for live subscribers. If none exist, it routes to
lost-subscriber recovery, unless waits are registered for the id and none of them has a recovery
callback: it then stores the response for `MessageRetention`, for a waiter that is alive but cut off
from the database. Otherwise it inserts a message row and waits for delivery confirmation:

1. Same-process delivery completes an in-memory confirmation immediately.
2. Cross-process delivery sets `acked_at` (plus `acked_seq`, drawn from the message table's own
   sequence, `{message_table}_ack_seq`), which the publisher polls as a fallback.
3. If no waiter confirms before `DeliveryConfirmationTimeout` and a registration of the id has a
   recovery callback, the publisher atomically sets `recovery_claimed = true` while `acked_at IS NULL`
   and dispatches the persisted recovery callback. Without a callback nobody else can take the
   response, so it stays stored and its waiter takes it when it is ready, for example once a slow
   `Until` predicate has finished with an earlier message. A response that no registered callback
   takes, such as progress, is stored again for the waiter.

That last claim is the race guard: a slow live waiter and the recovery callback cannot both own the
same response. Row expiries and delivery watermarks use the database clock, so app-side
clock skew cannot drop or resurrect messages. `acked_seq` and each subscription's registration
draw from the same monotonic sequence, which separates "acked before this waiter registered"
(history, not redelivered) from "acked to a fan-out group including this waiter" (delivered) even
within one server-clock tick. The one conservative residual: a claim whose sequence draw stalled
across ticks resolves as history, never as a replayed response. The same-process fast path honors
this too: an idempotent duplicate publish (a retry carrying the same message id) dispatches with the
stored row's settlement columns, so it cannot replay an already-consumed response to a waiter that
registered after the ack.

## Recovery state

`asyncresponse_recovery_state` stores one row per waiter registration, keyed by correlation id and
registration id. Shared-correlation waits therefore survive redeploys: if several waiters registered
callbacks for the same correlation id, a late response dispatches all stored registrations.

A registration is written once, when the waiter is created, and is not refreshed while the waiter
lives. It expires `RecoveryStateExpiry` later — or, for a waiter whose timeout (explicit, or
`DefaultTimeout`) is longer than that, when the wait itself ends, so the tail of a long wait keeps
its recovery.

The Core watchdog scans the same table through `IRecoveryStateScanner` and checks live waiters through
`IActiveSubscriberProbe`, so `AddAsyncResponseRecoveryCheck()` works with PostgreSQL exactly like
Redis, NATS, SQL Server, or MongoDB.

## Transport architecture

The transport uses one queue table, `asyncresponse_transport_messages`, with a logical `queue` column:

| Logical queue | Default | Purpose |
|---|---|---|
| `WorkerQueue` | `worker` | Serialized `WorkerJobEnvelope` rows consumed by `PostgreSqlWorkerSubscriber`. |
| `ResponseQueue` | `response` | Raw response JSON rows consumed by `PostgreSqlResponseIngressSubscriber`. |
| `DeadLetterQueue` | `deadletter` | Poison rows and failures that happen after early ACK. |

Subscribers claim work with `FOR UPDATE SKIP LOCKED`, increment `attempts`, and set a row-local
`lock_id`/`locked_until`. `AckAfterHandlerCompletes` deletes the row after the handler succeeds and
releases it for redelivery on failure. Both settlements are fenced on `lock_id`, so they are
idempotent, and a transient fault on one is retried until `LockTimeout` has passed. So an outage
shorter than about two thirds of the lease does not make a finished job run again. Once the host is
stopping there is a third of `LockTimeout` for it, but no more than `ShutdownTimeout`. A try that gets
no answer is given up after a quarter of `LockTimeout`, the later ones after half, and repeated on
another connection. A release while the subscriber is stopping is not retried; the lease lapses to the
same effect. `AckAfterEnqueue` deletes the row after it enters a bounded background queue; if the
handler later fails, the original row is already acknowledged, so the dispatcher writes a dead-letter
row, for which it tries as long as for an ACK, and invokes `OnBackgroundFailure`. A publish that is retried
because its reply was lost keeps its id (`ON CONFLICT (id) DO NOTHING`), so it adds no second row
while the first is still in the queue. If a subscriber has already finished that job and deleted its
row, the retry inserts it again and the job runs again: delivery is at least once.

A publish of an immediately claimable row sends `NOTIFY` on `NotificationChannel` (default
`asyncresponse_transport_notify`) with the queue name as payload, waking that queue's subscribers
in every process; `WorkerSubscriber.EmptyPollDelay` / `ResponseSubscriber.EmptyPollDelay` (default
250 ms) is the polling fallback. A NAK and a delayed publish send no wake: the row is not claimable
until its delay has passed, and the next poll after that picks it up.

That `NOTIFY` has a price. PostgreSQL commits the transactions that send one strictly one after the
other, across all databases of the server, and each keeps the next one waiting until its own commit is
on disk. So they cannot share a flush, and the slower a flush is, the fewer jobs can be published.
Measured with 64 publishers at once: 3,400 jobs per second on a local disk, against 14,500 without the
`NOTIFY`; and with a flush of 2 ms, as on network storage or with a synchronous standby, 390 against
15,600. Where that is too few, set `NotifyOnPublish = false`. Publishes then send no `NOTIFY`, and a
subscriber finds a new job at its next poll (`EmptyPollDelay`).

After a failover behind a name that moves to the new primary, connections opened before it moved lead
to the former primary. That refuses every write. The transport then clears the data source's pool, at
most once every 10 s, and its next attempt goes where the name leads by then. That is the application's
own pool when it shares the data source.

The claim orders by `(available_at, created_at)` — availability order, which equals publish order
for every row that was neither delayed nor released for retry — and the dequeue index
`{message_table}_ready_idx` is keyed on exactly `(queue, available_at, created_at)`, so a claim is
one ordered index descent that stops at the first unleased row. It passes over the leased rows ahead of
that one, but not over those of durable flows that wait: with every renewal of its lease the row of a
waiting flow moves to the end of the lease (`available_at`).

Response ingress reads the correlation id from `CorrelationIdHeader` first, then from configured JSON
paths such as `CorrelationId`, `CustomParameters.CorrelationId`, and nested JSON strings.

## Schema creation

Both packages can create their schema, tables, and indexes on startup (`AutoCreateSchema = true`,
the default). Channel, transport, and the PostgreSQL durable-flow store take the same
transaction-scoped advisory lock for the configured schema before DDL runs, because
`CREATE ... IF NOT EXISTS` can still race through the system catalogs when several processes start
together. The channel looks its objects up in the catalog first, without a lock, and when none is
missing, which is the ordinary start, it runs no DDL and never asks for the advisory lock: a large
fleet can start at once, and a role without the right to create can run the channel (see
[Rights of the runtime role](#rights-of-the-runtime-role)). The startup DDL of all three runs under
the same bounds:

- Every DDL transaction starts with `SET LOCAL lock_timeout = '5s'`, before it takes the advisory
  lock, so neither the advisory lock nor a table lock is waited for longer than 5 s.
- Only objects the catalog shows missing are altered or built. `ALTER TABLE … ADD COLUMN IF NOT
  EXISTS` and `CREATE INDEX IF NOT EXISTS` take their table lock *before* they find the object
  present, so they are not run unconditionally; on an up-to-date schema the startup DDL takes no
  table lock at all.
- Work whose run time grows with the table — a `jsonb` → `text` conversion, an index build on an
  existing table, the channel's column additions — runs in its own transaction after the
  schema-wide advisory lock is released, under an advisory lock scoped to the table
  (`asyncresponse:ddl:{schema}.{table}`) and an hour-long command timeout. Other stores sharing the
  schema never wait for it.
- A failed attempt — a lock wait that timed out, or any server error from that long-running work
  except a name collision (a `statement_timeout`, a view or rule depending on a converted column, a
  full disk) — is retried after a jittered 30–60 s window; until then the store's operations on
  that host fail at once, naming the cause. A non-server failure (a dropped connection) and a
  transient fault the server ends immediately — deadlock (40P01), serialization failure (40001),
  server shutdown (57P01) — latch nothing: the next operation runs the DDL again.
  The durable-flow store's expiry index is no part of this: that it cannot be built on an existing table
  is a warning there ([why](durable-flow-state-stores.md#schema-ownership-and-fail-fast-behavior)).
- In the transport, one attempt runs at a time, shared by every operation waiting for it; a caller's
  cancellation ends only that caller's wait and does not roll back a conversion or index build.
- In the channel, one attempt runs at a time as well, and the operations that wait for it share its
  failure instead of making an attempt each. It belongs to the operation that began it: when that one
  is cancelled, the next makes a new attempt.

Find a lock holder that makes the DDL time out in `pg_locks` joined to `pg_stat_activity`.

Set `AutoCreateSchema = false` when migrations own the schema. Keep channel and transport table names
distinct even when they share the same schema. With `AutoCreateSchema = false`, both packages verify
the operator-provisioned relations against the catalog at first use — tables, columns, indexes, and
the deterministic-collation requirement on identity columns (see
[Operational notes](#operational-notes)). An absent table is assumed not yet migrated and re-checked
on the next operation: until then the channel's operations fail naming the tables to create, and the
transport's with PostgreSQL's own error. A present table with the wrong shape throws with the fix
instead of failing at the first publish or claim.

### Creating the channel tables yourself

With `AutoCreateSchema = false` the channel needs these three tables, the sequence, and the four
indexes before its first operation (names shown for the defaults):

```sql
CREATE TABLE public.asyncresponse_recovery_state (
    correlation_id text NOT NULL,
    registration_id uuid NOT NULL,
    state_json text NOT NULL,
    expires_at timestamptz NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (correlation_id, registration_id)
);
CREATE INDEX asyncresponse_recovery_state_expires_idx
    ON public.asyncresponse_recovery_state (expires_at);

CREATE TABLE public.asyncresponse_channel_messages (
    id uuid PRIMARY KEY,
    correlation_id text NOT NULL,
    envelope_json text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    acked_at timestamptz NULL,
    acked_seq bigint NULL,
    recovery_claimed boolean NOT NULL DEFAULT false
);
CREATE SEQUENCE public.asyncresponse_channel_messages_ack_seq AS bigint;
CREATE INDEX asyncresponse_channel_messages_correlation_created_idx
    ON public.asyncresponse_channel_messages (correlation_id, created_at);
CREATE INDEX asyncresponse_channel_messages_expires_idx
    ON public.asyncresponse_channel_messages (expires_at);

CREATE TABLE public.asyncresponse_channel_subscribers (
    correlation_id text NOT NULL,
    registration_id uuid NOT NULL,
    instance_id text NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (correlation_id, registration_id)
);
CREATE INDEX asyncresponse_channel_subscribers_expires_idx
    ON public.asyncresponse_channel_subscribers (expires_at);
```

What verification requires of them:

- **Names.** The sequence and the indexes are looked up by name: `{message_table}_ack_seq`,
  `{message_table}_correlation_created_idx`, and `{table}_expires_idx`.
- **Columns.** Exactly these types, nullability, and primary keys. An extra column is accepted when
  an insert that does not name it still succeeds: nullable, defaulted, identity, or generated.
- **Defaults.** `created_at` and `recovery_claimed` need exactly the defaults shown; the default of
  `registered_at` is optional.
- **Indexes.** Plain btree indexes over exactly these columns: not unique, not partial.
- **Sequence.** `bigint` with increment 1, `CACHE 1`, `NO CYCLE`, and the full `bigint` maximum, all
  of which the statement above gets by default.
- **Permanent relations**, not `UNLOGGED` or temporary, and a deterministic collation on
  `correlation_id` (see [Operational notes](#operational-notes)).

### Rights of the runtime role

Once its objects exist, the channel needs only data rights (names shown for the defaults):

```sql
GRANT USAGE ON SCHEMA public TO app_user;
GRANT SELECT, INSERT, UPDATE, DELETE
    ON public.asyncresponse_channel_messages,
       public.asyncresponse_channel_subscribers,
       public.asyncresponse_recovery_state
    TO app_user;
GRANT USAGE ON SEQUENCE public.asyncresponse_channel_messages_ack_seq TO app_user;
```

`LISTEN` and `NOTIFY` take no right, which also means that no right keeps other roles away from them:
see *Notification channel* under [Operational notes](#operational-notes).

The rights above are enough with `AutoCreateSchema = true` too, as long as there is nothing left to
create. The first start, and an upgrade that adds something
([Upgrading a manually managed schema](#upgrading-a-manually-managed-schema) lists what), need
`CREATE` on the schema, `CREATE` on the database if the schema itself does not exist yet, and
ownership of a table that gets a new column or index. A start that lacks one of these rights fails
naming what is missing; a forgotten `GRANT` on a table is PostgreSQL's own `permission denied for
table …`.

### Creating the transport table yourself

With `AutoCreateSchema = false` the transport needs this table and its indexes (names shown for the
defaults):

```sql
CREATE TABLE public.asyncresponse_transport_messages (
    id uuid PRIMARY KEY,
    queue text NOT NULL,
    payload_json text NOT NULL,
    headers_json text NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    available_at timestamptz NOT NULL DEFAULT now(),
    locked_until timestamptz NULL,
    lock_id uuid NULL,
    attempts integer NOT NULL DEFAULT 0,
    dead_letter_reason text NULL
);
CREATE INDEX asyncresponse_transport_messages_ready_idx
    ON public.asyncresponse_transport_messages (queue, available_at, created_at);
CREATE INDEX asyncresponse_transport_messages_created_idx
    ON public.asyncresponse_transport_messages (created_at);
```

The rules for columns, defaults, indexes and permanent relations are those of the channel's tables
above. The indexes are looked up by name, `{message_table}_ready_idx` and
`{message_table}_created_idx`. Without the second one the transport's operations fail and name the
statement that creates it; without the first they work, and a warning says that claims get slower as
the backlog grows.

The role the application connects with needs `USAGE` on the schema and `SELECT`, `INSERT`, `UPDATE`
and `DELETE` on the table, nothing else. That is enough with `AutoCreateSchema = true` as well once
the table and both indexes are there: the transport reads the catalog first and runs no DDL when
nothing is missing.

### Rights of a remote responder

A remote system that answers through the response queue has to insert rows into the transport's table.
The worker queue is in the same table, and a row there is a job: it can call any service registered in
your container, unless [an allowlist](security.md#callback-authorization-opt-in-allowlist) says
otherwise. So the right to answer is also the right to run jobs, until the database tells the two apart.
Give the remote system a role of its own, with the right to fill in the four columns that make up a
response, and a row-level policy that lets it into the response queue only (names shown for the
defaults; `app_user` is the role your application connects with):

```sql
CREATE ROLE responder LOGIN PASSWORD 'choose-one';
GRANT USAGE ON SCHEMA public TO responder;
GRANT INSERT (id, queue, payload_json, headers_json)
    ON public.asyncresponse_transport_messages TO responder;

BEGIN;
ALTER TABLE public.asyncresponse_transport_messages ENABLE ROW LEVEL SECURITY;
CREATE POLICY asyncresponse_application ON public.asyncresponse_transport_messages
    TO app_user USING (true) WITH CHECK (true);
CREATE POLICY asyncresponse_responder ON public.asyncresponse_transport_messages
    FOR INSERT TO responder WITH CHECK (queue = 'response');
COMMIT;
```

With row-level security on, a role that has no policy sees an empty table. Only the table's owner,
superusers and roles with `BYPASSRLS` are exempt. So do not leave out the first policy: without it the
application's subscribers find no more jobs, and nothing says why. If you have
[named reply targets](operations.md), list the queue of each in the second policy. An insert into any
other queue then fails with `new row violates row-level security policy`. The responder may not read the
table, so it cannot name a column in `ON CONFLICT` or use `RETURNING`; `ON CONFLICT DO NOTHING` works, and
makes a repeated insert of the same `id` safe. It may still send a `NOTIFY`, which takes no right.

### Upgrading a manually managed schema

Schemas created by earlier builds need the changes below. With `AutoCreateSchema = true` the store
applies them itself on first start, under the bounds above; with `AutoCreateSchema = false` it fails
(or, for the dequeue index, warns) with the statement to run.

**Channel ack sequence.** The message table needs `acked_seq` and its sequence (names shown for the
default `public.asyncresponse_channel_messages`; the sequence is always `{message_table}_ack_seq` in
the same schema):

```sql
ALTER TABLE public.asyncresponse_channel_messages ADD COLUMN IF NOT EXISTS acked_seq bigint NULL;
CREATE SEQUENCE IF NOT EXISTS public.asyncresponse_channel_messages_ack_seq AS bigint;
```

The column is nullable and the migration is safe to run while older hosts are still up: rows they
ack carry no sequence and fall back to the timestamp watermark rule.

**Transport dequeue index.** The claim needs `{message_table}_ready_idx` over
`(queue, available_at, created_at)`. The previous `{message_table}_claim_idx` over
`(queue, available_at, locked_until, created_at)` cannot serve the claim's order, so draining a
burst of K rows cost O(K²). On an operator-managed schema the new index is verified when present and
only warned about when absent (it is claim performance, not correctness). Build it without a write
lock, and drop the old one once no host runs the previous build:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS asyncresponse_transport_messages_ready_idx
    ON public.asyncresponse_transport_messages (queue, available_at, created_at);
DROP INDEX CONCURRENTLY IF EXISTS public.asyncresponse_transport_messages_claim_idx;
```

On an auto-created schema the store builds the missing index itself with a plain `CREATE INDEX`,
which holds a SHARE lock that blocks every write to the queue table (publishes, claims, acks, NAKs,
lease renewals — older hosts' included) while it runs. It never drops the old index: `DROP INDEX`
needs ACCESS EXCLUSIVE on a live queue, so that is the operator's call. Its 5 s lock wait outlasts
an ordinary autovacuum but not a lock that does not yield (an anti-wraparound autovacuum, a manual
`VACUUM`/`ANALYZE`, a long-running or idle-in-transaction writer); on such a table each attempt
parks every statement on the queue for those 5 s, then fails without changing anything and retries
after the 30–60 s window. On a large table (retained dead letters, parked durable-flow timers) run
the `CONCURRENTLY` build above **before** rolling out, after the `text` conversion below. An index
that exists but is not yet valid (a `CONCURRENTLY` build still running, or one that failed) is a
warning, not a failure; a host starting meanwhile neither waits for it nor builds its own. If a
concurrent build failed, drop the invalid index and run it again.

**Channel `text` columns.** The channel's `envelope_json` (message table) and `state_json` (recovery
table) are `text` as well. With `AutoCreateSchema = true` the store converts them itself; with
`AutoCreateSchema = false` it refuses a table still on `jsonb`. Each statement rewrites its table
under an ACCESS EXCLUSIVE lock, so run them in a maintenance window if the tables are large (names
shown for the defaults):

```sql
ALTER TABLE public.asyncresponse_channel_messages
    ALTER COLUMN envelope_json TYPE text USING envelope_json::text;
ALTER TABLE public.asyncresponse_recovery_state
    ALTER COLUMN state_json TYPE text USING state_json::text;
```

**Transport `text` columns.** `payload_json`/`headers_json` are `text`, like the channel's and the
durable-flow store's document columns: `jsonb` rejects the `\u0000` escape System.Text.Json emits
for U+0000 (so a job carrying a NUL was unpublishable) and re-sorts object keys (moving a `$type`
discriminator). On an auto-created schema the first start converts an existing table once, in one
`ALTER TABLE … ALTER COLUMN … TYPE` that **rewrites the table under an ACCESS EXCLUSIVE lock**,
blocking every statement on the queue while it runs. On a table with a large dead-letter backlog,
prune first or run the statement below by hand in a maintenance window. A role-level
`statement_timeout` still applies; a conversion it cuts short rolls back and is retried after the
30–60 s window. With `AutoCreateSchema = false` the store refuses a table still on `jsonb` with this
migration:

```sql
ALTER TABLE public.asyncresponse_transport_messages
    ALTER COLUMN payload_json TYPE text USING payload_json::text,
    ALTER COLUMN headers_json DROP DEFAULT,
    ALTER COLUMN headers_json TYPE text USING headers_json::text,
    ALTER COLUMN headers_json SET DEFAULT '{}';
```

For a large table, the order is: this `ALTER` in a maintenance window, then the `CONCURRENTLY`
index build, then the rollout — once the index exists the store takes no lock on the table at all.

**The conversion is one-way.** A previous-build host verifies these columns as `jsonb` at startup,
so once any host has converted the table a previous-build host that **restarts** fails (and with it
every publish) until it runs the new build; already-running old hosts keep working through the
assignment cast. Plan the rollout so no previous-build host restarts after the first new host
starts. Rolling back needs the reverse `ALTER … TYPE jsonb USING payload_json::jsonb` (and the
`headers_json` default), which fails on any row holding a `\u0000` escape: delete or repair those
rows first.

Objects you attached to the `jsonb` columns yourself — a GIN or expression index, a view, a rule, a
generated column — make the automatic conversion fail (PostgreSQL will not change the type of a
column they depend on), and every retry queues an ACCESS EXCLUSIVE request on the queue table. Drop
them before the upgrade and recreate them afterwards; an expression index over
`payload_json::jsonb` would make every publish carrying a `\u0000` fail again.

A NUL in a failure's exception message is replaced with U+FFFD in `dead_letter_reason`, since a
PostgreSQL `text` value cannot hold one.

## Configuration checklist

```csharp
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("PostgreSQL")! +
    ";No Reset On Close=true;Max Auto Prepare=20"));

builder.Services.AddAsyncResponse()
    .WithPostgreSqlChannel(options =>
    {
        options.SchemaName = "public";
        options.RecoveryStateTable = "asyncresponse_recovery_state";
        options.MessageTable = "asyncresponse_channel_messages";
        options.SubscriberTable = "asyncresponse_channel_subscribers";
        options.NotificationChannel = "asyncresponse_channel_notify"; // Follows SchemaName: leave it out in another schema.
        options.DeliveryConfirmationTimeout = TimeSpan.FromSeconds(5);
    })
    .WithPostgreSqlTransport(options =>
    {
        options.SchemaName = "public";
        options.MessageTable = "asyncresponse_transport_messages";
        options.NotificationChannel = "asyncresponse_transport_notify";
        options.WorkerQueue = "worker";
        options.ResponseQueue = "response";
        options.DeadLetterQueue = "deadletter";
        // Early ACK (WorkerSubscriber.UseAckAfterEnqueue) with durable flows also needs
        // AllowEarlyAckWorkerSubscriber = true — see transport-semantics.md.
    })
    .WithPostgreSqlDurableFlows(options =>
    {
        options.SchemaName = "public";
        options.TableName = "asyncresponse_flow_state";
        options.StateExpiry = TimeSpan.FromDays(14);
    });
```

The values shown are the defaults. Every option and its default is listed in
[configuration.md](configuration.md#channel-options).

Recommended Npgsql connection-string settings:

| Setting | Why |
|---|---|
| `No Reset On Close=true` | Avoids `DISCARD ALL` on every pooled check-in. AsyncResponse's `LISTEN` connections come from the same pool and run `UNLISTEN *` before they go back to it (on channel disposal, on every listen reconnect, and on every transport subscriber restart), so pooled query connections need no reset for listener state. Teardown waits at most 1 s for the `UNLISTEN` (the rest finishes in the background). A failed `UNLISTEN` on a still-open connection is retried once with a 30 s timeout; if that fails too, the data source's pool is cleared so the listening connection is never reused — the application's own pool when it shares the data source. Each clear is logged (a warning at most once a minute). |
| `Max Auto Prepare=20` | Keeps the recurring table queries prepared across reuse, reducing parse/plan CPU under load. |
| `Maximum Pool Size` | Size deliberately for all app instances sharing the same server; early-ACK load can otherwise exhaust PostgreSQL's `max_connections`. |

## Operational notes

- **Identifiers.** Use simple PostgreSQL identifiers for schema/table/notification names: letters,
  digits, and underscores, not starting with a digit, at most 63 characters (PostgreSQL silently
  truncates longer names, so validation rejects them). Derived names — `{MessageTable}_ack_seq` and
  the `*_idx` indexes — reserve their suffix space by truncating the table stem, and validation
  rejects a configuration whose name plan collides (a table occupying a derived name, or two
  near-cap tables deriving the same index name). When the channel, transport, and durable-flow
  store share one schema, each also verifies its relations against the catalog (kind and, for
  indexes, owning table), so a name occupied by another component's object fails startup with a
  rename error instead of `CREATE ... IF NOT EXISTS` silently skipping the DDL.
- **Identity columns need a deterministic collation.** `correlation_id`/`registration_id`
  (channel), `queue` (transport), and `flow_id` (durable-flow store) are compared ordinally; a
  non-deterministic ICU collation folds distinct ids onto one key, so lookups cross-match. Catalog
  verification fails actionably on such a column (`"C"` always qualifies) and needs
  **PostgreSQL 12+** (`pg_collation.collisdeterministic`).
- **The channel's `LISTEN` needs a session-pooled or direct connection.** Behind a transaction- or
  statement-mode pooler (PgBouncer `pool_mode = transaction`, most serverless proxies) the `LISTEN`
  runs on a server connection that goes straight back to the pool, and no notification ever reaches
  the channel. It then logs `PostgreSQL LISTEN loop failed` every reconnect cycle and runs on the
  sweep alone (the wake-down cadence below), so cross-process responses arrive up to 1.25 s late and
  more of them race the publisher's confirmation budget. Register the data source the channel uses
  against the server directly or through a session-mode pool; the rest of the application can keep
  a transaction-mode pooler. A pool that hands the delivery probe back to the same server
  connection can pass it by luck, so do not rely on the probe to detect this.
- **Notification channel.** A PostgreSQL notification channel belongs to the database, not to a schema,
  and `LISTEN` and `NOTIFY` take no right. Whoever may connect to the database can listen to a name, read
  the correlation ids of the responses that are published on it, and send notifications that make every
  listening host look into its tables. So `NotificationChannel` is part of an application's namespace, like
  its schema, and the default follows `SchemaName`: `asyncresponse_channel_notify` in `public`, and
  `asyncresponse_channel_notify_{SchemaName}` in any other schema (a schema name of more than 34
  characters is cut and completed with a hash). That keeps applications apart, not tenants who do not
  trust each other, because a name can be guessed: give each of those a database of its own.
  All hosts of one schema need the same name. Between hosts with different ones a response is found by
  the next full sweep (`FullSweepInterval`, 5 s), and by then its publisher may have handed it to the
  wait's recovery callback. Earlier versions used `asyncresponse_channel_notify` in every schema. While
  their hosts are replaced in a schema other than `public`, that is what happens between old and new
  ones; set `NotificationChannel` to the old name if you would rather keep it.
- **LISTEN liveness.** A `LISTEN` counts only once a delivery probe comes back: the listen
  connection sends itself a `NOTIFY` and must receive it within 5 s. The same probe runs after 10 s
  without a notification, so a half-open socket or a connection that stopped receiving fails into
  the reconnect path (backoff from 100 ms to 5 s; a `LISTEN` that stayed up at least 5 s resets it).
  Each proven `LISTEN` triggers one immediate full sweep for the notifications published while none
  was up.
- **Sweep cadence.** `FullSweepInterval` (default 5 s) throttles the safety sweep only while a
  proven `LISTEN` is up. Before the first one and from any listen failure until the next, the sweep
  is the only cross-process wake and runs every `min(FullSweepInterval, DeliveryConfirmationTimeout
  / 4)` — 1.25 s on defaults. A pass, whether a full sweep or one over the ids a burst of
  notifications named, dispatches up to 8 correlation ids at a time, and one id's failure does not
  stop the others. When the first 8 ids of a pass all fail with a transient fault (the database is
  down), the rest of the pass is skipped and the logged exception carries the first 3 failures; a
  requested sweep cut short this way, and an id whose own pass failed transiently, is retried after
  that same floor rather than the full throttle. A sweep that visited a waiter without failures is
  recorded on the `asyncresponse.channel.sweep.duration` histogram; one longer than half of
  `DeliveryConfirmationTimeout` logs a warning (at most once a minute), because past that point
  responses only the sweep delivers can be claimed for lost-subscriber recovery under live waiters.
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
  row has lapsed.
- **Forward cursor.** Normal scans keep a forward `created_at, id` cursor per local subscription
  group. Caught-up polls revisit only the last database-clock tick, so a same-timestamp message with
  a lower random id is still picked up. A new subscription moves the cursor back to one second before
  its own start, because its own watermark decides what it can be given (one that ends moves
  nothing); acknowledged messages remain eligible for legitimate cross-process fan-out. A scan
  starts reading at the cursor, so a caught-up poll costs the same however many messages the
  correlation id has kept.
- **Late-commit lookback.** `created_at` is stamped when a response's INSERT runs, not when it
  commits, so a response can become visible *behind* a cursor that already read a later row. For a
  while after the cursor moves (twice the window), a pass revisits a lookback window behind it —
  half of `DeliveryConfirmationTimeout`, at most 2 s — and the late commit's own wake delivers it
  within its publisher's confirmation budget. The whole window is revisited at most once per
  `ListenerPollInterval` (or once per lookback, if longer) per correlation id; passes in between
  read the last tick only and schedule a rescan for when that throttle ends. A commit slower than the
  window is left to history reconciliation and can route to recovery. Rows read again are not
  re-queued.
- **History reconciliation.** `HistoryReconciliationInterval` (default 5 s after the last completed
  reconciliation) starts a retained-history pass, one page per dispatch pass, so large histories add
  poll intervals to the discovery of late commits; it is linear in retained rows. Size waiter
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
  rescanned after one poll interval, while every other id keeps delivering. The same-process fast
  path also never parks the publisher: at capacity it leaves the stored row to the sweep. A failed
  delivery claim rewinds the cursor to its row at once, and a claim without an answer for half of
  `DeliveryConfirmationTimeout` is repeated beside it on another connection. The payload bodies of
  acknowledged and recovery-claimed rows are hydrated only when a waiter needs them.
- **Confirmation budget.** Keep `DeliveryConfirmationTimeout` long enough for the slowest expected
  live delivery, a busy `Until` predicate included, but short enough that a truly lost subscriber
  routes to recovery promptly. It takes responses away only from waits with a recovery callback; the
  others keep theirs. A transient fault in the confirmation poll reads as "not yet delivered", and
  the recovery claim at its deadline is retried on the publish retry policy (the response row is
  already stored). After such a fault, or a poll that took a second or longer, the waiter gets the
  whole time again from when the database answers, once per publish, which then takes up to three
  times as long: the waiter's process may notice later that the database is back.
  While `LISTEN` is down the poll tick is the only cross-process wake, so a
  `ListenerPollInterval` above half of `DeliveryConfirmationTimeout` logs a warning when the channel
  is constructed: in that state a response can reach its publisher's deadline before a sweep visits
  it, and is then claimed for recovery while its waiter is live.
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
  that cannot take the write at the moment: one that is read-only because it is no longer the primary
  (25006), one that cuts the statement short (`statement_timeout`, `transaction_timeout`), and a
  pooler that lost its server (08P01). An error that retrying cannot fix, such as an envelope the
  database refuses, is still sent to the waiter as the response's failure. A direct `SetResponse`
  caller gets the driver's own exception either way, or an `InvalidOperationException` that says so when
  it was a server without writes that knew of no waiter (see *Failover* below).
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
  the database was away runs the callback at once. A process that has ever had a waiter keeps watch
  through its `LISTEN` connection. When that fails, the channel asks the database with an ordinary
  query, and the answer to that one counts, so a `LISTEN` that never works (see *LISTEN liveness*)
  is no outage. A publish whose stored response has disappeared before a waiter took it, as a
  failover to a replica without the latest commits can do, fails the same way instead of counting as
  delivered.
- **Failover.** With several hosts in the connection string the channel connects to the primary,
  whatever `Target Session Attributes` says: every operation of the channel depends on writes, and
  `LISTEN` works nowhere else. With one name that moves to the new primary, connections opened before
  it moved stay pooled. They lead to the former primary, which is back as a standby: it refuses writes and
  goes on answering reads. When it refuses any statement of the channel, `LISTEN` and the clean-ups
  included, the channel clears the data source's pool, at most once every 10 s, and the next attempt goes
  where the name leads by then. That is the application's own pool when it shares the data source.
  A standby may lack the newest rows, so the channel does not believe one that no waiter is there, which
  waits are registered, or that a response is still stored. Such a question fails like a refused write, and
  the publish with it, so the transport delivers the response again. The delete of a finished wait's rows is
  repeated once on a new connection. Because a standby may lag behind, do not put a
  pooler in between that spreads reads over standbys, as Pgpool-II does by default.
- **Ambient transactions.** The channel's statements never join an ambient `System.Transactions`
  transaction (`TransactionScope`): the shared data source's `Enlist` setting is left alone, and
  each channel connection is opened with the ambient transaction suppressed. Every channel
  statement is its own autocommit by design — a delivery or recovery claim, a subscriber row and a
  published response must be visible to other processes immediately, and the publish protocol
  (insert, then wait for another process to claim the row) cannot complete inside a transaction
  that commits later. So a response published inside a scope is stored and delivered at once and is
  **not** undone if the scope rolls back; publish it after the commit when it must depend on the
  outcome. The channel's background loops never run in the context of the request that created the
  first waiter (its `Activity`, log scope or transaction).
- **Publishing in a transaction.** The transport's publish does follow the data source's `Enlist`
  setting, so a job published inside a `TransactionScope` commits or rolls back with the scope. This
  works only while the scope has one connection: use the same data source for your own statements,
  and close your connection before you publish, so that Npgsql hands the publish the connection you
  used. With two the commit is a two-phase one, which PostgreSQL refuses for a transaction that has
  sent a `NOTIFY`, as every immediate publish does; the scope then ends with a
  `TransactionAbortedException` and nothing is stored. Inside a scope a publish is tried once,
  whatever `PublishMaxAttempts` says. If it fails, let the scope roll back and repeat your whole
  unit of work: after a failed statement PostgreSQL accepts no other in that transaction and answers
  its commit with a rollback, which Npgsql does not report. The two pieces of work that ride on a
  publish stay out of the caller's transaction: the dead-letter prune (a failed one would abort that
  transaction), which starts in the background once the transaction has ended, and the startup DDL
  (rolled back with the caller, it would take the table away from a store that believes it exists).
- **Dead-letter retention.** Set the transport's `DeadLetterRetention` if operators do not inspect
  dead-letter rows indefinitely. The prune runs after a publish at most once a minute per process,
  in batches of 1,000 drained for up to 2 s, and never fails the publish it follows. The channel's
  expired-row prunes use the same bounded loop, throttled by `PruneInterval`. They ride on publishes,
  registrations and recovery lookups, remove the expired rows of every correlation id, and skip rows
  another session holds instead of waiting for them.
- **Monitoring.** Watch table size, dead-letter count, connection usage, and lock waits from your
  database tooling. AsyncResponse reports library metrics, not database-native queue depth.
