# PostgreSQL channel and transport

[← Back to README](../README.md)

`AsyncResponse.Channels.PostgreSQL` and `AsyncResponse.Transports.PostgreSQL` let one PostgreSQL database be the
response channel with its recovery state, and the transport for jobs and responses. Most of it is the same as with
SQL Server and stands on a page of its own: [PostgreSQL and SQL Server](postgresql-and-sqlserver.md) has how a
response gets to its waiter, the queue table, what happens in an outage, and what a publish in your transaction means.
This page has the rest: `LISTEN/NOTIFY`, the scripts, the rights, and the settings of Npgsql.

**On this page**

- [Channel architecture](#channel-architecture) · [Transport architecture](#transport-architecture)
- [Schema creation](#schema-creation): [channel tables](#creating-the-channel-tables-yourself) ·
  [rights](#rights-of-the-runtime-role) · [transport table](#creating-the-transport-table-yourself) ·
  [remote responders](#rights-of-a-remote-responder) · [upgrading](#upgrading-a-manually-managed-schema)
- [Configuration checklist](#configuration-checklist) · [Operational notes](#operational-notes)

## Channel architecture

[How a response gets to its waiter](postgresql-and-sqlserver.md#how-a-response-gets-to-its-waiter) and the
[recovery state](postgresql-and-sqlserver.md#recovery-state) are the same on both databases. PostgreSQL adds a push: a
publisher stores the response and sends a `NOTIFY`, and every process with waiters listens (`LISTEN`).

- The notification has the correlation id and no more, at most 400 characters. So the size of a response
  does not matter for PostgreSQL's limit of 8,000 bytes.
- It travels with the insert, but in a transaction of its own behind it. PostgreSQL commits the transactions
  that send one strictly one after the other, and publishers whose inserts were part of them could not share
  a flush of the log.
- It is only a hint. When the server refuses it, because its queue of notifications is full, the response is
  stored all the same, the next [look at all waits](postgresql-and-sqlserver.md#looking-for-responses) finds
  it, and the publisher logs a Warning, once a minute at most.

## Transport architecture

[The queue table](postgresql-and-sqlserver.md#the-queue-table), the order of the claims and
[long transactions](postgresql-and-sqlserver.md#long-transactions) are the same on both databases. What
PostgreSQL has of its own:

**A `NOTIFY` with every publish** wakes the subscribers of that queue in every process; its payload is the
queue's name. A job that is delayed or was given back sends none, also with a delay of 0. Somebody else who
inserts jobs should send one too, with the queue's name, or with an empty payload to wake the subscribers of
all queues.

PostgreSQL commits the transactions that send a `NOTIFY` strictly one after the other, across all databases
of the server, and each keeps the next one waiting until its own commit is on disk. So a publish sends the
`NOTIFY` behind the insert, in the same round trip but in a transaction of its own. That one has nothing to
write, and the inserts share their flushes. If only the `NOTIFY` fails, the publish has succeeded, the next
poll finds the job, and the log has a Warning, one a minute at most.

**Inside your own `TransactionScope`** the `NOTIFY` belongs to your commit and costs its full price. With a
flush of 2 ms, as on network storage or with a synchronous standby, 64 publishers at once got to 390 jobs
per second, against 15,600 without. Where that is too few, set `NotifyOnPublish = false`: a subscriber then
finds a new job at its next poll (`EmptyPollDelay`).

**A claim follows its index.** It sets `enable_sort` and `jit` to `off` for its own transaction, so it does
that also after a burst, while the statistics of the table are behind.

**A raised `default_transaction_isolation`**, for the role, for the database or in the connection string, does
not hold the claims up. Once the server has refused a claim for its level (`could not serialize access`,
40001), a host makes its claims at READ COMMITTED, which is all they need.

**Against long transactions** set `idle_in_transaction_session_timeout`, and run dumps and reports on a
standby without `hot_standby_feedback`.

**After a failover** the pool that is emptied is that of your data source, so your application's own if it
uses the same one.

## Schema creation

[Tables and the first use](postgresql-and-sqlserver.md#tables-and-the-first-use) has what the packages
create, what they check, and the rules for names. On PostgreSQL the lock for the schema is a
transaction-scoped advisory lock, and the DDL of all three packages keeps to these limits:

- It waits 5 s at most for any lock (`SET LOCAL lock_timeout = '5s'`), the advisory lock included.
- It touches only what the catalog shows missing. `ALTER TABLE … ADD COLUMN IF NOT EXISTS` and
  `CREATE INDEX IF NOT EXISTS` take their table lock before they find the object there, so they are not run
  without need.
- Work that takes longer the larger the table is (converting `jsonb` to `text`, building an index, adding
  the channel's columns) runs afterwards in a transaction of its own, under an advisory lock for that table
  alone (`asyncresponse:ddl:{schema}.{table}`) and with a command timeout of an hour. The other stores in
  the schema never wait for it.
- After an attempt that timed out on a lock, or that the server ended for another reason during that long
  work (a `statement_timeout`, a view on a column to be converted, a full disk), the next one comes after 30
  to 60 s. Until then the store's operations on this host fail at once and name the cause. A lost
  connection, a deadlock (40P01), a serialization failure (40001) and a server shutdown (57P01) are
  different: the next operation tries again.
- That the expiry index of the flow store cannot be built is only a warning
  ([why](durable-flow-state-stores.md#schema-ownership-and-fail-fast-behavior)).

To find who holds a lock that the DDL waits for, join `pg_locks` to `pg_stat_activity`.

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

The first use checks them:

- **Names.** The sequence and the indexes are looked up by name: `{message_table}_ack_seq`,
  `{message_table}_correlation_created_idx`, and `{table}_expires_idx`.
- **Columns.** Exactly these types, nullability and primary keys. No `DEFERRABLE` primary key, and no
  `GENERATED ALWAYS` in one of these columns. A column of your own is accepted when an insert that does not
  name it succeeds: nullable, defaulted, identity, or generated.
- **Defaults.** `created_at` and `recovery_claimed` need exactly the defaults shown; the default of
  `registered_at` is optional.
- **Indexes.** Plain btree indexes over exactly these columns: not unique, not partial, not over an
  expression, and not under another collation than the column's.
- **Sequence.** `bigint` with increment 1, `CACHE 1`, `NO CYCLE` and the full `bigint` maximum, all of which
  the statement above gets by default.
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

That is enough with `AutoCreateSchema = true` too, as long as there is nothing left to create. The first
start, and an upgrade that adds something ([what](#upgrading-a-manually-managed-schema)), need `CREATE` on
the schema, `CREATE` on the database if the schema itself does not exist yet, and ownership of a table that
gets a new column or index. A start that lacks one of these rights fails naming what is missing; a forgotten
`GRANT` on a table is PostgreSQL's own `permission denied for table …`.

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

The rules for columns, defaults, indexes and permanent relations are those of the channel's tables above.
The indexes are looked up by name, `{message_table}_ready_idx` and `{message_table}_created_idx`. Without
the second one the transport's operations fail and name the statement that creates it; without the first
they work, and a warning says that claims get slower as the backlog grows.

The role the application connects with needs `USAGE` on the schema and `SELECT`, `INSERT`, `UPDATE` and
`DELETE` on the table, nothing else. To create the table and its indexes it needs `CREATE` on the schema,
and `CREATE` on the database only if the schema does not exist yet.

### Rights of a remote responder

[Whoever may answer through the table may also run
jobs](postgresql-and-sqlserver.md#a-system-that-answers-through-the-table), until a rule keeps the two
apart. Give the remote system a role of its own, with the right to fill in the four columns that make up a
response, and a row-level policy that lets it into the response queue only (names shown for the defaults;
`app_user` is the role your application connects with):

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
application's subscribers find no more jobs, and nothing says why. An insert into any other queue than those
of the second policy fails with `new row violates row-level security policy`.

The responder may not read the table, so it cannot name a column in `ON CONFLICT` or use `RETURNING`;
`ON CONFLICT DO NOTHING` works, and makes a repeated insert of the same `id` safe. An answer that has become
a dead letter still has its `id`, though: [put it back or delete it](dead-letters.md#postgresql) before it
is sent again. The role may still send a `NOTIFY`, which takes no right.

### Upgrading a manually managed schema

[What has changed and why](postgresql-and-sqlserver.md#schemas-of-earlier-builds) is the same on both
databases, except for the `text` columns below. With `AutoCreateSchema = true` the store applies these
changes itself on first start, within the [limits above](#schema-creation); with `AutoCreateSchema = false`
it fails (or, for the dequeue index, warns) with the statement to run.

**Channel ack sequence** (names shown for the default `public.asyncresponse_channel_messages`; the sequence is always
`{message_table}_ack_seq` in the same schema):

```sql
ALTER TABLE public.asyncresponse_channel_messages ADD COLUMN IF NOT EXISTS acked_seq bigint NULL;
CREATE SEQUENCE IF NOT EXISTS public.asyncresponse_channel_messages_ack_seq AS bigint;
```

**Transport dequeue index.** Build it without a write lock, and drop the old one once no host runs the previous build:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS asyncresponse_transport_messages_ready_idx
    ON public.asyncresponse_transport_messages (queue, available_at, created_at);
DROP INDEX CONCURRENTLY IF EXISTS public.asyncresponse_transport_messages_claim_idx;
```

The build that the store makes itself blocks every write to the queue table while it runs (publishes,
claims, acks, lease renewals). On a table that is always in use (an anti-wraparound autovacuum, a manual
`VACUUM`, a session that is idle in transaction) each attempt holds up every statement on the queue for its
5 s, and then fails without changing anything. (An ordinary autovacuum gives way within that time.) An index
that exists but is not yet valid, because a `CONCURRENTLY` build still runs or has failed, is a warning and
no failure; a host that starts meanwhile neither waits for it nor builds its own. If a concurrent build has
failed, drop the invalid index and run it again.

**Channel `text` columns.** `envelope_json` and `state_json` have to be `text`. Each statement rewrites its
table under an ACCESS EXCLUSIVE lock, so run them in a maintenance window if the tables are large (names
shown for the defaults):

```sql
ALTER TABLE public.asyncresponse_channel_messages
    ALTER COLUMN envelope_json TYPE text USING envelope_json::text;
ALTER TABLE public.asyncresponse_recovery_state
    ALTER COLUMN state_json TYPE text USING state_json::text;
```

**Transport `text` columns.** `payload_json` and `headers_json` have to be `text` as well: `jsonb` rejects
the `\u0000` escape that System.Text.Json writes for U+0000, and sorts the keys of an object anew, which
moves a `$type`. The statement rewrites the table under an ACCESS EXCLUSIVE lock and blocks the queue
meanwhile. With many dead letters, prune first, or run it by hand in a maintenance window. A
`statement_timeout` of the role still applies:

```sql
ALTER TABLE public.asyncresponse_transport_messages
    ALTER COLUMN payload_json TYPE text USING payload_json::text,
    ALTER COLUMN headers_json DROP DEFAULT,
    ALTER COLUMN headers_json TYPE text USING headers_json::text,
    ALTER COLUMN headers_json SET DEFAULT '{}';
```

For a large table the order is: this `ALTER` in a maintenance window, then the `CONCURRENTLY` index build,
then the rollout. Once the index exists the store takes no lock on the table at all.

**The conversion is one-way.** A host of the previous build that **restarts** after it fails, and with it
every publish it makes, until it runs the new build. Hosts that are running go on. So plan the rollout so
that no host of the previous build restarts after the first new one has started. To go back you need the
reverse `ALTER … TYPE jsonb USING payload_json::jsonb` (and the default of `headers_json`), which fails on
any row with a `\u0000` escape: delete or repair those rows first.

What you have attached to these columns yourself (a GIN or expression index, a view, a rule, a generated
column) makes the automatic conversion fail, and every retry asks for the lock again. Drop it before the
upgrade and create it anew afterwards; an expression index over `payload_json::jsonb` would make every
publish with a `\u0000` fail again.

## Configuration checklist

```csharp
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("PostgreSQL")!));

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

The three packages use the `NpgsqlDataSource` that is registered, and it may be your application's own. A
plain connection string is enough. These Npgsql settings matter:

| Setting | What to do |
|---|---|
| `No Reset On Close` | Leave it off, Npgsql's default. Switched on, whatever a request sets for its session (`SET ROLE`, the tenant of row-level security, a temporary table) stays on the pooled connection for its next user, another request or the library. If your application needs it, give the library a data source of its own: it takes the one that is registered without a key. |
| `Max Auto Prepare` | Optional, for example `20`: the recurring statements are then parsed once per session, which saves CPU under load. PostgreSQL also keeps their plans, and one made for an empty table reads all of a full one, so the library has every lookup planned for its values. |
| `Maximum Pool Size` | [Size it for all instances together](postgresql-and-sqlserver.md#connection-pools), below the server's `max_connections`. |
| `Multiplexing` | Leave it off. `LISTEN` does not work with it, and the channel would run on its sweep alone. |

A data source built with `NpgsqlSlimDataSourceBuilder`, as in [Native AOT applications](aot.md), also needs
`EnableArrays()`; without it the first operation fails and says so.

The `LISTEN` connections come from the same pool and run `UNLISTEN *` before they go back to it (when the
channel is disposed, when a `LISTEN` is made anew, and when a subscriber of the transport restarts). A stop
waits 1 s at most for that; the rest finishes in the background. An `UNLISTEN` that fails on a connection
that is still open is tried once more, for up to 30 s. If that fails too, the data source's pool is cleared,
so that no listening connection is used again. Each clear is logged (a Warning once a minute at most).

## Operational notes

What holds for both databases is on the shared page:
[looking for responses](postgresql-and-sqlserver.md#looking-for-responses),
[reads that hang](postgresql-and-sqlserver.md#reads-that-hang),
[heartbeats](postgresql-and-sqlserver.md#heartbeats),
[how long a publisher waits](postgresql-and-sqlserver.md#how-long-a-publisher-waits),
[outages and failover](postgresql-and-sqlserver.md#outages-and-failover),
[transactions](postgresql-and-sqlserver.md#publishing-a-job-in-your-transaction) and
[clean-up](postgresql-and-sqlserver.md#clean-up). PostgreSQL's own points:

- **Identity columns need a deterministic collation.** `correlation_id`/`registration_id` (channel), `queue`
  (transport), and `flow_id` (durable-flow store) are compared ordinally; a non-deterministic ICU collation
  folds distinct ids onto one key, so lookups cross-match. The first use refuses such a column (`"C"` always
  qualifies). The check needs **PostgreSQL 12+** (`pg_collation.collisdeterministic`), as does the library
  as a whole ([server versions](before-production.md#server-versions)).
- **The channel's `LISTEN` needs a session-pooled or direct connection.** Behind a transaction- or
  statement-mode pooler (PgBouncer `pool_mode = transaction`, most serverless proxies) the `LISTEN` runs on
  a server connection that goes straight back to the pool, and no notification ever reaches the channel. It
  then logs `PostgreSQL LISTEN loop failed` at every attempt and runs on its sweep alone, so responses from
  other processes arrive up to 1.25 s late, and more of them go to the recovery callback instead. Register a
  data source that leads to the server directly or through a session-mode pool. The rest of the application
  can keep a transaction-mode pooler.
- **A `LISTEN` that works.** One counts only once a probe has arrived: a `NOTIFY` that the channel sends
  over another connection of the data source, as other processes send theirs, and must receive within 5 s.
  The probe is repeated after 10 s without a notification, so a connection that has stopped receiving is
  noticed and made anew (after 100 ms at first and 5 s in the end; a `LISTEN` that stood for 5 s begins
  again at 100 ms). When the pool has no other connection to give within 2.5 s, the listening one sends the
  probe itself. That one can come back behind a transaction-mode pooler too, so leave the pool room for a
  second connection.
- **How often all waits are looked at.** Every `FullSweepInterval` (5 s) while a proven `LISTEN` is up, as a
  safety net. Each new `LISTEN` brings one look at once, for what was sent while there was none. Without a
  working one the look is all that finds the responses of other processes, so it comes every
  `min(FullSweepInterval, DeliveryConfirmationTimeout / 4)`, 1.25 s on defaults. A `ListenerPollInterval`
  above half of `DeliveryConfirmationTimeout` is a Warning at the start: without a `LISTEN`, a response
  could reach its publisher's deadline before anybody has looked.
- **Notification channel.** It belongs to the database, not to a schema, and `LISTEN` and `NOTIFY` take no
  right. Whoever may connect to the database can listen to a name, read the correlation ids of the responses
  that are published on it, and send notifications that make every listening host look into its tables. So
  `NotificationChannel` is part of an application's namespace, like its schema. The default follows
  `SchemaName`: `asyncresponse_channel_notify` in `public`, and `asyncresponse_channel_notify_{SchemaName}`
  in any other schema (a schema name of more than 34 characters is cut and completed with a hash). That
  keeps applications apart, not tenants who do not trust each other, because a name can be guessed: give
  each of those a database of its own. All hosts of one schema need the same name. Between hosts with
  different ones a response is found by the next look at all waits, and by then its publisher may have
  handed it to the recovery callback.
- **Which failures count as an outage.** Every connection that cannot be made, whatever the reason; a server
  that is read-only because it is no longer the primary (25006); a statement that the server cuts short
  (`statement_timeout`, `transaction_timeout`); and a pooler that has lost its server (08P01).
- **Failover.** With several hosts in the connection string the channel connects to the primary, whatever
  `Target Session Attributes` says: all it does depends on writes, and `LISTEN` works nowhere else. Do not
  put a pooler in between that spreads reads over standbys, as Pgpool-II does by default: a standby may lag
  behind. The pool that is emptied after a failover is the application's own when it uses the same data
  source.
- **Two connections in one `TransactionScope`.** The commit is then a two-phase one, which PostgreSQL
  refuses for a transaction that has sent a `NOTIFY`, as every immediate publish does. The scope ends with a
  `TransactionAbortedException`, and nothing is stored. After any failed statement PostgreSQL accepts no
  other in that transaction and answers its commit with a rollback, which Npgsql does not report: let the
  scope roll back.
- **Database encoding.** Use `UTF8`. The transport refuses a `SQL_ASCII` database at its first use: the
  server checks no text there, and refuses to send a client one that is not valid UTF-8. In a database with
  another encoding a row can hold a character that has no form in UTF-8. The transport cannot read such a
  row, so it becomes a dead letter on sight, with an Error in the log; read it with a `client_encoding`
  equal to the database's own. A NUL in the message of a failure becomes U+FFFD in `dead_letter_reason`,
  because a `text` value cannot hold one.
