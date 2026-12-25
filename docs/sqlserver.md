# SQL Server channel and transport

[← Back to README](../README.md)

`AsyncResponse.Channels.SqlServer` and `AsyncResponse.Transports.SqlServer` let one Microsoft SQL Server
database be the response channel with its recovery state, and the transport for jobs and responses. Most of
it is the same as with PostgreSQL and stands on a page of its own:
[PostgreSQL and SQL Server](postgresql-and-sqlserver.md) has how a response gets to its waiter, the queue
table, what happens in an outage, and what a publish in your transaction means. This page has the rest: the
polling, the scripts, the rights, and the settings of SqlClient.

**On this page**

- [Channel architecture](#channel-architecture) · [Transport architecture](#transport-architecture)
- [Schema creation](#schema-creation): [channel tables](#creating-the-channel-tables-yourself) ·
  [transport table](#creating-the-transport-table-yourself) · [rights](#rights-of-the-runtime-login) ·
  [remote responders](#rights-of-a-remote-responder) · [upgrading](#upgrading-a-manually-managed-schema)
- [Configuration checklist](#configuration-checklist) · [Operational notes](#operational-notes)

## Channel architecture

[How a response gets to its waiter](postgresql-and-sqlserver.md#how-a-response-gets-to-its-waiter) and the
[recovery state](postgresql-and-sqlserver.md#recovery-state) are the same on both databases. SQL Server has
no `LISTEN/NOTIFY`, so here the channel polls. Service Broker and `SqlDependency` are left out on purpose:
many administrators switch them off, and `SqlDependency` is legacy.

- While anybody waits in the process, it looks for responses every `ActivePollInterval` (250 ms), else every
  `IdlePollInterval` (2 s). A new wait brings the shorter interval back and has a look at its own id at
  once, for a response that was stored before it.
- A response from another process arrives with the next look as a rule. A backlog, a busy waiter or a late
  commit can take some more.
- Inside one process nobody waits for a look: the publisher hands the response to the waiter itself.

## Transport architecture

[The queue table](postgresql-and-sqlserver.md#the-queue-table), the order of the claims and
[long transactions](postgresql-and-sqlserver.md#long-transactions) are the same on both databases. What SQL
Server has of its own:

**Polling.** A publish wakes the subscribers of its own process. Those of other processes find the row at
their next poll, `EmptyPollDelay` (250 ms) later at most.

**The claim matches the queue's name exactly**:
`queue = @queue AND queue + N'.' = @queue + N'.' COLLATE Latin1_General_100_BIN2`. SQL Server pads the
shorter side of an equality comparison with spaces under *every* collation, binary ones included, so without
the dot `worker ` would answer a query for `worker`. The explicit collation keeps a column with a
case-insensitive default from answering with `WORKER`. The plain comparison stays in front, so that the
index is used. The hint `FORCESEEK` keeps the claim to it. Where a table that you manage yourself has no
index to seek in, the server refuses the first claim, and the claims go on without the hint.

**A repeated publish** inserts its row only if the id is absent (`WHERE NOT EXISTS`, always read at READ
COMMITTED). When two attempts both find it absent, the primary key lets one in and the other counts as
success.

**Against long transactions** in a database that keeps row versions, keep reports on a readable secondary.

**After a failover** behind a name that moves (a failover group, a DNS name) the former primary is
read-only, and a write there fails with error 3906. SQL Server refuses a write only when there is a row to
change, though, and a database that lags behind may not have the row yet. So an ACK, a release or a renewal
that finds no row there does not count: it is repeated on another connection. Nor does a claim that finds
none: it fails there, instead of reporting an empty queue for ever.

Lease renewal reads its row count from `SELECT @@ROWCOUNT`, so a server-wide `SET NOCOUNT ON`
(`sp_configure 'user options', 512`) cannot make a successful renewal look like a lost lease.

## Schema creation

[Tables and the first use](postgresql-and-sqlserver.md#tables-and-the-first-use) has what the packages
create, what they check, and the rules for names. On SQL Server the lock for the schema is a
transaction-scoped application lock (`sp_getapplock`, resource `asyncresponse:ddl:{SchemaName}`). The
transport holds it for the schema and the table only. Its index builds, which take longer the larger the
table is, run afterwards in a transaction of their own under a lock for that table
(`asyncresponse:ddl:{SchemaName}.{MessageTable}`), so the other stores never wait for them.

The packages do **not** create the database: point `ConnectionString` at an existing one (the sample app has
a small provisioner that creates it for containers and development).

What the first use checks, with `AutoCreateSchema = false` as with `true`:

- **Column types, including scale.** A bare `datetime2` is `datetime2(7)`; a reduced scale
  (`datetime2(3)`) is rejected, because SQL Server rounds on store and a lower-scale column could
  round a timestamp below an already-observed watermark.
- **Column defaults**, exactly as the scripts show them: `created_at` and `recovery_claimed` in the
  channel; `headers_json`, `created_at`, `available_at`, and `attempts` in the transport. A login
  without `VIEW DEFINITION` cannot read their text; then only their existence is checked (see
  [Rights of the runtime login](#rights-of-the-runtime-login)).
- **Primary keys by key columns only**, so a clustered index of your own (for example on
  `created_at`) beside the nonclustered key is accepted. A disabled key counts as none.
- **Triggers.** An enabled one for `UPDATE` on the queue table, or for `INSERT` or `UPDATE` on the channel's
  message table, is refused. The packages read what these statements changed from their `OUTPUT` clause, and
  SQL Server fails them on a table with such a trigger (error 334): no job would ever run. Other triggers,
  and any on the channel's other two tables, are fine.
- **Columns the server fills in.** A computed, identity or period column in the place of one that the
  scripts list is refused, because every insert would fail.
- **Binary collation on identity columns** — the channel's `correlation_id`, and the durable-flow
  store's `flow_id` — see [Operational notes](#operational-notes).
- **The transport's `queue` column and its indexes only on a table the store created.** There `queue` must
  be exactly `nvarchar(200) COLLATE Latin1_General_100_BIN2`. On a table your migration owns a `varchar` or
  case-insensitive `queue` is accepted, because the claim brings its own collation (nvarchar is still
  recommended: queue names are Unicode). The indexes are yours then: they carry speed, not correctness, and
  the store **warns** when no enabled, unfiltered index has the key `(queue, available_at, created_at)`,
  under any name, since every claim would then sort all that is due.
- **The channel's ack sequence**: `bigint`, `INCREMENT BY 1`, `NO CYCLE`, and the `bigint` maximum as
  `MAXVALUE`. A smaller maximum would pass the start and run out later (error 11728).

### Creating the transport table yourself

With `AutoCreateSchema = false` the transport needs this table and its indexes (names shown for the defaults):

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

[Whoever may answer through the table may also run
jobs](postgresql-and-sqlserver.md#a-system-that-answers-through-the-table), until a rule keeps the two
apart. Give the remote system a login of its own and add a security policy that lets every other user but
your application insert responses only (names shown for the defaults; `app_user` is the user your
application connects as, and `dbo` is what a `sysadmin` and the login that owns the database connect as):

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

An insert into any other queue then fails with error 33504
(`… has a block predicate that conflicts with this operation`). SQL Server cannot limit the right to insert
to some columns, so a responder can fill in the transport's own columns too, such as `attempts`. That only
concerns its own row: the claim copes with any value. An answer that has become a dead letter still has its
`id`: [put it back or delete it](dead-letters.md#sql-server) before it is sent again.

### Upgrading a manually managed schema

[What has changed and why](postgresql-and-sqlserver.md#schemas-of-earlier-builds) is the same on both
databases. With `AutoCreateSchema = true` the store applies these changes itself on first start; with
`AutoCreateSchema = false` it fails (or, for the dequeue index, warns) with the statement to run.

**Channel ack sequence** (names shown for the default `dbo.asyncresponse_channel_messages`; the sequence is
always `{message_table}_ack_seq` in the same schema):

```sql
IF COL_LENGTH(N'dbo.asyncresponse_channel_messages', N'acked_seq') IS NULL
    ALTER TABLE dbo.asyncresponse_channel_messages ADD acked_seq bigint NULL;
IF NOT EXISTS (SELECT 1 FROM sys.sequences
               WHERE name = N'asyncresponse_channel_messages_ack_seq' AND schema_id = SCHEMA_ID(N'dbo'))
    CREATE SEQUENCE dbo.asyncresponse_channel_messages_ack_seq AS bigint START WITH 1;
```

**Transport dequeue index.** The index `{message_table}_claim_idx` of the previous build does not satisfy
the warning about a missing one. Create the new index, and drop the old one once no host runs that build:

```sql
CREATE INDEX asyncresponse_transport_messages_ready_idx
    ON dbo.asyncresponse_transport_messages (queue, available_at, created_at)
    WITH (ONLINE = ON); -- where the edition supports it; omit the WITH clause otherwise
DROP INDEX IF EXISTS asyncresponse_transport_messages_claim_idx ON dbo.asyncresponse_transport_messages;
```

On an auto-created schema the store builds a missing `_ready_idx` (or `_created_idx`) itself. That build is
a plain, offline `CREATE INDEX`: it blocks every write to the queue table (publishes, claims, acks, lease
renewals) while it runs, for up to an hour. It waits 5 s at most for the table. On a busy one (a long
transaction, an index rebuild, a bulk load, another host's build) each attempt holds up every write behind
it for those 5 s and then fails without changing anything. The next one comes after 30 to 60 s, and until
then the host's transport operations fail at once and name the lock. The same pause follows a build that
fails in another way: a full log (9002) or filegroup (1105), or a command timeout. After a lost connection
(severity 20 or above, a reset, an Azure failover) the next operation tries again at once. To find who holds
the table, join `sys.dm_tran_locks` to `sys.dm_exec_sessions`.

On a large table (retained dead letters, sleeping flows) create the index **before** the rollout, with
`ONLINE = ON` where your edition supports it (Enterprise, Developer, Azure SQL). The store then builds
nothing.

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

Channel, transport and flow store each have a pool of their own, beside your application's, even when all
use the same connection string. The settings that matter:

| Setting | What to know |
|---|---|
| `Max Pool Size` | It counts for each of these pools, and for a second one that each of the three uses for a short time after an outage. [Size it for all instances together](postgresql-and-sqlserver.md#connection-pools). |
| `Min Pool Size` | Does nothing for the pools of the transport and the flow store. |
| `Pool Blocking Period` | Leave it out. After a failed login SqlClient refuses every open of a pool for 5 s at first and for up to a minute later, whether or not the server is back; that is longer than a claimed message's `LockTimeout`, so a finished job would run again. The packages get around that by themselves ([Failover](#operational-notes)). If your string says `AlwaysBlock` or `NeverBlock`, transport and flow store use it as it is. |
| `Enlist` | The channel always connects with `Enlist=false`. The transport follows your setting ([publishing in your transaction](postgresql-and-sqlserver.md#publishing-a-job-in-your-transaction)). Such a publish uses your string as it is, because it has to get your connection. |
| `TrustServerCertificate=True` | Needed against dev/CI containers with self-signed certificates; use a real certificate in production instead. |
| `Database=...` | Must name an existing database — the packages create schema/tables, never the database. |

## Operational notes

What holds for both databases is on the shared page:
[looking for responses](postgresql-and-sqlserver.md#looking-for-responses),
[reads that hang](postgresql-and-sqlserver.md#reads-that-hang),
[heartbeats](postgresql-and-sqlserver.md#heartbeats),
[how long a publisher waits](postgresql-and-sqlserver.md#how-long-a-publisher-waits),
[outages and failover](postgresql-and-sqlserver.md#outages-and-failover),
[transactions](postgresql-and-sqlserver.md#publishing-a-job-in-your-transaction) and
[clean-up](postgresql-and-sqlserver.md#clean-up). SQL Server's own points:

- **Identity columns need a binary collation.** `correlation_id` (channel) and `flow_id` (durable-flow
  store) are compared ordinally; any non-binary collation folds something the library treats as distinct
  (case under `_CI_`, accents under `_AI_`). Auto-created tables get `COLLATE Latin1_General_100_BIN2`; the
  first use refuses a column of yours whose collation is not `_BIN`/`_BIN2`. Because `=` pads trailing
  spaces under every collation, the library rejects correlation ids that begin or end with a space. The
  column is `nvarchar(400)`, as long as an id may be on any channel.
- **What open waits cost.** A wait, a durable flow that waits for an answer included, costs next to
  nothing while nothing arrives: every `ActivePollInterval` one query asks for up to 1,000 waits at
  once, so a host with 256 waiting flows sends about 4 queries a second on defaults, and one with 2,000
  about 8. A host with 8 waits or fewer sends one query for each. Something that has arrived costs one
  more query and the claim. While the common query fails, each open wait costs about 4 queries a second.
- **The intervals.** `ActivePollInterval` decides how late a response from another process arrives;
  `IdlePollInterval` how much a host without open waits asks. Every poll looks at all waits
  (`FullSweepInterval = null`). With a value there the looks come more rarely, at the price of latency. An
  `ActivePollInterval` or `FullSweepInterval` above half of `DeliveryConfirmationTimeout` is a Warning at
  the start: a response could reach its publisher's deadline before anybody has looked, and go to the
  recovery callback although its waiter is alive.
- **History.** Without a push only the
  [pass over the history](postgresql-and-sqlserver.md#looking-for-responses) finds a very late commit, so
  `HistoryReconciliationInterval` counts as half of `DeliveryConfirmationTimeout` at most (2.5 s on
  defaults), unless that is within one `ActivePollInterval`.
- **Leave the index `{message_table}_correlation_created_idx` alone while hosts run**: the reads of the
  channel name it in a `FORCESEEK` hint, so do not drop, rename or disable it.
- **Locks of the heartbeat.** A statement locks the rows it writes and no others. So the heartbeat of a busy
  host does not hold up the others, and hosts that all create their rows again at the same moment, as after
  a long outage, do not deadlock (1205).
- **Which failures are repeated.** A deadlock (1205), a lock timeout (1222), a snapshot conflict (3960), the
  throttling codes of Azure SQL, a server that is starting, stopping or failing over (a read-only database
  3906, one still recovering 922, an availability replica in the wrong role 976 and 983), one that is out of
  memory, disk or log space (severity 17), an exhausted pool, and broken connections. The channel repeats a
  publish and the claim for the callback after them, the transport a publish. A wait that cannot be
  registered is not repeated: it fails before its trigger runs.
- **Failover.** SqlClient answers every open with the last error for a while after a failed connect
  (`Pool Blocking Period`), whether or not the server is back. A process could stay away from a server that
  is back for up to a minute, longer than a claimed message's `LockTimeout` (30 s) or the channel's
  subscriber rows live. So:
  - *The channel* keeps that pause for its callers, whatever the connection string says, which spares the
    server a login from each of them. Sessions that the pool still has go on being used. Beside it the
    channel logs in past the pool by itself, one attempt at a time, at intervals that grow from a few
    milliseconds to a second, and starts the pool afresh as soon as that works, at most once every 10 s.
    When the pool refuses again within that time, the callers take their connections from a second pool
    until it works again. A login the server refuses (18456) is tried less and less often, every half minute
    in the end, because a lock-out policy counts each attempt.
  - *Transport and flow store* take a connection from a second pool when their first one repeats the error
    of an outage. That one asks the server each time. A login that the server refuses is left to SqlClient's
    pause: one after 5, 10, 20 and 40 s, then one a minute.
  - *A former primary* that is a readable secondary now refuses writes (3906), but only when there is a row
    to change. So a write of the channel that finds no row there does not count either: the claim for a
    recovery callback, or a repeated insert.
- **Two connections in one `TransactionScope`** need a distributed transaction, which .NET supports on
  Windows only, and there only with `TransactionManager.ImplicitDistributedTransactions` turned on;
  otherwise the publish fails. After some errors, a deadlock (1205) among them, the server has already
  rolled the transaction back, and whatever you still run in the scope would commit on its own: let the
  scope roll back.
- **Isolation levels.** A publish locks nothing but its own row, so an open scope of yours holds up neither
  the publishes nor the acknowledgements of others. A pooled session keeps the isolation level its last user
  set, and SQL Server refuses `READPAST` under SERIALIZABLE, which a `TransactionScope` has by default. The
  transport's claim and prune therefore set READ COMMITTED for themselves, so your transactions may share
  its connection string.
- **Clean-up.** The channel's prunes wait half a second at most for a lock, and in a deadlock with a
  statement that renews a row they are the ones to give way (`DEADLOCK_PRIORITY LOW`). When a page is locked
  they delete what lies elsewhere and try the rest as long as their budget lasts. Each batch turns `NOCOUNT`
  off for itself, so a server-wide `SET NOCOUNT ON` cannot end them after one batch.
