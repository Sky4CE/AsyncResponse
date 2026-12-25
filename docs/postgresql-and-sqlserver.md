# PostgreSQL and SQL Server: what both have in common

[← Back to README](../README.md)

The packages for the two databases are built alike. One database can be the response channel with its recovery
state (`AsyncResponse.Channels.*`), the transport for jobs and responses (`AsyncResponse.Transports.*`) and the
[store of the durable flows](durable-flow-state-stores.md). Each is a package of its own, so you can take one side
only: the database for recovery and a broker for the jobs, or Redis for the responses and the database as a simple
queue.

This page has what holds for both. What differs, the scripts for your migrations included, is on
[PostgreSQL](postgresql.md) and [SQL Server](sqlserver.md). The MongoDB channel runs on the same engine. So
[the channel](#the-channel) below describes it as well, with documents in the place of rows. Its own points,
failover among them, are in [configuration](configuration.md#mongodb-channel).

**On this page**

- [The channel](#the-channel): [how a response gets to its waiter](#how-a-response-gets-to-its-waiter) ·
  [recovery state](#recovery-state) · [looking for responses](#looking-for-responses) ·
  [reads that hang](#reads-that-hang) · [heartbeats](#heartbeats) ·
  [how long a publisher waits](#how-long-a-publisher-waits) · [when the host stops](#when-the-host-stops) ·
  [outages and failover](#outages-and-failover) · [inside your transaction](#a-response-inside-your-transaction)
- [The transport](#the-transport): [the queue table](#the-queue-table) · [long transactions](#long-transactions) ·
  [publishing a job in your transaction](#publishing-a-job-in-your-transaction)
- [Tables and the first use](#tables-and-the-first-use): [a schema of your own](#a-schema-that-you-manage) ·
  [names](#names) · [schemas of earlier builds](#schemas-of-earlier-builds) ·
  [a system that answers through the table](#a-system-that-answers-through-the-table)
- [Connection pools](#connection-pools) · [Clean-up](#clean-up) · [Monitoring](#monitoring)

## The channel

### How a response gets to its waiter

A publisher stores the response as a row in `asyncresponse_channel_messages`. A waiter in the same process gets it
at once and confirms it in memory. A waiter in another process is woken by a `NOTIFY` on PostgreSQL; on SQL Server
its process polls the table.

Every open wait has a row in `asyncresponse_channel_subscribers`, which its process renews. A publisher counts these
rows first:

- **There is one.** The publisher stores the response and waits for a confirmation. A waiter elsewhere confirms by
  claiming the row (`acked_at`, `acked_seq`), and the publisher looks for that. If nobody has within
  `DeliveryConfirmationTimeout`, and a registration of the id has a recovery callback, the publisher claims the row
  (`recovery_claimed`) and runs the callback.
- **There is none.** The callback gets the response. If waits are registered for the id and none has a callback, the
  response is stored for `MessageRetention`, for a waiter that is alive but cut off from the database.

The publisher can claim only a row that no waiter has claimed, and a waiter only one that the publisher has
not, so a slow waiter and a callback never both get a response. What becomes of a response that no callback
takes, and of a wait without one, is in
[the delivery claim](recovery.md#database-channels-the-delivery-claim). A publish that is repeated under the
same message id goes by what the stored row says. So a response that has been taken does not come to a
waiter that registered later.

**The clock of the database decides** when a row has expired and whether a response is newer than a wait, also inside
one process. So the clocks of your hosts cannot lose a response or bring one back. They only stamp the age of a
registration, which the watchdog goes by. A response may be up to a second older than its wait, because a database's
clock moves in steps.

### Recovery state

`asyncresponse_recovery_state` has one row for each wait, under its correlation id and a registration id. So a late
response reaches every callback that is stored under its id
([shared correlation ids](recovery.md#shared-correlation-recovery)). The row is written once, when the wait begins. It
expires `RecoveryStateExpiry` later, or when the wait ends if its timeout is longer than that. The watchdog reads this
table and asks the subscriber rows who is alive, so `AddAsyncResponseRecoveryCheck()` works as on every other channel.

### Looking for responses

One loop in each process looks for the responses of all its waits.

- **When.** The next look at all waits (log and metrics call it a sweep) is due at a fixed time. A
  notification, a local publish and a new wait bring an extra look at their own id and put nothing off. How
  often all waits are looked at is what differs ([PostgreSQL](postgresql.md#operational-notes),
  [SQL Server](sqlserver.md#operational-notes)).
- **One question for many waits.** For more than 8 open waits there is one query per 1,000, without
  payloads, and then a read for each that has something new. When that query fails, each wait is asked for
  by itself. When it was refused, or took longer than [a read may](#reads-that-hang), that goes on for 10 s.
- **In order.** Each id is read by `created_at` and `id`, from a cursor that stays between the looks. So a
  look that finds nothing costs the same however many messages the id has kept. It reads the last tick of
  the database's clock again, so a message with the same time is not missed. A new wait moves the cursor
  back to a second before its own start. Messages that somebody has taken stay readable for the other
  waiters of the id.
- **Late commits.** `created_at` is set when the insert runs, not when it commits, so a response can appear
  behind the cursor. For a while after the cursor has moved, a look reads a window behind it again: half of
  `DeliveryConfirmationTimeout`, at most 2 s. It does so once per poll interval and id, or once per window
  if that is longer. On PostgreSQL the late response's own `NOTIFY` brings that look (on MongoDB the change
  stream), on SQL Server the next poll. Nothing is delivered twice.
- **History.** A commit later than that is found by a pass over everything that the id has kept. It begins
  `HistoryReconciliationInterval` (5 s) after the last one has ended and reads one page per look, so it
  takes longer the more there is; the callback may have the response by then. Keep that in mind for the
  timeouts of your waits and for `MessageRetention`. A waiter remembers a message for as long as its row can
  be read again, by the retention of the host that published it.
- **Pages.** A page has `PendingMessageBatchSize` (64) messages. An id gets 16 pages and one of its history
  per look at most, and none after the look has read for as long as one read may take. Then it is the turn
  of the others. The payloads of messages that are already taken are read only when a waiter needs them.
- **A slow waiter holds up its own id only.** An id has room for 1,024 messages in the process. When that is
  full, because an `Until` predicate is busy, the rest stays in the table, in order, and only this id is
  looked at again a poll interval later. A publisher in the same process does not wait either: it leaves its
  row to the next look, also when older rows of the id are still there.
- **A claim that fails** moves the cursor back to its row. The later messages of the id wait until that one
  is delivered, so that a predicate sees them in order. A claim without an answer for as long as a read may
  take is made again beside it, on another connection.
- **A look that fails.** 8 ids are looked at side by side, and the failure of one does not stop the others.
  When the first 8 all fail for a passing reason, the database is down, and the rest is left out. What
  failed or was left out is tried again after a quarter of `DeliveryConfirmationTimeout`, or
  `FullSweepInterval` if that is shorter (at the next poll where that option is `null`, as on SQL Server).
  The log has the first of these failures as a Warning, then one a minute, and one line when the looks work
  again.
- **How long it takes.** The histogram `asyncresponse.channel.sweep.duration` has every look at all waits
  that met no failure. One longer than half of `DeliveryConfirmationTimeout` is a Warning, once a minute at
  most: a response that only such a look finds can then go to the callback although its waiter is alive.

These intervals run on the real clock, never on an injected `TimeProvider`.

### Reads that hang

One loop serves every waiter of the process, so no single read may hold it up. It waits 2.5 s at most for a
page (half of `DeliveryConfirmationTimeout` if that is shorter; a longer option does not make it more),
counts a longer read as a failure of that id, and goes on with the others. The read itself goes on until it
has had the whole `DeliveryConfirmationTimeout`, and the next look takes its rows. So a page that is merely
slow still arrives: for an id whose reads run into that limit it doubles each time, up to 16-fold.

A read that is silent for one and a half times as long as the loop waits is made again beside it on another
connection, and again after that, so that dead connections in the pool do not cost a command timeout (30 s)
each. History and the payloads of taken messages are read in the same way; the id's new responses arrive
meanwhile. With a `DeliveryConfirmationTimeout` below 2 s the loop waits up to 30 s for any read.

### Heartbeats

One loop renews the rows of all open waits of a process, up to 1,000 with one statement. Keep
`SubscriberHeartbeatInterval` (10 s) below `SubscriberHeartbeatTimeout` (30 s), after which a row no longer
counts. The row of a wait that has ended is not renewed, so it expires even when deleting it has failed.

- A statement may take half of the time between the two (10 s on defaults, never less than 1 s), so one on a
  dead connection ends while the rows are still valid. Until then it is made again beside itself, after 2.5,
  7.5 and 17.5 s on defaults, because a failover can leave a whole pool of dead connections behind.
- After a statement that was cut short the limit doubles, within the time the rows have left. So a slow
  database still gets the renewal through.
- A statement that fails does not stop the round: the rows behind it are renewed. A failed round is repeated
  after a second at most. The first failure is a Warning, later ones at most once per interval.
- A publish from the waiter's own process goes by the wait itself, whatever has become of its row.

### How long a publisher waits

Set `DeliveryConfirmationTimeout` (5 s) above the slowest delivery you expect: a look at the table and an
`Until` predicate that is busy. If it is too short, the callback gets responses whose waiters are alive; if
it is very long, a lost waiter is noticed late. A wait without a callback keeps its responses in any case.

The time runs on a monotonic clock, so setting the system clock does not change it. A poll that fails counts
as "not yet". When one fails, or takes a second or longer,
[the time begins again](recovery.md#database-channels-the-delivery-claim) once the database answers. The
claim for the callback at the end is repeated like a publish (`PublishMaxAttempts`).

A response also waits for the older ones of the same wait. If the waiter is in the publisher's own process, its
time counts from when those have been read, for up to three times the timeout in all. A publisher in another
process does not know of them. Where a wait gets so many or such large responses at once that reading them takes
longer than `DeliveryConfirmationTimeout`, raise it, or the callback gets the last response although its waiter
is alive.

### When the host stops

A delivery claim that has been sent when the channel is disposed may finish, for up to
`DisposalDrainTimeout`, and the waiter gets its response. If the claim fails or does not finish, nobody
knows whether the database has carried it out. So the waiter ends with
`AsyncResponseIndeterminateDeliveryException` instead of a cancellation, and a durable flow starts the step
again rather than waiting for a response that may be gone. The same goes for a wait that ends in any other
way after a claim whose answer was lost, unless a later claim has found out. A claim that still waits for a
connection has taken nothing: its waiter is cancelled, and the response goes to recovery. The channel waits
5 s at most for its own loops, so a database that does not answer holds nobody up.

### Outages and failover

- **A response that cannot be stored** is tried for a few seconds and then left to the transport, which
  delivers it again or dead-letters it by its own rules. The waiter does not fail with the database's error.
  That covers every connection that cannot be made, and a server that cannot take the write at the moment.
  An error that repeating cannot cure, such as a response the database refuses, does go to the waiter. Who
  calls `SetResponse` directly gets the driver's exception either way.
- **After an outage** that outlasts the subscriber rows, a count of zero proves nothing at first. The
  publish waits for up to 20 s on defaults and counts again every second, and
  [no callback runs under a live waiter](recovery.md#database-channels-a-subscriber-count-of-zero-after-an-outage).
- **After a failover** behind a name that moves, connections made before it lead to the former primary,
  which refuses writes and goes on answering reads. The first refused statement of the channel empties the
  pool, at most once every 10 s, and the next attempt goes where the name leads by then.
- **A standby may lack the newest rows.** So the channel does not believe one that nobody waits, which waits
  are registered, or that a response is still stored. Such a question fails like a refused write, and the
  transport delivers the response again; who calls `SetResponse` directly gets an
  `InvalidOperationException` that says so. The delete of a finished wait's rows is repeated once on a new
  connection.
- **A stored response that has disappeared** before a waiter took it, as after a failover to a replica
  without the latest commits, does not count as delivered: the publish throws
  `RecoveryStateUnconfirmedException`.

### A response inside your transaction

The channel never takes part in a `TransactionScope`, whatever `Enlist` says. Its claims, its rows and its
responses have to be visible to other processes at once, and a publisher could not wait for a confirmation
inside a transaction that commits later. So a response that you publish inside a scope is stored and
delivered at once, and **a rollback does not take it back**. Publish it after the commit when it depends on
that. The loops of the channel do not run in the context of the request that created the first waiter, so
they carry neither its transaction nor its `Activity` nor its log scope.

## The transport

### The queue table

One table, `asyncresponse_transport_messages`, holds all queues, told apart by the column `queue`:

| Queue | Default | What is in it |
|---|---|---|
| `WorkerQueue` | `worker` | Jobs (`WorkerJobEnvelope`), taken by the worker subscriber |
| `ResponseQueue` | `response` | Raw response JSON, taken by the response subscriber |
| `DeadLetterQueue` | `deadletter` | Messages that were given up ([how one goes back](dead-letters.md)) |

A subscriber claims one row at a time and passes over those that others hold: `FOR UPDATE SKIP LOCKED` on PostgreSQL,
`UPDLOCK, ROWLOCK, READPAST` on SQL Server. The claim counts the attempt and puts a lease on the row (`lock_id`,
`locked_until`). Renewal, attempts, dead letters, early ACK and the stop are the same on all database transports:
[transport semantics](transport-semantics.md#postgresql-sql-server-mongodb).

- **Order.** The claim takes the row that has been available longest (`available_at`, then `created_at`),
  which is the order of publishing for all that was neither delayed nor given back. A job from inside your
  transaction has the time of its publish, not that of the commit. The index `{message_table}_ready_idx`
  over `(queue, available_at, created_at)` has that order, so a claim stops at the first free row. The rows
  of waiting flows do not lie in its way: each renewal moves such a row to the end of its lease.
- **When a job is found.** At the next poll at the latest (`EmptyPollDelay`, 250 ms), but for
  [two rare kinds](#long-transactions). Subscribers in the publisher's process hear of it at once, and on
  PostgreSQL all others do too, by `NOTIFY`. A delayed job, and one that waits for its next attempt, wake
  nobody: the first poll after that finds them.
- **A publish that is repeated** because its answer was lost keeps its id and adds no second row while the
  first is there. If the job has run and gone by then, it runs again: delivery is at least once.
- **The correlation id** of a response comes from the header `CorrelationIdHeader`, else from the JSON paths in
  `CorrelationIdJsonPaths`, nested JSON strings included.
- **After a failover** the transport empties its pool as [the channel does](#outages-and-failover), at most
  once every 10 s.

### Long transactions

**A long transaction slows the queue down.** The rows of finished jobs stay in the claim's index until no
transaction is open any more that began before they were deleted. That may be a report, a dump, or a session
that somebody has left open. (On SQL Server only in a database that keeps row versions,
`READ_COMMITTED_SNAPSHOT`, which is the default on Azure SQL.) PostgreSQL takes 10 to 20 ms to read past
200,000 of them when they are in memory. So a claim does not begin at the front of the queue, but a second
before the last job that this subscriber has found.

Two kinds of jobs can lie before that place: one that was committed more than a second after its publish,
and one whose host has died. They are found from the front. The subscriber looks there once a second while
jobs are coming in, and at every second poll while none are, as long as that takes no longer than any other
claim. Beside a long transaction it does take longer. On a server whose answers take unevenly long it can
seem to, and the subscriber cannot tell the two apart. It looks less often then, and such a job can wait
longer, **up to a minute**:

- While jobs are coming in, these looks take a tenth of the subscriber's time at most.
- While none are, the pause before the next look is as long as it is since the last job. So a job that was
  committed late waits at most about as long again, and an idle subscriber costs the server next to nothing.
- No pause is longer than a minute, unless a look itself takes longer than 6 s.

What helps: end such transactions, run reports and dumps on another server, or give the queue a database of
its own if you do not publish jobs in your application's transactions
([PostgreSQL](postgresql.md#transport-architecture), [SQL Server](sqlserver.md#transport-architecture)).

### Publishing a job in your transaction

A job that you publish inside a `TransactionScope` commits or rolls back with your own writes, a durable flow's
[start](durable-flows.md#starting-a-flow-inside-a-transaction) too. Five things to know:

- **One connection.** Use the transport's data source or connection string for your own statements, and
  close your connection before you publish: the publish then gets the very connection you used. With two,
  the commit would need two phases, which [PostgreSQL](postgresql.md#operational-notes) refuses and
  [SQL Server](sqlserver.md#operational-notes) can do on Windows only.
- **One try.** Inside a scope a publish is not repeated, whatever `PublishMaxAttempts` says. Its failure can
  mean that the whole transaction is gone already. So let the scope roll back, and repeat your whole unit of
  work.
- **`Enlist=false`** in the connection string takes the transport out of your transactions: the job is out
  at once, and a failed publish is repeated as usual.
- **What stays out of your transaction:** the clean-up of dead letters, which begins when the transaction
  has ended, and the creation of the table. Neither can fail your transaction or be undone by its rollback.
- **A response is never part of it** ([above](#a-response-inside-your-transaction)).

## Tables and the first use

With `AutoCreateSchema = true`, the default, channel, transport and flow store create what is missing when
they are first used: schema, tables, indexes, and the sequence of the channel. The database has to exist.
They look for their objects first. When nothing is missing, which is the ordinary start, they run no DDL and
wait for no lock. So many hosts can start at once, and data rights are enough
([PostgreSQL](postgresql.md#rights-of-the-runtime-role),
[SQL Server](sqlserver.md#rights-of-the-runtime-login)).

`IF NOT EXISTS` alone would let two processes race, so the DDL of all three takes one lock for each schema.
In a process one attempt runs at a time, and the operations that wait for it share its result. In the
transport, a caller who gives up ends only their own wait. In the channel the attempt belongs to the
operation that began it: when that one is cancelled, the next begins anew. How long a busy table is waited
for is on the pages of the two databases ([PostgreSQL](postgresql.md#schema-creation),
[SQL Server](sqlserver.md#schema-creation)).

**Channel and transport check their tables at the first use**, whoever has created them:

- A table that is not there counts as not migrated yet. The operations fail, those of the channel with the
  names of the tables to create, those of the transport with the database's own error, and the next
  operation looks again.
- A table of the wrong shape is refused with the cause and what to do, instead of failing at the first
  publish or claim. That goes for types, nullability, primary keys, the defaults that the scripts show, the
  indexes of the channel and the settings of its sequence, for columns the server fills in by itself where
  the scripts have ordinary ones, and for a collation that takes different ids for one.
- A column of your own is fine as long as an insert that does not name it succeeds.

### A schema that you manage

Set `AutoCreateSchema = false` when your migrations own the tables, and give the application data rights
only. The scripts:

| | PostgreSQL | SQL Server |
|---|---|---|
| Channel | [three tables, a sequence, four indexes](postgresql.md#creating-the-channel-tables-yourself) | [the same](sqlserver.md#creating-the-channel-tables-yourself) |
| Transport | [one table, two indexes](postgresql.md#creating-the-transport-table-yourself) | [the same](sqlserver.md#creating-the-transport-table-yourself) |
| Flow store | [one table](durable-flow-state-stores.md#postgresql) | [one table](durable-flow-state-stores.md#sql-server) |

### Names

- Use simple names for schemas and tables: letters, digits and underscores, not beginning with a digit, of
  at most 63 characters on PostgreSQL (which cuts longer ones without a word) and 128 on SQL Server.
- Channel and transport need tables with different names when they share a schema.
- The sequence `{MessageTable}_ack_seq` and the indexes `*_idx` are found by their names. For a very long
  table name its end is cut to make room for the suffix. The start refuses names that collide.
- When a name belongs to another component's object, the first use says so and asks you to rename one of them.

### Schemas of earlier builds

With `AutoCreateSchema = true` the packages change what an earlier build has created, at their first start.
With `false` they fail, or warn, with the statement to run. The statements are on
[PostgreSQL](postgresql.md#upgrading-a-manually-managed-schema) and
[SQL Server](sqlserver.md#upgrading-a-manually-managed-schema).

- **Channel: `acked_seq` and its sequence.** The column is nullable, so older hosts can go on while you add
  it. What they claim has no number, and goes by its time instead.
- **Transport: the index `{message_table}_ready_idx`.** Without it a claim sorts or reads the whole backlog,
  so a burst of K jobs costs O(K²). That is speed, not correctness: with `AutoCreateSchema = false` its
  absence is only a warning. A package that builds it does so with a plain `CREATE INDEX`, which blocks
  every write to the queue for as long as it takes. So on a large table (dead letters that were kept,
  sleeping flows) build it yourself **before** the rollout. The index `{message_table}_claim_idx` of earlier
  builds does not do. The packages never drop it; do that once no host runs such a build.

### A system that answers through the table

A remote system that answers through the response queue inserts rows into the transport's table. The worker
queue is in the same table, and a row there is a job: it can call any service registered in your container,
unless [an allowlist](security.md#callback-authorization-opt-in-allowlist) says otherwise. So **the right to
answer is also the right to run jobs**, until the database tells the two apart. Give the remote system a
login of its own and a rule that lets it into the response queue only. The rule is ready to copy: a
row-level policy on [PostgreSQL](postgresql.md#rights-of-a-remote-responder), a security policy on
[SQL Server](sqlserver.md#rights-of-a-remote-responder). If you have [named reply targets](operations.md),
list the queue of each in it.

## Connection pools

Size the pool for all instances of your application together, below what the server allows. Under early ACK
the load can otherwise use up its connections. Which pools there are differs: on
[PostgreSQL](postgresql.md#configuration-checklist) all three packages use the one data source that you
register, on [SQL Server](sqlserver.md#configuration-checklist) each has a pool of its own.

## Clean-up

- **Dead letters** are kept for ever unless you set the transport's `DeadLetterRetention`
  ([how they are pruned](transport-semantics.md#postgresql-sql-server-mongodb)).
- **Expired rows of the channel** are deleted along the way, at most every `PruneInterval` (30 s) in each
  process: with a publish, a new wait or a look for registrations. That covers the rows of every correlation
  id, also those of processes that have crashed. It goes in batches of 1,000 for up to 2 s, and passes over
  rows that somebody else holds.

## Monitoring

Watch the size of the tables, the number of dead letters, the connections and the lock waits with the tools
of your database. The library reports its own metrics ([observability](observability.md#instruments)), not
the depth of the queue.
