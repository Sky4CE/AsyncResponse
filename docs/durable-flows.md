# Durable flows

AsyncResponse's headline use is awaiting one response. Its most powerful use is composing
**dozens** of them: a multi-step flow across remote services, written as plain sequential C#,
that survives crashes, redeploys, and redeliveries mid-step and resumes exactly where it left
off. For that it needs a flow store and a worker transport that outlive the process: see
[what to register](#what-to-register). Durable flows are a first-class API in
`AsyncResponse.Core` — the library owns the
checkpointing, the crash-recovery bookkeeping, and the recovery callbacks, so your flow is just
the steps. Built-in flow stores also fence duplicate deliveries across application replicas with
atomic creation, optimistic revisions, and a renewable execution lease.

**On this page**

- [What to register](#what-to-register) · [Starting a flow inside a transaction](#starting-a-flow-inside-a-transaction)
- [The rules (there are only three)](#the-rules-there-are-only-three)
- [Injecting your own services](#injecting-your-own-services-signalr-audit-metrics)
- [Child flows](#child-flows)
- [Durable timers and scheduling](#durable-timers-and-scheduling)
- [What happens when things die](#what-happens-when-things-die) · [Setting a run aside](#setting-a-run-aside)
- [Editing a flow](#editing-a-flow) · [Compensation](#compensation)
- [Cookbook: patterns from production flows](#cookbook-patterns-from-production-flows)
- [Testing your flows](#testing-your-flows) · [Observing runs](#observing-runs)
- [Storage: where flow state lives](#storage-where-flow-state-lives)
- [Under the hood](#under-the-hood) · [Honest comparison with a dedicated workflow engine](#honest-comparison-with-a-dedicated-workflow-engine)

```csharp
public sealed record ProvisioningInput(long TenantId);

public sealed class TenantProvisioningFlow(
    IWorkspaceService _workspaces,      // a plain local dependency
    IMigrationService _migrations,      // remote systems that reply via broker/webhook
    IImportService _imports,
    INotifier _notifier) : IDurableFlow<ProvisioningInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, ProvisioningInput input)
    {
        // A local step: runs once per flow run, its result is memoized in the flow state.
        var workspaceId = await flow.StepAsync("create-workspace",
            () => _workspaces.CreateAsync(input.TenantId));

        // An awaited step: triggers the remote job and durably awaits its terminal response.
        var migration = await flow.AwaitStepAsync<MigrationResult>("run-migration",
            trigger: cid => _migrations.StartAsync(input.TenantId, cid),
            until: r => r.Status != MigrationStatus.Running);

        if (migration.Status == MigrationStatus.Failed)
            throw new DurableFlowFailedException($"Migration failed: {migration.Message}");

        // Progress-aware awaited step: intermediate responses keep the wait open.
        await flow.AwaitStepAsync<ImportResult>("import-data",
            trigger: cid => _imports.StartAsync(input.TenantId, cid),
            until: async r =>
            {
                if (r.State == ImportState.InProgress)
                {
                    await flow.ReportProgressAsync(r.Message);   // → FlowState.LastMessage → your UI
                    return false;
                }
                return true;
            });

        // A durable timer: on a transport with native delayed delivery the run SUSPENDS for six
        // hours — no worker, lease, or memory held — and a crash mid-sleep resumes the remainder.
        await flow.DelayAsync("settle", TimeSpan.FromHours(6));

        await flow.StepAsync("notify", () => _notifier.SendProvisionedAsync(input.TenantId));
    }
}
```

Register the flow class and start it:

```csharp
builder.Services.AddScoped<TenantProvisioningFlow>();
// or, on the registration chain: .WithDurableFlow<TenantProvisioningFlow, ProvisioningInput>()
// — the same scoped registration plus a statically typed execution route (required under
// trimming / Native AOT, see aot.md).

// anywhere (e.g. a controller) that injects IDurableFlows:
var flowId = await _flows.StartAsync<TenantProvisioningFlow, ProvisioningInput>(
    new ProvisioningInput(tenantId));          // optional flowId: parameter for idempotent starts

// later: observe or kick it
FlowState? state = await _flows.GetStateAsync(flowId);
await _flows.ResumeAsync(flowId);
```

The input is stored as JSON and handed to every execution: use one record with named properties. A
value tuple, or a type that holds one, is refused with an `ArgumentException`, because JSON does not
store its items; the same goes for the arguments of a job and of a recovery callback. A tuple behind an
`object` member is not noticed and arrives empty. (A step may *return* one: step results are stored with
their fields.)

A `WithDurableFlow` registration is for one input type. A class that implements `IDurableFlow<T>` for
several is registered once for each; an input without a registration is found by reflection, which
needs an untrimmed app.

Every response type a flow awaits (`MigrationResult` and `ImportResult` above) must override
`IAsyncResponsePayload.OnRecovery()`. Each awaited step registers lost-subscriber callbacks, and the
channel refuses to create the waiter (`InvalidOperationException`) for a type that leaves the
default. Return `Resume`, `Fail`, or `KeepWaiting` for progress messages, as described in
[recovery.md](recovery.md#onrecovery--classifying-recovered-responses).

### What to register

Every registration chooses exactly one flow state store. `.WithInMemoryDurableFlows()` is the
zero-infrastructure choice for applications that only await individual responses (no ledger exists
until a flow starts). Flows that go on after a restart need two things: a provider-backed store, which
keeps their ledgers, and a broker or database transport, which keeps the jobs that wake them. With
`.WithInMemoryTransport()` those end with the process, and every run in flight stands still until
`ResumeAsync(flowId)` ([on one node, too](durable-flow-state-stores.md#sqlite)).

```csharp
var connectionString = builder.Configuration.GetConnectionString("SqlServer")
    ?? throw new InvalidOperationException("ConnectionStrings:SqlServer is required.");

builder.Services.AddAsyncResponse()
    .WithSqlServerChannel(options =>
        options.ConnectionString = connectionString)
    .WithSqlServerTransport(options =>
        options.ConnectionString = connectionString)
    .WithSqlServerDurableFlows(options =>
        options.ConnectionString = connectionString);
```

Built-in store packages cover SQL Server, PostgreSQL, MySQL/MariaDB, SQLite, Oracle, MongoDB,
Azure Cosmos DB, DynamoDB, and EF Core; `.WithDurableFlows<TStore>()` plugs in your own. See
[Storage](#storage-where-flow-state-lives).

### Starting a flow inside a transaction

Inside a `TransactionScope`, `StartAsync` publishes the start job and writes nothing else. Whether the
job belongs to the transaction depends on the worker transport:

| Transport | The start job |
|---|---|
| PostgreSQL, SQL Server | commits or rolls back with the scope, so the flow exists if, and only if, your own writes do. The scope must have a single connection, to the transport's database ([what to know](postgresql-and-sqlserver.md#publishing-a-job-in-your-transaction)). With `Enlist=false` the job is out at once |
| Azure Service Bus | commits or rolls back with the scope too, but only when nothing else is in it, and at isolation level `Serializable`, a scope's default. Service Bus takes no part in distributed transactions: with a database in the same scope, the start, the database call or the commit fails |
| All others | is out at once, whatever becomes of the transaction |

```csharp
// The PostgreSQL or SQL Server transport, and the orders in the same database.
using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
await _orders.InsertAsync(order);
await _flows.StartAsync<ShipOrderFlow, ShipInput>(new(order.Id), $"ship-{order.Id}");
scope.Complete();
```

With any other transport, end the transaction first and start the flow then. A process that dies in
between leaves an order without a flow, so repeat the start for such orders; the id makes that safe:

```csharp
using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
{
    await _orders.InsertAsync(order);
    scope.Complete();
}

await _flows.StartAsync<ShipOrderFlow, ShipInput>(new(order.Id), $"ship-{order.Id}");
```

If the flow may run whatever becomes of the transaction, keep the start where it is and suppress the
transaction around it, with `new TransactionScope(TransactionScopeOption.Suppress,
TransactionScopeAsyncFlowOption.Enabled)`. It then behaves as outside of one.

Inside a transaction:

- **The worker that receives the job creates the run.** Until then `GetStateAsync` returns `null` and
  `ResumeAsync` throws.
- **`StartAsync` does not repeat a failed publish.** A database may have rolled the whole transaction back
  by the time the publish fails (SQL Server does when it picks a deadlock victim), and a second attempt
  would commit the job alone. On a `DurableFlowNotDispatchedException`, roll back and repeat the whole unit
  of work. `InnerException` is the transport's own error; if it says that the transport cannot take part in
  the transaction, start the flow after it instead.
- **A reused `flowId` is checked against committed runs only.** A start that turns out to be bound to
  different work later is dropped by the worker, with an error in its log.

## The rules (there are only three)

1. **Step names are stable and unique** within the flow — they key the checkpoints. Renaming a
   step makes in-flight runs re-execute it under the new name. When a name holds data, cut it between
   characters: one that ends in half an emoji cannot be stored and is refused with an
   `ArgumentException`, as is such a key for `SetValueAsync`.
2. **Steps are idempotent** (or harmless to repeat). Everything is at-least-once: a crash
   between a step completing and its checkpoint persisting re-executes that step on resume, and a
   trigger whose call has failed or whose step has timed out sends its request again. Give a remote
   system that recognises repetitions the flow id and the step's name as its key, `$"{flow.FlowId}/charge"`:
   that is the same each time. The correlation id is not. It is a new one for every request, and only
   says where the answer goes. Nor is the flow id alone enough, since all steps of the run share it.
   A `CancellationToken` passed to a step cancels it only *before* its body runs; once the side effect
   has happened, the completion checkpoint is written uninterruptibly.
   A token that cancels a checkpoint mid-write (`SetValueAsync`, `ReportProgressAsync`, an awaited
   step's breadcrumb) surfaces as `OperationCanceledException`, and one read before the next step
   body settles whether the write committed — the execution continues from it, or, if another
   writer moved the ledger meanwhile, is abandoned before that body runs.
3. **The flow class resolves from DI by its persisted type name** — register the class itself
   and treat its name like a recovery-callback name: rename only with a forwarding type. **Deploy a
   new flow class to every replica that reads the worker queue before anything starts it**, in a
   deployment of its own or with the start behind a flag: a replica that does not have it yet takes
   the start job all the same, fails it, and can use up its delivery attempts (see
   [operations](operations.md#best-practices)).

Everything else — what your `ExecuteAsync` does between steps, conditionals, loops, computed
values — is ordinary C#. Values that must stay stable across resumes (computed dates, generated
ids) belong inside a `StepAsync<TResult>` so they're memoized rather than recomputed. The execution
that runs the body gets the body's own object back; every re-run gets what its JSON holds. That is the
public properties and public fields, so a value tuple comes back whole, but not a member the
serializer ignores: return a type that holds everything the flow reads later. An object of a derived type
comes back as the type that the step declares, so `result is Declined` is false in a re-run, and a warning
names the step; declare a `[JsonPolymorphic]` type if the flow is to branch on that. A lazy sequence (a LINQ
query, an iterator) comes back from its JSON the first time too, since reading it again would run its
code again. That covers a sequence that is the result itself; call `ToList()` on one inside a tuple or
a record.

A result that JSON cannot read back, such as an interface or a client's response object, does not fail
the execution that produced it. A warning names the step, and a **re-run** of the flow fails there. It
happens by accident with a one-line lambda that returns something nobody uses; return nothing instead:

```csharp
await flow.StepAsync("notify", () => _http.SendAsync(request));                     // stores the response
await flow.StepAsync("notify", async () => { await _http.SendAsync(request); });    // stores nothing
```

One public field that JSON cannot write or read back (a delegate, a `NaN`, an interface) costs the
result all its public fields. A warning names the step here too, and a re-run gets the result without
them. A value tuple has nothing else: it comes back with default values when JSON cannot write an item,
and fails the re-run when JSON cannot read one back.

Steps run **sequentially**: await each step before starting the next — starting one while another
is still executing (e.g. `Task.WhenAll` over steps; child flows and timers are steps too) throws
`InvalidOperationException`. Run parallel work inside one step's body, without starting steps in it.
Parallel work may report progress and set values: overlapping `ReportProgressAsync` and
`SetValueAsync` calls write one after the other. The last message wins, and each value is kept.

Await every call. When a flow returns while a local step is still running, the engine waits for the step's
body and stores its result, and when the body fails, so does the attempt. An awaited step or a timer that
the flow does not wait for any more is given up when the run ends, also one inside a local step: a warning
names the step, and an answer that comes later is ignored. So a flow may limit a wait with `Task.WhenAny`,
but the step's own `timeout` is the better limit. A limit of flow code's own begins anew when the process
restarts, and when a wait that outlasts its message is
[handed over to a fresh one](timers-and-scheduling.md#timers-that-wait-in-process), so it may never be reached.
The step's survives both, and with it the engine knows that the run goes on: for code that runs beside an
open step it takes the run to be waiting, so if that code ends the process every time, the run never comes
to its [delivery limit](#what-happens-when-things-die). A
trigger that is still running at the end is waited for, for a minute at most. If it hangs, the attempt
fails, and the next one waits for the answer. So give what a trigger calls a time limit. A child flow is
started all the same, and the run waits for it. Once a run has ended, a call that was left running writes
nothing and runs nothing any more, and throws.

**A trigger sends the request, and an `until` predicate judges a message.** A local step (`StepAsync`) may
run in both, and does so once per run. In a predicate that is at the first message that gets there; at the
later ones its result comes from the checkpoint. When an answer comes so quickly that the trigger is still in
a step of its own, a step in the predicate waits for that one to end, and the other way round, for five
minutes at most. A trigger runs again, under a new correlation id, when its step has timed out, and a step
inside it is skipped then. So **never put the request itself into a step**: nothing would be sent the second
time, and the run would wait for the answer to an id that nobody knows. A warning names both steps when that
may have happened.

**A trigger or a predicate that throws fails the step**, and the next attempt sends the request again. After a
trigger that has thrown, an answer that is here all the same still counts, because the remote system may have
done the work before the reply to the call was lost: the step goes on with it, and a warning has the trigger's
exception. The trigger does not run again then, so what it does *behind* its request, a local step or a stored
value, may be left out for good: give that a step of its own after the awaited one. A predicate that throws
loses the message in hand. So **what must follow the final message belongs into a step after the awaited one**,
not into the predicate: a mail server that is away for a moment would otherwise cost the answer.

Nothing that waits can run there. In a trigger an `AwaitStepAsync`, an unfinished child flow and a timer
longer than `TimerInProcessThreshold` (10 seconds by default, whatever the transport) throw an
`InvalidOperationException`, because the next execution would wait for the answer to a request that was
never sent. In a predicate an `AwaitStepAsync`, an unfinished child flow and any timer do, because every
later message would have to wait too. Give them a step before or after this one. The attempt ends as a
retriable failure, and the run goes on once the flow is corrected. In a predicate it costs the message in
hand, though, which counts as progress: if that was the answer, the step waits until its deadline.
`GetValue`, `SetValueAsync` and `ReportProgressAsync` work in both.

**A waiting step does not hold up the worker queue.** While a step waits for its answer, the subscriber
goes on with the next job, so an approval that takes a weekend stops nothing, and a step may wait for a
job of the same application. The run keeps its delivery open and its lease renewed meanwhile, which is
why a replica warns, and slows down, when more flows wait in it than `WorkerSubscriber.MaxWaitingJobs` (256
by default; see [transport semantics](transport-semantics.md#identical-everywhere)). When the answer is there,
the flow goes on as soon as the job that is running then has ended or waits itself. The step's `until`
predicate does not wait for a turn: it runs whenever a message comes, possibly beside another job.

**Kafka is the exception: there a waiting flow holds its partition.** The jobs behind it run only once it has ended or
given up. A step must not wait for a worker job of the same application there, because that job may be behind the
flow itself: the step then waits until its time-out. How many partitions to plan for, and what helps long
timers, is in [transport semantics](transport-semantics.md#kafka).

Hold no lock across an awaited step, a timer or a child flow when other jobs need the same one: such a job
gets the place of the waiting flow, blocks on the lock there, and the flow cannot go on and release it. The
engine ends that only after five minutes, when a flow that has not got a place is handed over to a fresh
delivery: its code unwinds, `finally` blocks included, and the run goes on from its last checkpoint.

A `TransactionScope` held across an awaited step, a timer or a child flow does not cover it: the engine's
wake-ups are never part of your transaction, and when the run is suspended there, the scope rolls your own
writes back while the steps completed inside it stay completed. Open a scope inside a step, around that
step's own writes.

## Injecting your own services (SignalR, audit, metrics)

A flow is a plain DI class: inject whatever it needs and call it from anywhere — step bodies,
between steps, or inside `until` predicates. Pushing live progress to a UI is just another
dependency:

```csharp
public sealed class ReportFlow(
    IHubContext<ProgressHub> _hub,          // SignalR — or any service you own
    IReportJobs _jobs) : IDurableFlow<ReportInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, ReportInput input)
    {
        await flow.AwaitStepAsync<JobResult>("build-report",
            trigger: cid => _jobs.StartAsync(input.ReportId, cid),
            until: async r =>
            {
                if (r.State == JobState.Running)
                {
                    await _hub.Clients.Group(input.ReportId).SendAsync("progress", r.Message);
                    await flow.ReportProgressAsync(r.Message!);   // and persist it on the state
                    return false;
                }
                return true;
            });

        await _hub.Clients.Group(input.ReportId).SendAsync("done", flow.FlowId);
    }
}
```

One idempotency note: side effects in `until` predicates fire once per *received message*, and
side effects in step bodies fire once per *step execution* — which, under crash-resume, is
at-least-once. A duplicate "progress 50%" toast is usually fine; put a side effect that must not be
repeated into its own checkpointed `StepAsync`. For a progress message that works inside the predicate too,
once for the whole wait: name the step after the message (`$"announce-{r.State}"`) when several messages have
one each. What follows the final message goes behind the awaited step, for the reason
[above](#the-rules-there-are-only-three).

**Tenant, principal, trace id.** With an `IAsyncResponseContextPropagator` registered, a run keeps the
ambient context it was started with: it is captured by `StartAsync`, stored in the ledger, and restored
before every execution. It never executes under anybody else's, neither that of the operator who calls
`ResumeAsync` nor that of the webhook whose response is recovered. A run started without a tenant, by a
schedule for example, executes without one, so take the tenant from the input there. A child flow captures
the context of the flow code that starts it. The in-memory transport also hands a job the `AsyncLocal`
state of the code that published it, whoever that is (or, when that is a job itself, the state that one was
started with); a broker does not.

A wake-up does carry the context of whoever published it, but only to find the run: a flow store that
keeps each tenant's runs in the tenant's own database is asked under it. Resume such a run under its
tenant.

## Child flows

Use child flows when a stage is large enough to deserve its own durable ledger, progress screen,
or retry boundary. The parent starts the child once and then parks: no worker is held while the
child (or grandchildren) run.

```csharp
public sealed class TenantProvisioningFlow(INotifier _notifier) : IDurableFlow<ProvisioningInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, ProvisioningInput input)
    {
        FlowState migration = await flow.AwaitChildFlowAsync<TenantMigrationFlow, MigrationInput>(
            "migrate-tenant",
            new MigrationInput(input.TenantId));   // child id defaults to "{parentFlowId}:migrate-tenant"

        await flow.SetValueAsync("migration-flow-id", migration.FlowId);
        await flow.StepAsync("notify", () => _notifier.SendProvisionedAsync(input.TenantId));
    }
}
```

`AwaitChildFlowAsync` checkpoints the parent step with the child id, creates the child `FlowState`
with `ParentFlowId`/`ParentStepName`, enqueues the child, and suspends the parent run. When the
child reaches `Succeeded` or `Failed`, the child executor re-enqueues the parent, which reloads the
child: `Succeeded` completes the parent step; `Failed` completes it with the failed child snapshot
and, by default, throws `DurableFlowFailedException`. A failed child's step keeps `Faulted = true`
so operators see the failure on the step itself. The parent always reads the child through
`IFlowStateStore.LoadCurrentAsync` — the outcome is memoized into the parent's ledger, whose fences
say nothing about the child's, and under a reused child id an older copy would be the *previous*
run's outcome.

**The child id contract.** A child flow id is **exclusive to one step of the parent that started
it**: the notification that resumes a parent follows the child's single `ParentFlowId`, so awaiting
an id that belongs to another parent, or to a top-level run started with `IDurableFlows.StartAsync`,
would park forever. For an id you pass yourself the library throws `DurableFlowFailedException` instead. While the child is still
running, its flow type, input type, and semantic JSON input are validated against the call too, so a
child is never awaited under input it did not receive. Once the step has completed, or the child it
recorded has finished, only the ownership rule above still applies: a renamed child class or an
edited input logs a warning and the child's outcome is used (see
[editing a flow](#editing-a-flow)). The default id is always safe. It is `{parentFlowId}:{stepName}`, and if
another run has that one already, the child gets it with a suffix (`…~1f0c5a7d92b34e68`) and a warning says so:
read `ChildFlowId` of the parent's step instead of putting the id together yourself. Pass
a custom nonblank `flowId` only when it is unique per parent step and stable on every replay.

**All runs share one namespace of ids.** An id that comes from outside needs a prefix of your own, such as
`$"web-{tenantId}-{requestId}"`, for `StartAsync` as well as for a custom child id. Without one its sender can take an id
that another part of the application is going to use, or wake somebody else's run. `StartAsync` refuses ids that begin with
`sched:`, which belong to the occurrences of [scheduled flows](timers-and-scheduling.md#cron-scheduled-flows).

**Flow ids are a portable contract**, enforced centrally at creation so an id cannot work on one
store and fail on another. Every final id — root, composed child, scheduled occurrence — must:

- fit `DurableFlowOptions.MaxFlowIdLength` (400 UTF-16 code units — the `flow_id` column length in
  the SQL Server, MySQL, Oracle, and EF Core stores);
- fit `DurableFlowOptions.MaxFlowIdBytes` (1023 UTF-8 bytes — the Cosmos DB id limit; 400
  non-ASCII characters can reach 1200 bytes);
- be non-empty, well-formed UTF-16 (no unpaired surrogates), and free of `/`, `\`, `?`, `#`
  (Cosmos rejects them), control characters, line and paragraph separators, and controls of the
  writing direction ([which ones](security.md#explicit-correlation-id));
- carry no leading or trailing space — SQL Server pads the shorter operand of an equality
  comparison (binary collations included) and MySQL's `utf8mb4_bin` is PAD SPACE, so `flow` and
  `flow ` would be one key to those stores and two flows to the engine.

One rule is the Cosmos DB store's own, and holds only for a `CosmosClient` in **gateway mode**: no `%` before
two hexadecimal digits (`ACME%2F42`), and not `.` or `..` alone. The SDK puts the id into the address of a
request, where these mean something else. `StartAsync` refuses such an id there.

Ids are compared **ordinally** everywhere — `flow-a` and `FLOW-A` are two flows — and the
relational stores make the database agree (SQL Server and MySQL pin a binary collation; PostgreSQL,
Oracle, and SQLite verify the comparison is ordinal). Budget root ids for growth: each child level
appends `:{stepName}`, and `WithScheduledFlow` wraps its name as `sched:{name}:{timestamp}`
(validated at registration). A non-portable root id is rejected at `StartAsync`; a non-portable
composed child id fails the parent terminally with the budget in the message. Only new ids are judged: a run
that an older build has stored under an id with an invisible character goes on, and can start its children.

**No timeout on a child wait — deliberately.** A suspended parent holds no worker, so there is
nothing to time out cheaply; the child is bounded by its own step timeouts and by the worker
transport's dead-lettering. A stuck child shows up as the child's alarm (its DLQ entry or its stale
ledger), not as a silent parent hang — see the failure table below.

**What the parent memoizes.** The child snapshot the parent stores omits the child's captured
ambient `Context` and the `ResultJson` of the child's *own* child steps (their id, completion, and
fault marker are kept), so a memoized snapshot stays the same size at any nesting depth instead of
re-escaping every level below it. A grandchild's outcome lives in its own ledger, loadable through
`IDurableFlows.GetStateAsync(step.ChildFlowId)` while that ledger lives. The child's own local step
results *are* embedded, so keep large payloads in your own storage and pass references. The
`FlowState` that `AwaitChildFlowAsync` returns is this snapshot on **every** execution, including
the first, so parent logic sees one shape before and after a restart. Oversized checkpoints are
covered under [ledger size and cost](#ledger-size-and-cost).

For best-effort child work, keep the failure as data:

```csharp
var audit = await flow.AwaitChildFlowAsync<AuditFlow, AuditInput>(
    "audit",
    new AuditInput(input.TenantId),
    failOnChildFailure: false);

if (audit.Status == FlowRunStatus.Failed)
    await flow.ReportProgressAsync($"Audit failed; continuing ({audit.LastMessage})");
```

Do not hand-roll child waits by combining `AwaitStepAsync` with `IDurableFlows.StartAsync`. The parent
would keep its delivery open, and its lease renewed, for as long as the child runs. The child-flow
primitive parks the parent instead: it holds nothing while its child runs, however deep the chain is.

## Durable timers and scheduling

Flows sleep durably — `await flow.DelayAsync("payment-window", TimeSpan.FromDays(3))` — and
flows start on cron schedules (`WithScheduledFlow<TFlow, TInput>("nightly", "0 6 * * *", …)`)
with at most one run per occurrence across replicas and no leader election. The due time is a
checkpoint (crashes resume the remainder, never restart the delay), and on transports with
native delayed delivery a sleeping run suspends entirely — no worker, no lease, no memory while
it sleeps. The full design, the per-transport delayed-delivery matrix, cron syntax, and DST
semantics live in [durable timers, delayed jobs, and cron-scheduled flows](timers-and-scheduling.md).

## What happens when things die

The flow body always runs from the top; checkpoints make re-running cheap and safe. That single
property makes every failure mode collapse into "run it again":

| What dies | What the library does |
|---|---|
| Process crashes **before** a step | Worker redelivery re-runs the flow; completed steps skip; the step runs normally. This relies on the worker subscriber's default `AckAfterHandlerCompletes`: the wake job stays unacknowledged until the handler finishes |
| The process ends, by a crash or a deploy, and the worker transport is **in-memory** | The wake-ups of all runs in flight end with it. With a provider-backed store their ledgers stay `Running`, and nothing goes on with them until `ResumeAsync(flowId)` is called for each; startup warns about the pair. Only a run that awaits a step through a durable channel is woken by its answer. The rows below need a broker or database transport |
| The worker subscriber uses **early ACK** (`UseAckAfterEnqueue`) | Refused at startup: a crash after the ACK but before execution would strand the run as `Running` with no lease, no queued job, and no way to discover it. `DurableFlowOptions.AllowEarlyAckWorkerSubscriber = true` accepts that risk — a stranded run then waits for an operator `ResumeAsync(flowId)` (a run already awaiting a step also self-heals when its response arrives and recovery re-enqueues it) |
| Process crashes **while awaiting** a remote step | The re-run **re-attaches** to the in-flight wait via the persisted correlation-id breadcrumb — the request is *not* re-sent; progress keeps streaming. Another process takes the wait up once the lease of the dead one is over, a minute or so later. An answer that lands before that is recovered into the checkpoint, and a refusal ends the run without the flow's own handling of it, as at a host stop (below). One unavoidable sliver: a response already claimed for delivery at the instant of the crash (or whose recovery registration a cancelled execution's teardown deleted as it arrived) cannot be replayed, so the re-attached wait ends at the step timeout and the idempotent step restarts fresh. Waiter disposal first drains an in-flight delivery (bounded by the channel's `DisposalDrainTimeout`); if that budget lapses, the wait faults as *indeterminate* and the step restarts fresh immediately instead of re-attaching to a possibly consumed correlation id |
| Processes crash **again and again** while a flow waits in them | That costs the run no delivery attempts, although NATS, SQS, Azure Service Bus and the quorum queues of RabbitMQ count every delivery and nobody can set their count back: the re-run finds the wait in its ledger, publishes a fresh wake-up, acknowledges the old one, and waits under the new. A timer that waits in process does the same. That is for a run that **gets on**. After [five executions in a row that led nowhere](durable-flow-state-stores.md#lease-contention-and-deployments-that-change-the-lease-duration) it keeps its message and reaches the limit: a step that times out every time, a flow that fails while it waits, or one whose own code ends the process. (Kafka counts no deliveries. There the count in the ledger is the limit: after `MaxDeliveryAttempts` such executions, two at least, the wake-up of a run that has not come to a wait is dead-lettered without another one.) A *trigger* that ends the process does so only once per timeout of its step, because the next execution finds the step waiting |
| The host **stops** while a step awaits its response (a deploy) | The step waits on for a moment, in which an answer still completes it here: five seconds at most, less where the [worker transport](transport-semantics.md) has less time to stop. (A step that the flow only reaches after that is left to the next process, before its request is sent.) Then the wait is handed over like a timer's: the run checkpoints, publishes an immediate wake-up and acknowledges its delivery, so a wait that spans many deploys spends no delivery attempts. (A run that has its answer by then, and only waits for its turn behind another job, is handed over in the same way.) The step's recovery registration stays, and an answer that lands before the next process waits is recovered into the checkpoint. A refusal that lands in that gap (an exception, or a payload whose `OnRecovery()` says `Fail`) ends the run, as for any lost waiter, without the flow's own handling of it. The next process re-attaches with the deadline the step was given at first. See [Compensation](#compensation) for what flow code sees |
| The **flow store is down while a flow waits** | The wait goes on, and costs no delivery attempt, until an hour after the run's lease is over (`MaxLeaseContentionWait`). A flow that waits for an answer, a timer or its turn needs nothing from the store, so a lease that runs out meanwhile is only in doubt. Once the store answers, the execution takes the lease again, and goes on if nobody has written the ledger since. A wait that ends during the outage waits for the store as well, and other jobs run meanwhile: flow code goes on only when the run is known to be its own. After that hour the delivery goes back, because it may be this replica alone that cannot reach the store. Another one takes the wait up then, and in an outage that hits them all each waiting run loses about one attempt an hour. Where the store answers and refuses (a wrong password, a missing right) nothing is gained by waiting, and the delivery goes back as soon as the lease is over. The answer to a step is not lost with that: one that comes later finds the step's recovery registration, and one that is here already is kept (below). A wake-up or a start that arrives during the outage waits in the same way, and a warning once a minute says how many there are. Once more of them wait than `WorkerSubscriber.MaxWaitingJobs` allows (256), the subscriber takes only one more per second until the store is back |
| The **flow store is down** when a step has done its work | The checkpoint is repeated for as long as the lease lasts (`ExecutionLeaseDuration`, a minute), so a short outage or a failover goes unnoticed. After that another replica may have the run: the attempt ends with the store's own exception, and the redelivery runs the step again. A store counts as down when it cannot be reached, does not answer in time, throttles, or is starting, stopping or failing over. Any other failure ends the attempt at once |
| The **flow store is down** when the response arrives | The channel has already forgotten the response, so the execution keeps it. When the store is back in time, the flow goes on with it as if nothing had happened (see above). Otherwise it is stored without the lease as soon as the store takes it: tried again every ten seconds or so, up to the step's deadline, with one last attempt when the host stops. (When that fails, too, the response is lost, an error says so, and the request is sent again after the step's deadline.) The attempt then ends as a lost lease, and the redelivery continues from the stored result. A refusal that the remote system sends is kept in the same way, also when another execution waits for that answer by then: its wait ends, and the request is sent again. A step that has failed by itself (its time is up, or the predicate has thrown) is only recorded while no other execution has the run; a warning says so. A response the store can **never** take (the ledger would exceed `MaxStateBytes` or the provider's own limit, or JSON cannot write it) ends the run as `Failed`, whichever execution has it by then, with a message that names the step and, for the size, both numbers: sending the request again would repeat an operation that has succeeded and bring the same response. A ledger that has no room for that message either keeps what fits of it, and the log has the rest. Return a reference to large data instead |
| The **request of an awaited step is not sent**, and the flow store is down as well | A trigger that throws has failed its step, whatever has become of the lease. That is recorded as soon as the store takes it, so the next execution sends the request instead of waiting for an answer nobody will give. The execution holds its delivery until then |
| The **channel is down** when the flow reaches an awaited step | The step has not begun, and nothing is sent. The run gives its place to other jobs and tries again, every ten seconds or so, until the channel is back; a warning says so. Then the request goes out, in the run's turn and with the step's whole timeout. That costs no attempt for an hour. After that the attempt fails and the redelivery tries for another hour, so that a run whose host lacks a permission on the channel comes to the dead letters in the end. A step whose request is out already keeps its deadline. A host that stops meanwhile hands the run over. Any other failure to register the wait ends the attempt, and the redelivery comes to the step again; flow code cannot take that for a failed step (see [Compensation](#compensation)) |
| A **redelivery repeats faster than an awaited step's timeout** | The step's fault deadline is persisted when the wait is first armed, so each re-attach arms only the remainder of the original window. A deadline that already elapsed faults the step immediately (after checking whether recovery completed it in the gap) |
| Process is **down** when a progress/success response arrives | `OnRecovery() == Resume` routes the materialized payload to the auto-registered recovery callback: it finds the step by correlation id, checkpoints the payload, clears the pending wait, and re-enqueues the run. A payload that classifies a progress message as `KeepWaiting` fires nothing and keeps the registration armed, so only the terminal response resumes the run |
| A response is recovered **while an execution is still waiting for it** | The channel could not reach the waiting process for a moment (a dropped connection), so recovery in another process checkpointed the response. The wake-up it publishes finds the waiting execution's lease alive and is acknowledged as a duplicate, so the waiting execution looks for itself: one minute into the wait, then at doubling gaps of at most 15 minutes, an awaited step reads its own ledger. Where recovery runs in the same process it looks at once. It continues with the recovered result, without sending the request again. The same look ends the wait once someone else has ended or [suspended](#setting-a-run-aside) the run, or written its ledger in any other way: this execution could not store its answer any more, and the next one takes the wait up |
| Process is down when a **failed** response arrives | `OnRecovery() == Fail` routes to the auto-registered **failure** callback: the run is marked `Failed` — a failure is never resumed as a success |
| A replica that **does not have the payload type** gets the response of a run whose process is down, or lacks something else that reading it needs | It cannot tell a success from a failure, so it hands the message back, and the run stays `Running`. A replica that has the type resumes it. If none has, the message ends in the dead-letter queue with its payload; deploy the type and replay it ([recovery.md](recovery.md#when-this-process-cannot-read-the-response)) |
| A response is **larger than `MaxInboundMessageChars`** | It is dropped, and if the message has the correlation id in a header, the run ends as `Failed`, whether its process waits at the moment or is down. The ledger's last message names both sizes. The request is not sent again: that would repeat the remote operation and bring the same answer. Raise the option on every replica, or have the remote system send a reference to the data, before you start the run anew |
| The **terminal** response itself was the lost message | Its payload is already the step result. The resumed run skips that completed await and continues; it neither waits on a consumed correlation id nor re-sends the request |
| The same flow job is delivered to two replicas | Atomic start preserves the first input, and the execution lease lets one worker run. The duplicate is acknowledged without entering flow code **once the store shows the lease being renewed or taken over** (proof of a live holder); a lease that never changes belongs to a dead owner, so the delivery waits for its *persisted* expiry — even when this deployment configures a shorter `ExecutionLeaseDuration` — and resumes from the last checkpoint. See [lease contention](durable-flow-state-stores.md#lease-contention-and-deployments-that-change-the-lease-duration) |
| The broker redelivers the job whose handler is **still running** | A broker in-flight ceiling lapsed under the handler (Pub/Sub `MaxTotalAckExtension`, RabbitMQ `consumer_timeout`, the SQS 12-hour cap, a Kafka rebalance), so the contending delivery *is* the holder's own job — the last copy of the wake-up. The lease records the job driving it (`WorkerJobEnvelope.JobId`), so such a delivery is never acknowledged as a duplicate, also not while the run is `Suspended`: a transport that can delay re-publishes it as the same job just past the holder's lease; otherwise it is handed back with `DurableFlowLeaseContendedException` (`IsHeldByOwnJob`), which Kafka and RabbitMQ retry without counting a failed attempt. Counted on `asyncresponse.flow.own_job_redeliveries`, and logged as a warning where it is handed back — shorten the park (`DurableFlowOptions.MaxInProcessParkDuration`) or raise the ceiling |
| The process **dies mid-`StartAsync`** | Publishing the start job is the start's commit point, and the job carries the initial ledger: `IDurableFlowExecutor.CreateAndExecuteAsync` creates the run (insert-if-absent) before executing it. A crash **before** the publish leaves nothing behind; a crash **after** it leaves a job that creates and runs the flow — never a `Running` ledger that nothing will execute. The starter also writes the ledger after publishing; if that write fails transiently, `GetStateAsync` may return null until the worker creates it, and `StartAsync` still returns the id. Past the publish only a start the job would not run either throws: a `DurableFlowIdConflictException` found by that create, or a `FlowStateTooLargeException`/`ArgumentException` a store's preflight missed. A caller-chosen id already bound to different work is refused with `DurableFlowIdConflictException` before anything is published, whenever the existing ledger can be read |
| `StartAsync`'s **publish fails** | After its retry ladder (or at once, [inside a transaction](#starting-a-flow-inside-a-transaction)), `StartAsync` throws **`DurableFlowNotDispatchedException`** and **nothing was persisted**. Its `FlowId` is the id the start would have used (including a generated one): if the publish did land, retrying with that id dedupes against the run it created, whereas a fresh generated id would start a second run — supply deterministic ids wherever the caller may retry. The caller's own token firing during the publish ends the ladder with an `OperationCanceledException` that also carries the id (message and `Exception.Data["FlowId"]`). A start job over the ingress envelope budget throws `WorkerJobTooLargeException` unretried. On Kafka, a job that cannot fit `message.max.bytes` minus the dead-letter burial headers surfaces as `DurableFlowNotDispatchedException` — do not retry it; raise the producer's `message.max.bytes` (see [Kafka](transport-semantics.md#kafka)) |
| A child flow is running | The parent run is parked as `Running`; the child's terminal state re-enqueues the parent, which reloads the child and continues |
| A **child run dead-letters** (a retriable failure exhausts the transport's delivery attempts) | The child stays `Running` and the parent stays suspended — **the child's DLQ entry is the alarm**. Call `ResumeAsync(childFlowId)`, or `ResumeAsync(parentFlowId)`, which re-enqueues the child, or [put the entry back](dead-letters.md). The parent resumes once the child reaches a terminal state |
| You want a dead-lettered run to **wait for you** | A `Running` run can be resurrected at any time by a late response or recovery — by design. To take manual control, [set it aside](#setting-a-run-aside) with `SuspendAsync(flowId)` |
| The **child's ledger expired** while the parent was suspended | The parent step fails terminally with `DurableFlowFailedException` (`"has no state (expired or deleted)"`) instead of re-running the child's side effects — the child's outcome is unknowable. Size `StateExpiry` beyond the longest child idle time; the TTL refreshes on every checkpoint |
| The **parent's ledger expired** while suspended | Every wait of a descendant (a timer sleep or an awaited step, however short) stamps a **retention floor** (`FlowState.RetainUntilUtc`: the end of the wait plus `StateExpiry`) on the run and every `Running` ancestor up to the root — on an ancestor a tenth of `StateExpiry` further out, so the next waits of the same child do not rewrite its ledger again — and every later write of a non-terminal run keeps its TTL at or above that floor. The extension is **part of the park**: if an ancestor cannot be written (a store outage, or losing every revision race against it), the park fails with nothing published and the redelivery retries it. The walk reads ancestors through `LoadCurrentAsync` before stopping at one that is not `Running` or already covered, detects cycles, and fails the run terminally (`DurableFlowFailedException`) on a cycle or past 256 levels. Only waits propagate: a child that runs nothing but local steps does not extend its parent, so size `StateExpiry` above the longest stretch of local steps a child runs without a wait. An expired run cannot be resumed: the executor logs a warning and no-ops |
| A step keeps failing | The exception propagates; the worker transport redelivers the run with bounded attempts, then **dead-letters it — that's your "run is stuck" alarm** |
| The flow decides it's hopeless | Throw `DurableFlowFailedException`: the run is marked `Failed` terminally, with no redelivery |
| The **parent fails (or is failed) while a child still runs** | The child is deliberately independent: it runs to completion (its side effects happen) and its notification to the terminal parent is a no-op — there is no cascade-cancel. To stop it, [set it aside](#setting-a-run-aside) (`SuspendAsync`) or fail it (`IDurableFlowExecutor.FailAsync`) |

Two exception semantics, deliberately: **any ordinary exception is retriable** (transport
redelivery will re-run the flow), **`DurableFlowFailedException` is terminal**. Domain failures
you detect in a response (`migration.Status == Failed`) are yours to classify — throw the
terminal exception, throw a retriable one, or run compensating steps first.

### Setting a run aside

`await flows.SuspendAsync(flowId)` stops a run without ending it, and `await flows.ResumeAsync(flowId)` lets it go on
from its last checkpoint. `SuspendAsync` answers whether the run is suspended now: `false` means that there is no such
run, or that it has ended. While a run is suspended:

- wake-ups are ignored, and a parent that awaits it keeps waiting;
- the answer to a step that waits is checkpointed *without waking the run*, which goes on from it after the resume.
  Progress messages keep the recovery registration armed;
- failure signals are ignored, so nothing ends the run behind your back. A refusal that the remote system sends meanwhile
  is such a signal: after the resume its step waits until its timeout, and then sends the request again.

The execution that is under way, if there is one, is not interrupted:

- one that **waits** for an answer gives up when it next looks at its ledger, one minute into the wait and later every
  15 minutes at most;
- one that is **at work** goes on until its next checkpoint, which is refused (logged as a lost execution lease). What it
  has done since its last one is done again after the resume, side effects included.

When `ResumeAsync` throws, call it again: the suspension may be lifted by then, and the run not woken. And do not put it off
for ever: the ledger of a suspended run expires like that of an idle one, `StateExpiry` after its last write (14 days by
default), or when the wait it was in would have needed it to.

**Do not edit the ledger row with SQL.** Its status is a number inside the JSON, and the revision stands there and in a
column of its own. A row changed in the one and not in the other either loses the edit at the next checkpoint of the run, or
cannot be read any more: the run can then neither go on nor be ended.

## Editing a flow

- **Insert a step**: add a `StepAsync`/`AwaitStepAsync` call. In-flight runs execute it on their
  next resume — no state migration, because checkpoints are keyed by name, not position. If it awaits a **new
  payload type**, first deploy that type to every replica that reads the response queue. A response that has lost
  its waiter may reach any of them, and one without the type cannot tell what it means: it hands the message back
  to the transport, and the run waits until a replica with the type gets it.
- **Remove an awaited step**: keep its payload type until the runs that waited in it have ended. Their ledgers go on
  showing the step as waiting, so without the type a late response to it is
  [handed back](recovery.md#when-this-process-cannot-read-the-response) again and again, until it is dead-lettered. It
  does the run no harm, which goes on without it, but it is work for the response queue. Once the run has ended, such a
  response is acknowledged with a Warning.
- **Reorder steps**: move the calls. Order isn't persisted.
- **Run a subset / skip steps**: ordinary `if` statements around steps.
- **Hotfix an in-flight run**: deploy the fix, `ResumeAsync(flowId)` (or wait for redelivery) —
  runs continue into the *current* code. No replay history, no determinism constraints, no
  workflow-version patching.
- **Change a child flow's input**: a child step that has already **completed**, or whose recorded
  child has already **finished**, answers with that child's outcome whatever the current arguments
  say — as a completed `StepAsync` never re-reads its lambda and a completed `DelayAsync` never
  re-reads its delay. The mismatch is logged as a warning, so a deploy that edits the input cannot
  fail every parent already past that point. A mismatch against a child that is still **running** is
  terminal: it would be awaited under input it never received.
- **Reuse a step name**: don't. Checkpoints are keyed by name, so a second step under a name that
  already returned in the same execution would be handed the first one's result (the classic
  "step inside a loop ran iteration one and skipped the rest"). The engine rejects it with an
  `InvalidOperationException` naming the step; put the iteration key in the name
  (`$"send-{item.Id}"`). A step that *threw* is not recorded, so retrying it under its own name
  within one execution still works; steps its body had already completed answer from their checkpoints.
- **Let a step return something**: give it a new name. A run that passed the step while it returned
  nothing has no result stored for it, so asking that step for one (`StepAsync("create", …)` changed to
  `StepAsync<Guid>("create", …)`) throws an `InvalidOperationException` naming the step. It is
  retriable: the run continues once the flow is corrected.

## Compensation

The flow state tells you exactly which steps completed (`FlowState.Steps`), so compensation is
explicit and local: catch the failure in the flow, **store the decision to compensate**, run compensating
steps (guarded by their own names, awaited through `AwaitStepAsync` if remote), then throw
`DurableFlowFailedException` to close the run. You author the undo logic next to the steps it undoes; what
you don't get is an engine deriving the compensation sequence for you.

```csharp
// The decision, asked for first: every replay starts from the top, and a step that threw has
// left nothing behind.
var failure = flow.GetValue<string>("charge-failed");
if (failure is null)
{
    try
    {
        await flow.StepAsync("charge", () => _payments.ChargeAsync(order, token), token);
    }
    catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException)
        && !token.IsCancellationRequested)
    {
        failure = ex.Message;
        await flow.SetValueAsync("charge-failed", failure);   // stored before anything is undone
    }
}

if (failure is not null)
{
    await flow.AwaitChildFlowAsync<RefundFlow, Order>("refund", order);
    throw new DurableFlowFailedException($"Charge failed and was refunded: {failure}");
}

await flow.StepAsync("ship", () => _shipping.ShipAsync(order, token), token);
```

**Why the decision is stored.** A completed step answers every replay from its checkpoint; a step that
threw leaves nothing, and the next replay runs it again. A replay in the middle of the compensation is no
rare event: a child flow and a long timer always cause one, an awaited refund does at every deploy. The
charge that was refused a minute ago may succeed then, the `catch` is never entered, and the refunded order
ships. With the decision in the value bag, asked for before the `try`, every replay goes on with the refund.
(A step can also return its failure as data. That is memoized like any result, and a branch on it is taken
again by every replay.)

`token` is the token you pass along, `ApplicationStopping` for example; without one, leave that half of the
filter out. The filter matters in both of its parts.

**Do not compensate on an interruption.** A `catch (Exception)` around a step also catches this
*attempt* being interrupted rather than the work failing:

- the run **parking** — a durable timer or a child flow suspended it, and its wake-up is already
  published;
- the **host stopping** while the run waits in process, on a timer or for the response of an awaited
  step (which first gets a few seconds more for its answer). The wait is handed over like a hop (checkpoint, immediate wake-up, delivery acknowledged), so a
  long wait does not burn a delivery attempt per deploy; if that wake-up cannot be published, or an
  already-stopping host comes to a timer or takes up an earlier execution's wait, the delivery is handed
  back for redelivery instead. This holds even when the step's own token is `ApplicationStopping`;
- the **host stopping** while a call was given a token that the stop has cancelled with it
  (`ApplicationStopping` passed along). Every context call hands the delivery back then, and so does a step
  whose body ends because of that token.

All of them are raised as `DurableFlowInterruptedException`. The checkpoints are intact and the work is
about to be replayed; a hand-back is not a failed attempt (nothing is checkpointed over the ledger, no span
is marked as an error), though observers still get `OnRunAttemptFailedAsync`.

**Do not exclude every `OperationCanceledException`.** The interruption is one, but so is the most common
failure of a remote call: when `HttpClient.Timeout` runs out, `HttpClient` throws a `TaskCanceledException`.
That is a failure of the step, to be compensated or to be passed over like any other. A cancellation that
you have asked for yourself is told apart by your token, which is the second half of the filter.

The same goes for this attempt **losing the run**: its execution lease lapsed while flow code was at work
(a store outage, a GC or VM pause longer than the lease) or another worker took it over, or a checkpoint was refused
because someone else wrote the ledger first (a lost-subscriber recovery, a failure signal, an
operator suspending the run). That is raised as `DurableFlowLeaseLostException`. Compensating
on it runs the refund on a deposed worker, outside any step and fenced by nothing, while the
takeover replays the charge (idempotently, returning the existing charge) and carries on as paid.
A lost lease is sticky like an interruption — every later context call throws it again, so a
swallowed one cannot checkpoint anything — and the executor never fails the run over it.

**Compensate through the context, as above.** Three kinds of exception pass the filter although no step
failed. The first two are the infrastructure's own (`NpgsqlException`, `SqlException`, a timeout, …):

- **a checkpoint the store could not write**, for as long as the lease lasted if the store was down. The step's
  body has run, and this attempt has given the run up all the same;
- **a failed call the engine made on its own account**: reading or creating a child's ledger, keeping a
  parent's ledger alive for the wait of its child, or registering a wait with the channel, whether the
  request is already out or has yet to be sent;
- **what an `IDurableFlowExecutionObserver` has thrown**: telemetry of your own that fails, or a crash that
  a test [injects](testing.md#crash-injection-at-checkpoints).

In each case the attempt is over and the redelivery replays the step. The next context call, here the one that
stores the decision, throws instead of doing its work: `DurableFlowLeaseLostException` after a lost
checkpoint and the same exception once more after the other two. So nothing is undone. A refund called
directly from the `catch` goes out, while the replay finds the charge made and carries on as paid. A flow
that throws `DurableFlowFailedException` over one of the last two is overruled with a warning,
and the attempt is retried. (Two failures of the engine's calls are the step's own: a child that has *failed*,
which reaches the `catch` as `DurableFlowFailedException`, and a wait the channel refuses for good, over a
timeout no timer can keep or a payload type without `OnRecovery()`.)

The interruption is sticky: flow code that swallows it gets it again from its next context call,
a body that returns after swallowing it is not marked completed, and converting it into another
exception (`DurableFlowFailedException` included) is logged as a warning and overruled. A failed call of the
engine's own and an observer's exception are sticky in the same way. (Where the stop has only refused a
report or a value, a body that goes on without it has done its work, and its step is completed.)

An awaited step that host stop interrupts keeps its lost-subscriber recovery registration, so a
response that lands in the downtime is recovered into the checkpoint, and the next execution
re-attaches to the same correlation id. A response the channel is handing over at that moment still
completes the step. Two setups are the exception, and the step then keeps waiting until the channel
shuts down: a custom channel without recovery callbacks, where nothing would catch such a response, and
the in-memory transport, whose wake-ups die with the process. An execution that **loses its lease**
while it waits (another worker has taken the run over, or someone has suspended it) stops
waiting, and keeps the registration for the same reason. It first reads the ledger once, for at most
30 seconds: nothing re-attaches to a run that has ended or is gone, so the registration goes with it.
The attempt can also turn out to be over inside the `until` predicate: when one of its calls to the context
is refused, when the token of the stopping host cancels one, when an observer throws over one, or when it
calls something that waits. The wait ends then, with its registration kept, and that message counts as
progress. So report progress for progress messages only, and pass no host token there: an answer the
predicate fails on this way is consumed, and the step waits until its deadline. Cancelling the step's own
`CancellationToken` ends the wait and removes the registration, unless the host is stopping: that decides,
whichever token it reached first.

## Cookbook: patterns from production flows

These are the shapes the API was distilled from — a production system running provisioning
pipelines of a dozen-plus steps across SQL jobs, orchestrators, and ticketing systems.

**Best-effort step (catch and continue).** A stage that should not sink the pipeline:

```csharp
// The failure, asked for first: a step that threw has left nothing behind, and every replay would
// send the request, and wait for its time-out, once more.
if (flow.GetValue<string>("lineage-failed") is null)
{
    try
    {
        await flow.AwaitStepAsync<DagRunResult>("run-lineage",
            trigger: cid => _dags.TriggerLineageAsync(cid, token),
            until: r => r.State is not DagRunState.Queued and not DagRunState.Running,
            timeout: TimeSpan.FromMinutes(30),
            cancellationToken: token);
    }
    catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException)
        && !token.IsCancellationRequested)
    {
        await flow.SetValueAsync("lineage-failed", ex.Message);
        await flow.ReportProgressAsync($"lineage failed ({ex.Message}); continuing");
    }
}
```

The filter matters (see [Compensation](#compensation)): without it this also swallows the run parking and
the host stopping (`DurableFlowInterruptedException`), turning a redeploy into "lineage failed", and a
takeover (`DurableFlowLeaseLostException`). One that excludes every cancellation instead sinks the run
whenever the HTTP call in the trigger times out. The step is recorded as faulted-not-completed and the flow
moves on. The failure is stored for the same reason as the decision to compensate: a replay runs a failed
step again, and each long timer, child flow and deploy behind this stage causes one. Leave the stored value
out only if the stage is worth another try each time. The fault also retires the step's correlation id: a
response or failure the remote side sends for it **after** the timeout — even one that reaches a registration
left behind by a crashed or redeployed worker — is ignored, so a late failure cannot fail the run that
already moved past the step, and a late success cannot rewrite the branch it took.

**Subset runs.** "Only create the ticket this time" is an input flag and an early return — no
pre-seeded state:

```csharp
await flow.StepAsync("create-ticket", () => _tickets.CreateAsync(input.TenantId));
if (input.TicketOnly)
    return;
```

**A different payload type per awaited step.** Each `AwaitStepAsync<T>` declares its own response
type — a SQL-job status here, an Airflow DAG result there — with its own `until` and its own
`OnRecovery()` semantics.

**Operator controls.** Expose your own endpoints over `IDurableFlows`: start with a
caller-supplied `flowId`, behind [a prefix of your own](#child-flows), for idempotent "run it" buttons, `GetStateAsync` for a
progress screen (status, per-step checkpoints, `LastMessage`), `SuspendAsync` as the "stop it" action and `ResumeAsync` as the
"kick it" one. The sample app ships most of this (`/durable-flow`, see [sample.md](sample.md)).

## Testing your flows

Use [`AsyncResponse.Testing`](testing.md): a `FlowTestHarness` that runs the complete engine
in-process on a virtual clock, observes every step through the executor's observer seam, and
scripts the remote side — with **zero instrumentation in the flow class under test**:

```csharp
await using var harness = await FlowTestHarness.StartAsync(options =>
{
    options.ConfigureServices = services =>                     // every dependency of the flow
    {
        services.AddSingleton<IWorkspaceService>(fakeWorkspaces);
        services.AddSingleton<IMigrationService>(fakeMigrations);
        services.AddSingleton<IImportService>(fakeImports);
        services.AddSingleton<INotifier>(fakeNotifier);
    };
    options.ConfigureAsyncResponse = b => b.WithDurableFlow<TenantProvisioningFlow, ProvisioningInput>();
});

var run = await harness.StartFlowAsync<TenantProvisioningFlow, ProvisioningInput>(new(7));

await run.WaitForAwaitingStepAsync("run-migration");            // durably parked, cid observed
await run.ReplyAsync(new MigrationResult { Status = MigrationStatus.Completed });

await run.WaitForAwaitingStepAsync("import-data");              // the next remote step parks too
await run.ReplyAsync(new ImportResult { State = ImportState.Completed });

await run.WaitForTimerStepAsync("settle");                      // a durable timer parks the run…
await harness.AdvanceAsync(TimeSpan.FromHours(6));              // …virtual time skips it

Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
Assert.Equal(1, run.StepExecutions("create-workspace"));        // exactly-once, asserted
```

Crash-resume is a first-class assertion: `harness.CrashBeforeStep("swap")` /
`CrashAfterStep("swap")` inject a one-shot `SimulatedCrashException` at the exact checkpoint
boundary, the transport redelivers (backoff on the virtual clock), and the run resumes — run a
`[Theory]` over every step for the crash-at-every-checkpoint matrix. Production-sized timeouts,
lost-subscriber recovery across `SimulateRestartAsync()`, timers, and cron schedules are all
deterministic; the guide is [Testing AsyncResponse applications](testing.md).

The library's own suites are the reference:
[`FlowTestHarnessShowcaseTests`](../tests/AsyncResponse.Tests/FlowTestHarnessShowcaseTests.cs)
(a production-shaped pipeline — scripted replies, progress-aware steps, a timer, a remote
failure, and the crash matrix),
[`DurableFlowTimerTests`](../tests/AsyncResponse.Tests/DurableFlowTimerTests.cs) (timer suspend /
in-process / remainder semantics),
[`DurableFlowScenarioTests`](../tests/AsyncResponse.Tests/DurableFlowScenarioTests.cs) (the same
pipeline hand-wired without the harness — also a guide to what the harness abstracts),
[`DurableChildFlowTests`](../tests/AsyncResponse.Tests/DurableChildFlowTests.cs), integration
tests running the same flow against **every durable channel** over real infrastructure, and a
stress-harness storm asserting exactly-once step execution across hundreds of concurrent flows.
For pure unit tests of flow logic, `IDurableFlowContext` is an interface you can fake outright.

## Observing runs

- `IDurableFlows.GetStateAsync(flowId)` → the full `FlowState` snapshot: status, per-step
  checkpoints, `LastMessage` progress, attempts, the value bag.
- `FlowState.Attempts` counts **executions** of the run — every time the executor picks it up,
  including resumes after a suspension or a re-enqueue — not only failures. A parent that suspends
  for three children will legitimately show four-plus attempts on a fully successful run.
  `FlowState.AttemptsWithoutProgress` is the number to watch for a run that is stuck: how many of the
  last executions in a row have led nowhere.
- Child flow relationships are visible in state: the parent step has `ChildFlowId`, and the child
  run has `ParentFlowId`/`ParentStepName`.
- `flow.SetValueAsync(key, value)` checkpoints arbitrary values immediately, public fields included, so a
  value tuple comes back whole; `flow.GetValue<T>(key)` reads the stored copy.
  `flow.ReportProgressAsync(...)` updates operator-facing progress. A report made within a second of the
  last ledger write is held back, to avoid rewriting the whole ledger for every tick: the next checkpoint
  stores the latest one (the end of a run has a message of its own), a local step stores it before its body
  starts, and a step waiting for its response stores it when it next looks at its ledger (one minute into
  the wait, then at gaps of up to 15 minutes). Set `ProgressPersistenceInterval = TimeSpan.Zero` in the
  selected `With*DurableFlows(...)` callback to write every report immediately.
- Executions emit an `asyncresponse.flow.execute` activity tagged with the flow id and type; the
  flow metrics are listed in [observability.md](observability.md#instruments).

## Storage: where flow state lives

Flow state is explicit and separate from channel recovery metadata; every registration chooses
exactly one store. A common production setup keeps the ledger beside the application's domain data:

```csharp
using Npgsql;

var connectionString = builder.Configuration.GetConnectionString("PostgreSQL")
    ?? throw new InvalidOperationException("ConnectionStrings:PostgreSQL is required.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

builder.Services.AddAsyncResponse()
    .WithPostgreSqlChannel(options => options.SchemaName = "public")
    .WithPostgreSqlTransport(options => options.SchemaName = "public")
    .WithPostgreSqlDurableFlows(options =>
    {
        options.SchemaName = "public";
        options.TableName = "asyncresponse_flow_state";
    });
```

The store matrix, a registration example per provider, client lifetimes, schema ownership, cleanup,
and the contract for an application-owned `IFlowStateStore` (`.WithDurableFlows<TStore>()`) are in
[durable-flow state stores](durable-flow-state-stores.md). The common flow options (`StateExpiry`,
`DefaultStepTimeout`, lease settings, budgets) are set in the same `With*DurableFlows(...)` callback —
see [configuration.md](configuration.md#common-durable-flow-options).

**`StateExpiry` is an idle TTL.** It defaults to 14 days and refreshes on every checkpoint, so it
bounds the gap between checkpoints, not total run duration. The default is double the 7-day default
step-timeout chain (`DefaultStepTimeout` → channel `DefaultTimeout` → `RecoveryStateExpiry`), so a
step that waits out the full default timeout still faults and checkpoints before its ledger can
expire. An awaited step is covered whatever its timeout: its ledger is kept for the whole wait plus
`StateExpiry`. A wait made through `IAsyncResponseBuilder` inside a `StepAsync` body is not, so
startup logs a warning when `StateExpiry` does not exceed the channel's effective default wait
timeout (`DefaultTimeout ?? RecoveryStateExpiry`).

Expired, identity-mismatched, and revision-mismatched ledgers never enter execution: an expired one
loads as absent; malformed JSON, an unsupported schema version, or a mismatched identity/revision
throws `FlowStateUnreadableException`, because reporting a present-but-unreadable row as absent
would let a rolling deployment acknowledge a live flow's only wake-up.

### Ledger size and cost

**Every checkpoint rewrites the *whole* ledger** — input, every completed step's result, values,
context — so a run of N steps with similar result sizes serializes about N²/2 step results over its
lifetime (100 steps of 1 KiB: ~6 MB written for a 115 KB final ledger; 400 steps: ~92 MB for
458 KB). Three limits keep that in check:

- **`DurableFlowOptions.MaxRetainedSteps`** (default **256** distinct steps per run — local,
  awaited, timer, and child steps alike). Adding step 257 fails the run terminally *before* that
  step's side effects or trigger; replays of existing checkpoints stay valid, including ledgers
  already past the limit. Raise it (or set `null`) only after measuring; never delete checkpoints
  to make room — that replays their side effects.
- **`DurableFlowOptions.LedgerSizeWarningBytes`** (default 512 KiB — 256 KiB on DynamoDB — `null` disables)
  logs a warning naming the flow when its size first crosses the threshold and again at each doubling. The
  size is what the store measured for the write: the UTF-8 bytes of the serialized ledger (on Cosmos DB of
  the document that carries it), the same bytes `MaxStateBytes` judges. For a custom store that does not
  measure, the characters of the ledger's strings are counted, which JSON's escapes can make far fewer than
  the bytes that are stored. The warning comes from whichever write first records the crossing — the first
  execution for an initial ledger already past it, the recovery write for a response checkpointed without
  the lease, the first failing attempt for a retried failure's message.
- **The store's `MaxStateBytes`** (an option of the provider packages only) is the hard cap: the DynamoDB,
  Cosmos DB, and MongoDB stores default it below the provider's item limit (350 000 bytes under DynamoDB's
  400 KB, 1 900 000 under Cosmos DB's 2 MB, 15 000 000 under MongoDB's 16 MB); the relational and EF Core
  stores leave it unset (`null`) unless you configure one. An oversized write fails with
  `FlowStateTooLargeException` (`FlowId`, `SerializedSizeBytes`, `MaxStateBytes`) instead of a raw provider
  error, also when the cap is switched off and the provider's own limit is what refuses it. A
  `LedgerSizeWarningBytes` at or above a store's `MaxStateBytes` could never fire before the cap refused a
  checkpoint: left at its default it is lowered to three quarters of the cap (and the DynamoDB store's
  default is 256 KiB, under its 350 KB cap), while a value you set there is refused when the store validates
  its options at startup. A failure is never refused for the size of its own text: an exception message
  longer than 8,192 characters is cut, with a marker, before it enters the ledger (`LastMessage`, a step's
  `Message`), and a ledger that has reached its cap records the failure with as much of the text as there is
  room for, or none; the logs keep all of it.

Measured with the production serializer, retaining about 1 KiB per step and serializing once after
each step — four times the steps cost about sixteen times the bytes:

| Retained steps | Cumulative bytes serialized | Mean bytes per checkpoint |
|---:|---:|---:|
| 64 | 2,286,541 | 35,727 |
| 128 | 9,066,755 | 70,834 |
| 256 (the default `MaxRetainedSteps`) | 36,118,147 | 141,087 |

These exclude the engine's own checkpoints (attempt counters, breadcrumbs) and the provider's
document envelope, so a real run pays somewhat more. To see what *your* workload pays, read the
`asyncresponse.flow_state.checkpoint.size` histogram ([observability](observability.md#instruments)):
every store records the size of each ledger it serializes for a write, so its sum is the cumulative
cost and its largest bucket the ledger size to budget against.

`IDurableFlows.StartAsync` also checks the initial ledger against the store before publishing (see
[initial-state preflight](durable-flow-state-stores.md#initial-state-preflight)), so an oversized
input fails the start with nothing persisted.

### Supported ledger budgets

The full-ledger checkpoint is deliberate: one document, one revision check, one lease fence,
readable on any store and byte-identical across providers. These are the budgets the library is
built and tested for — outside them the persistence cost arrives well before the size cap does:

| Budget | Supported | What happens past it |
|---|---|---|
| Ledger size | ≤ `LedgerSizeWarningBytes` (512 KiB by default; 256 KiB on DynamoDB, whose cap is 350 KB) | The warning fires at the threshold and each doubling. A checkpoint over `MaxStateBytes` is refused with `FlowStateTooLargeException`: the attempt fails and is retried under the transport's redelivery bound, then dead-lettered where the transport has a dead-letter destination (the run stays `Running`, and a step body whose checkpoint was refused runs again on each redelivery) — the dead-letter queue is the alarm. The response of an awaited step that does not fit ends the run as `Failed` at once. RabbitMQ classic queues requeue without limit by default and the in-memory transport drops the job after `MaxDeliveryAttempts`, so bound the attempts and configure a dead-letter destination wherever this alarm matters. |
| Retained steps per run | 256 by default (`MaxRetainedSteps`) | A new step fails before side effects. Raising the budget grows the cumulative cost with the square of the step count (~36 MB serialized for 256 steps of 1 KiB), so measure `asyncresponse.flow_state.checkpoint.size` first. |
| Size of one step result | a few KiB | One large result is paid again on every later checkpoint of the run. |
| Flow input | Must fit both the worker-envelope budget and the store's `MaxStateBytes`, including provider document overhead | Built-in stores reject oversized initial state with `FlowStateTooLargeException` before publication; oversized envelopes throw `WorkerJobTooLargeException`. Nothing is persisted. |

Two patterns keep a long-running or data-heavy flow inside them. **Store large results by
reference**: the step persists its payload where it belongs (blob storage, a table, a cache) and
returns only the key, so the ledger retains a few dozen bytes per step (the claim-check seam on
the [roadmap](roadmap.md) will do this transparently):

```csharp
// The step's checkpoint holds the key, not the report.
var reportKey = await flow.StepAsync("render-report", async () =>
{
    var report = await renderer.RenderAsync(input, ct);
    var key = $"reports/{flow.FlowId}/{Guid.NewGuid():N}";
    await blobs.UploadAsync(key, report, ct);
    return key;
});

// A later step re-reads it by key; a replay after a restart re-reads the same key.
await flow.StepAsync("publish", () => publisher.PublishAsync(blobs.OpenRead(reportKey), ct));
```

**Partition a long history into child flows**: a parent that fans out or loops for hundreds of
steps starts a [child flow](#child-flows) per batch and memoizes only each child's compact
snapshot, so every ledger stays bounded. This bounds the workload, not the format: checkpoint cost
inside each ledger is still quadratic. Incremental (append-only) checkpoint persistence is on the
[roadmap](roadmap.md). The curve is measured, not inferred: `LedgerGrowthBenchmarks` in
`benchmarks/AsyncResponse.Benchmarks` runs raw store writes for N = 50, 200, 400 results of 1 KiB,
in one ledger and in bounded 8-step ledgers (bypassing the step budget to expose the unbounded
baseline), and `LedgerBudgetTests` verifies the engine's 256-step boundary, replay at the limit,
and approximately linear total checkpoint bytes for a bounded child tree.

## Under the hood

You don't need any of this to use flows — it's here for the curious.

The API encodes the *checkpointed-flow pattern*, extracted from years of production use:

- Each run persists a **ledger** (`FlowState`): a checkpoint per step name plus the run's
  status — human-readable JSON you can query. (To stop a run, [set it aside](#setting-a-run-aside); do not edit the row.)
- `AwaitStepAsync` creates the response subscription **first**, then persists the correlation-id
  **breadcrumb**, then runs your trigger. That ordering is the whole trick: "breadcrumb exists"
  implies "someone is listening", so a crash on either side of the send re-attaches or safely
  restarts — never a lost run, never a double-send. A failure raised *after* the send but outside
  the wait (a throwing `IDurableFlowExecutionObserver.OnStepWaitingAsync`, a logger, a context call inside
  the predicate that the store or the engine refuses) fails the
  attempt but keeps the breadcrumb and the recovery registration, so an answer that lands in between
  is checkpointed, and the redelivery re-attaches (or faults at the persisted deadline) instead of
  sending the request again; only a genuine step failure restarts a step fresh.
- Every awaited step auto-registers the executor's payload-recovery and failure methods as
  lost-subscriber callbacks — the same machinery as [recovery.md](recovery.md), with its
  at-least-once, idempotency-required contract. The failure callback is correlation-scoped:
  `IDurableFlowExecutor.FailAsync(flowId, exception, correlationId)` fails the run only while a
  step is still pending on that correlation id, so a late error for a superseded id is ignored;
  the two-argument `FailAsync(flowId, exception)` is the unscoped operator form. A step that
  **faulted** on the id (it timed out, or its wait failed) is no longer pending on it — the
  breadcrumb stays in the ledger for diagnosis, but the step restarts fresh under a new id — so
  neither a late failure nor a late response for it is applied: the run is not failed, and the
  payload is not checkpointed into a step whose fault flow code may already have handled (a late
  response still wakes a `Running` run, as any stale one does). The in-memory
  channel registers them too (covering waiter loss within one process and the simulated restarts
  of [AsyncResponse.Testing](testing.md)); durable channels extend the contract across real
  restarts.
- Starting a flow **publishes first**, and the start job carries the initial ledger (flow and input
  type names, input JSON, captured ambient context), so
  [a crash in between loses nothing](#what-happens-when-things-die). Resumes, redeliveries, and operator kicks
  re-enqueue the lighter `ExecuteAsync(flowId)` job. The input therefore travels twice (job and ledger), so mind the
  transport's payload ceiling for large inputs (Azure Service Bus standard tier: 256 KB; SQS: 1 MiB
  or the queue's lower `MaximumMessageSize`; NATS: the server's `max_payload`, 1 MiB by default).
  `StartAsync` with a caller-supplied `flowId` is idempotent for the same flow type and
  semantically identical input; a conflicting reuse throws `DurableFlowIdConflictException` at the
  starter, and the executor drops an already-published job on the same test, so an existing run is
  never replaced. A **generated** id cannot survive a retried ambiguous publish (the retry mints a
  second run), so supply deterministic ids wherever the caller may retry.
- Built-in stores persist a monotonic `FlowState.Revision`. Every execution owns a renewable lease
  and every checkpoint requires both the expected revision and that lease, so a stale worker cannot
  overwrite state written by a newer execution. One deliberate exception: a response won as the lease
  lapses, or while the store refuses the checkpoint, is stored through the lease-less compare-and-swap
  recovery uses, and offered again until the store takes it, because the channel has already acked that
  payload and it exists nowhere else; the execution then stops as lease-lost and the redelivery
  replays from that checkpoint. So is what only this execution knows: that the remote system has refused, or that a
  request was never sent. That write
  applies only while the step is still pending on the **same** correlation id (and has not faulted
  on it) and the run is `Running` or `Suspended`; if a takeover already timed the step out,
  re-triggered it under a new id or failed the run, the stale response is discarded with a
  warning. Flow code sees a lost lease as `DurableFlowLeaseLostException` (see
  [Compensation](#compensation)).

## Honest comparison with a dedicated workflow engine

| Concern | AsyncResponse durable flows | Workflow engine (Temporal, Durable Task) |
|---|---|---|
| Flow definition | Plain C# in your service; steps edited like any code | Workflow code under replay rules: deterministic-only, versioned patches for changes |
| Position after a crash | A human-readable per-run state you can query | Event-sourced history, reconstructed by replay |
| Redeploy mid-step | Re-attach to the in-flight wait; late responses classified by domain outcome | Replay reconstructs position |
| Progress from remote steps | First-class (`until` sees every message; `ReportProgressAsync`) | Signals/queries — more ceremony |
| Hotfixing in-flight runs | Resume into current code; no determinism constraints | Version/patch workflows so old histories still replay |
| Compensation | Explicit: you write compensating steps; the state tells you what completed | Saga frameworks track and run compensations automatically |
| Durable timers, cron | First-class: `flow.DelayAsync` sleeps (a suspended run holds no worker or memory) and replica-safe `WithScheduledFlow` cron — see [timers-and-scheduling.md](timers-and-scheduling.md) | First-class durable timers |
| Human tasks | Model as an awaited step (the approval UI publishes the response); no dedicated task-queue/assignment primitives | First-class human-task activities in some engines |
| Time-skipping tests | First-class: `AsyncResponse.Testing` virtual clock, scripted replies, crash injection — see [testing.md](testing.md) | Temporal's time-skipping test server; varies by engine |
| Extra infrastructure | None new — the flow ledger lives in a database/store you already run | An engine cluster/service to operate and upgrade |

Reach for an engine when you need engine-*owned* semantics: automatically derived compensation
graphs, human-task assignment and escalation, or replayable audit histories. For
request/response orchestration — even at dozens of steps, sleeps included — durable flows are
smaller, transparent, and hotfix-friendly.
