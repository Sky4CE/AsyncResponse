# Lost-subscriber recovery

[← Back to README](../README.md)

Every wait records *recovery state* for cleanup and watchdog visibility; durable channels (Redis,
NATS, PostgreSQL, SQL Server, MongoDB) persist it beyond the process. When a response arrives after
the waiter died (e.g. a redeploy), it is **classified by its domain outcome** and routed: resume the
flow, fail it — never resume a failure — or, for a non-terminal checkpoint, keep the registration
armed for the terminal response.

Two independent decisions govern a response:

- **`Until` (live)** — an *active* waiter's predicate decides whether this message completes the
  wait. A failed payload is a valid response here.
- **`OnRecovery()` (recovery)** — the payload decides what a late response does to the flow when
  *nobody is listening*: `Resume`, `Fail`, or `KeepWaiting`.

Why they stay separate: [two axes](#why-recovery-routing-and-until-stay-separate).

Inject `IRecoverableAsyncResponseBuilder` to reach the `OnLostSubscriber*` methods (on the builders
its `For<T>()` returns). Every bundled channel registers it, `.WithInMemoryChannel()` included — but
in-memory recovery is process-local: it spans waiter loss within one process lifetime (and the
simulated restarts of [AsyncResponse.Testing](testing.md)), not a process exit. For recovery that
survives a redeploy use a durable channel (`.WithRedisChannel()`, `.WithNatsChannel()`,
`.WithPostgreSqlChannel(...)`, `.WithSqlServerChannel(...)`, `.WithMongoDbChannel(...)`).

**On this page**

- [`OnRecovery()` — classifying recovered responses](#onrecovery--classifying-recovered-responses)
- [Non-terminal checkpoints: `KeepWaiting`](#non-terminal-checkpoints-keepwaiting)
- [Callbacks receive the materialized payload](#callbacks-receive-the-materialized-payload)
- [Registering recovery callbacks](#registering-recovery-callbacks)
- [Why recovery routing and `Until` stay separate](#why-recovery-routing-and-until-stay-separate)
- [The recovery watchdog + health check](#the-recovery-watchdog--health-check)
- [Recovery-state durability](#recovery-state-durability)
- [Wire/schema versioning](#wireschema-versioning)
- [Shared-correlation recovery](#shared-correlation-recovery)

## `OnRecovery()` — classifying recovered responses

Override `OnRecovery()` on **every payload type you use with lost-subscriber recovery
callbacks** — every channel, in-memory included, fails fast at waiter creation without it, so a
payload that passes in tests passes unchanged on Redis. That includes payloads that can never fail
(a success-only notification still needs `=> RecoveryAction.Resume`) and progress-only checkpoints
(`=> RecoveryAction.KeepWaiting`). It is consulted **only** on the recovery path, never for live
completion:

```csharp
public sealed class OrderResult : IAsyncResponsePayload
{
    public OrderStatus Status { get; set; }
    public string? Message { get; set; }

    // Recovery routing only: resume on the terminal success, keep the registration armed on a
    // progress checkpoint, fail otherwise.
    public RecoveryAction OnRecovery() => Status switch
    {
        OrderStatus.Completed => RecoveryAction.Resume,
        OrderStatus.Processing => RecoveryAction.KeepWaiting,
        _ => RecoveryAction.Fail,
    };
}
```

A payload whose response stream is strictly terminal (every message ends the operation) simply never
returns `KeepWaiting` — e.g. `public RecoveryAction OnRecovery() => Status == OrderStatus.Failed ?
RecoveryAction.Fail : RecoveryAction.Resume;`.

The interface default is `Fail`, so a response can never resume the happy path by omission.
`Resume` and `Fail` consume the registration; `KeepWaiting` invokes nothing and keeps it.

## Non-terminal checkpoints: `KeepWaiting`

Some remote systems report progress on the same correlation id before the terminal result — "still
running" heartbeats, staged sub-results. A live waiter simply lets its `Until` predicate observe and
skip them. On the lost-subscriber path the same message needs an explicit third route:
`RecoveryAction.KeepWaiting` invokes **no callback** and **retains the recovery registration**, so
the terminal response that follows still routes.

Both alternatives corrupt the flow:

- `Resume` on a checkpoint spawns one resumed worker *per checkpoint* and consumes the
  registration; the terminal response then has nothing to route against and is dropped, and the
  resumed workers re-attach to a correlation id nothing will answer, hanging to their step timeout.
- `Fail` fails a flow that is still running remotely, and equally consumes the registration out
  from under the real result.

A retained registration stays bounded by `RecoveryStateExpiry` and visible to the
[watchdog](#the-recovery-watchdog--health-check); the lost-subscriber metric and span report route
`keep_waiting` for these dispatches.

## Callbacks receive the materialized payload

A response that arrives through a broker ingress is raw JSON. The recovery path materializes it as
the payload type recorded in the registration *before* classifying it, and the chosen callback
receives **that materialized instance** — regardless of the callback parameter's declared type.
Declaring the parameter as `object`, `IAsyncResponsePayload`, a base class, or the concrete type all
work; guards like `payload is OrderResult` behave identically to the live path.

So one `object`-typed callback can serve several payload types. The payload type does not have to be
loaded yet: a process that has just restarted loads the assemblies the application references the
first time a recorded name is not found, and then looks again. If the type still cannot be resolved
(renamed or removed across a deploy, or defined in an assembly the application does not reference)
or the payload does not materialize as it, the response goes to the failure callback with the raw
payload attached, as an `AsyncResponseDomainFailureException` whose message says it could not be
classified. An unresolvable name is also logged at error level and counted on
`asyncresponse.type_resolution.unresolved` (see [security.md](security.md#type-resolution-for-plugins--assemblyloadcontext)).
Where the fault may be this process's and not the response's, no callback is run: see
[below](#when-this-process-cannot-read-the-response).

## Registering recovery callbacks

Register what should happen if the response arrives after your process died. Callbacks are
serializable method descriptors (persisted in the store, invoked through DI by the process that
receives the late response — which may be a *different deployment*):

```csharp
public sealed class OrderController(
    IRecoverableAsyncResponseBuilder _asyncResponse,
    IRemoteSystem _remoteSystem)
{
    public async Task<OrderResult> SubmitAsync(string orderId)
    {
        return await _asyncResponse
            .For<OrderResult>()
            .Until(r => r.Status != OrderStatus.Processing)
            .OnLostSubscriberResume<IOrderFlow>(flow =>
                flow.ResumeAsync(orderId, Placeholder.Payload<OrderResult>(), Placeholder.CorrelationId()))
            .OnLostSubscriberFailure<IOrderFlow>(flow =>
                flow.FailAsync(Placeholder.Exception(), Placeholder.CorrelationId()))
            .WaitAsync(context => _remoteSystem.SubmitAsync(orderId, context.CorrelationId));
    }
}
```

`Placeholder.Payload<T>()`, `Placeholder.Exception()`, and `Placeholder.CorrelationId()` are
compile-time markers substituted with the real values when the callback fires. Literal arguments
(`orderId`) are captured by value.

The failure callback receives an `AsyncResponseDomainFailureException` for domain failures (carrying
the payload JSON, outcome, and correlation id) and the original exception for technical ones —
pattern-match to tell them apart. A technical failure has no payload, so `Placeholder.Payload<T>()` passes
`null` then, or the default value where `T` is a struct. A response that cannot be read as the registered payload type takes
the same path, even if the remote operation succeeded: the message says so, and `InnerException` is
what reading it threw. That never quotes the body. For broken JSON it names the position, and for a value
that the type's own constructor, setter or converter refused it names the types involved.

```csharp
public sealed class OrderFlow(ILogger<OrderFlow> _logger, IOrderStore _orders) : IOrderFlow
{
    public Task FailAsync(Exception ex, string correlationId)
    {
        if (ex is AsyncResponseDomainFailureException domain)
            _logger.LogError("Order flow {CorrelationId} failed remotely: {Payload}", correlationId, domain.PayloadJson);

        return _orders.MarkFailedRetriableAsync(correlationId, ex.Message);
    }
}
```

> The domain payload JSON is carried on `AsyncResponseDomainFailureException.PayloadJson`, **not** in
> the exception `Message`, so the payload (which may contain PII) does not leak into generic
> exception logs. Log `PayloadJson` deliberately, where you mean to.

> ⚠️ **Naming contract:** callback targets are persisted as interface/method *name strings* and live
> in the store for up to `RecoveryStateExpiry`. Renaming a registered callback method is a breaking
> change for in-flight recovery state — deploy renames with care (keep a forwarding method for one
> expiry window).

> ⚠️ **Binding contract:** the persisted descriptor is *name + parameter count*, so the target
> must be the only public method on the interface (base interfaces included) with that name and
> arity — an overload set such as `Run(int)` / `Run(string)` cannot be told apart on the wire.
> The expression overloads (`OnLostSubscriberResume<T>(...)`, `EnqueueWorkerAsync<T>(...)`)
> validate this **at registration**, in your stack, and throw for an ambiguous, by-ref, or
> open-generic target; the same check runs at dispatch, so the two never disagree. Targets must
> return `Task`, `ValueTask`, or `void` **synchronously** (the value of a synchronous method is
> ignored). A return that is the work itself is refused by the same two checks: an async sequence
> (`IAsyncEnumerable<T>` or a type that is one), whose body would only run if somebody enumerated it,
> and any awaitable that is neither a `Task` nor a `ValueTask`. So is an implementation that leaves
> its work behind: an `async void` one (its body would still be running when the job is acknowledged
> and its DI scope disposed, and any later exception would escape to the thread pool) and an iterator
> (`yield return`). That applies to the *implementation* the interface resolves to, so it is checked
> on the first dispatch, before the method is invoked, and cached per implementation type.

> ⚠️ **Arguments travel as JSON:** a value tuple, or a type that holds one, is refused when the callback or
> the job is built, because JSON does not store its items and the target would get default values. Pass a
> record with named properties. A tuple behind an `object` member is not noticed.

### Make resume callbacks re-entrant

A resume may re-trigger a flow whose step is still running remotely, so resume should *re-attach*
(subscribe to the same correlation id) rather than re-execute side effects; persist enough state to
tell the difference. **Register both callbacks** for any flow that must survive redeploys: a failed
payload with no failure callback is logged and dropped (never resumed) — still a stuck flow. A
resumable payload for a registration with only a failure callback takes the failure route rather
than being discarded. A callback may wait for the next response itself, but for a long wait it had better
[start something that does](#a-callback-that-waits).

Recovery callbacks are **at-least-once**. Two publishers racing on one orphaned correlation id can
each load the registration before either deletes it, and a crash between "callback invoked" and
"registration deleted" re-invokes the callback on the next publish. A callback that fails is called
again as well (see [below](#when-the-failure-callback-cannot-be-invoked)). On Redis and NATS a fan-out's
consumed registrations are removed together after every registration has been dispatched (see
[shared-correlation recovery](#shared-correlation-recovery)), so a crash, a concurrent redelivery,
or a racing publisher mid-fan-out can re-invoke every callback that fan-out already ran. There is
deliberately no distributed claim step in front of the callback: resume must be re-attach-safe
anyway. Treat both callbacks as idempotent — key side effects on the correlation id, not on the
invocation.

Callbacks for different correlation ids run side by side, up to `ResponseSubscriber.MaxConcurrency` (16)
of them in one process. If yours share something that cannot stand that, set it to 1: then only the waits of
callbacks overlap. Kafka runs one per partition instead, and Google Pub/Sub as many as
`MaxOutstandingMessages` allows.

The callback of a wait that has just ended is not called. Once a channel has found that nobody is live,
it reads the registrations a second time and calls the callbacks of those that are still there. If a new
wait has replaced one of them, as a re-attached flow step does, the response is published to that wait
instead. (The database channels need no second look: there a response goes either to a waiter or to
recovery.)

A wait that ends while its channel's store is away cannot delete its registration. Its process repeats the
delete, after a second at first and every 10 seconds in the end, until the registration is gone or has
expired, and tries once more when the host stops. Until then a late response can still run the callback of
the wait that is over. So can one for a wait whose process dies before the store is back, or for the
oldest ones when more than 10,000 waits end in one outage (a warning says so): their registrations stay
until they expire.

A callback is done when its method has returned. If a service of its DI scope then throws while it is
disposed, that is logged at Error and changes nothing: the registration is consumed and the callback
is not repeated.

A callback that publishes to the correlation id it was called for reaches whoever waits for that id by
then. If nobody does, the publish is dropped with a Warning: a callback is not called for what it
publishes itself. The database channels, which otherwise keep a response for a wait that is registered,
do not keep this one: the only registration is the callback's own, and the callback may wait for that id
next.

### A callback that waits

A callback runs inside the delivery of the response that it was called for. It can wait for another response
there (`WaitAsync` of the builder), with the same correlation id or a new one. Meanwhile the delivery gives its
place in the subscriber to the next response, which may be the one it waits for, and it gets a place again before
the callback's code goes on. Responses to the id it was called for stay behind it, unless it waits for that very id.

The delivery stays open for the whole wait, though, and when the process dies the callback runs again from its
beginning, request included. If the wait times out, the callback has failed and is repeated as
[below](#when-the-failure-callback-cannot-be-invoked). So for a wait of more than a few seconds, enqueue a worker
job or start a durable flow in the callback, and let that one wait.

- `ResponseSubscriber.MaxWaitingJobs` (default 256) says how many callbacks may wait at once without slowing the
  others down.
- On RabbitMQ a callback has to end within the broker's `consumer_timeout`. Past that the broker takes back
  everything that the subscriber holds, and hands it out again.
- Google Pub/Sub sends a subscriber nothing more once `ResponseSubscriber.MaxOutstandingMessages` (default 1,000)
  callbacks wait. And past `MaxTotalAckExtension` (60 minutes) it delivers the response again, and another replica
  handles it although its callback still waits here.
- On SQS the visibility of a response is renewed until it is settled, for the 12 hours at most that SQS allows. If the
  queue itself has a visibility timeout of less than 20 seconds, set `ResponseSubscriber.VisibilityTimeout` to that value. A
  FIFO queue holds back the next message of a group until the first is settled, so no callback can wait for its own id
  there. Nor can it on a Pub/Sub subscription with message ordering, when both responses have the same ordering key.
- A broker that has lost sight of a process delivers the response again while its callback still waits, after a lost
  connection, say. The replica that has it in hand leaves it alone. Another one publishes it once more, and then it is the
  next answer to a callback that waits for the id it was called for. Where that can do harm, tell the two apart with
  `Until`.
- Some have no place to give away, and whatever called the callback waits along: a Kafka partition, a worker job or
  a web request that publishes the response, a background worker under early ACK. A Warning says so, once for each
  callback. On Kafka that rules out a wait for the callback's own id: the next response to it stands behind the first one
  in the partition.

### A wait that ends during a delivery

A wait can end, by its timeout, a cancellation or its disposal, while a response is being handed to it, its
`Until` predicate for example is still at work. The end then waits for that delivery, for up to
`DisposalDrainTimeout` (30 seconds). A delivery that finishes in time counts, and the waiter has its
response. Else the wait ends with `AsyncResponseIndeterminateDeliveryException`: never with a cancellation
or a `TimeoutException`, because both would invite the caller to wait again for an answer that may be gone.
A durable flow sends the request again.

- On the in-memory channel the predicate runs in the publisher's flow. There `SetResponse` returns once the
  wait is done with the response, and at the latest when the wait has ended.
- On NATS the end of the subscription and the deletion of the registration get as much time once more. So
  during an outage a wait can take twice that long to end. The registration that stays behind is deleted
  when NATS is back.

### When the failure callback cannot be invoked

On both failure routes (a response that declined to resume, and `SetException`), the dispatcher
makes up to four in-process attempts at the failure callback for transient faults, with jittered
backoff of up to 250 ms, 500 ms, then 1 s. If every attempt fails, the publish throws
`RecoveryCallbackFailedException` (correlation id + attempt count): the registration stays armed,
the broker ingress passes the exception through untouched (no further retry, no `SetException`
escalation that would call the same failing callback again), and the **transport redelivers the
message** under its own `MaxDeliveryAttempts`/dead-letter policy. A terminal signal is never
acknowledged while the flow stays stuck; it waits in the broker until the dependency recovers, or among the
[dead letters](dead-letters.md) until an operator puts it back. On RabbitMQ's default
`MaxDeliveryAttempts = 0` that means unlimited requeue, `RedeliveryDelay` apart (on a quorum queue of
RabbitMQ 4.0-4.2 only 20 times) — configure a cap and a `DeadLetterExchange`
as you would for worker jobs. A direct caller of `SetResponse`/`SetException` (an HTTP callback
endpoint) sees the same exception and should answer the remote system with a retriable status.

A **resume** callback is called once per publish. If it fails, the publish throws the same exception
with an attempt count of 1, and the broker ingress repeats the publish up to three times, with the same
pauses, before it hands the message back to the transport. Without those pauses a broker that
redelivers at once would spend all the message's attempts within milliseconds. The registrations that
were served are gone by then, so a repetition reaches only the ones that failed, or a waiter that is
back. A direct caller has to repeat the publish itself.

Many jobs answer every exception with `SetException`, that of their own `SetResponse` included. When that
one says that the response could not be delivered, the job has not failed, and `SetException` publishes
nothing: it throws the exception again, so that the job is repeated. This goes for
`RecoveryStateUnconfirmedException`, `RecoveryStateUnreadableException` and
`RecoveryCallbackFailedException` about the same correlation id, and for a channel that was out of reach,
also inside another exception. To end the wait with a failure all the same, pass an exception of your own
that does not contain them. So a resume callback whose code fails every time makes such a job run again
until its delivery attempts are used up, and the failure callback is not called. Where nothing limits the
attempts, that goes on until the registration expires: on RabbitMQ by default (set
`WorkerSubscriber.MaxDeliveryAttempts`), on an SQS queue without a redrive policy, and on a Pub/Sub
subscription without a dead-letter policy.

**Deterministic faults** are logged and acknowledged, because redelivery cannot fix them: an
unauthorized or unresolvable target, a malformed persisted descriptor (null parameter list, null
entry, null or blank name), a method that no longer binds, or a persisted argument that no longer
converts to its parameter type (e.g. a payload that could not be materialized as the registered
type). All of them are found before the callback's method is entered. What its own code throws is never one of
them, whatever its type: a native library that is missing here may be there on another replica. The kept registration is what the watchdog surfaces. A deterministic *resume* fault is
settled on that registration alone: its own failure callback runs at once (no retry ladder) and
receives the fault and the materialized payload, and a successful invocation consumes the
registration. Other registrations of the same correlation id are untouched — a sibling whose
payload classified as `KeepWaiting` stays armed. With no failure callback the fault is logged at
Error and the registration kept.

### When the stored registrations cannot be read

If any live registration for the correlation id cannot be interpreted by this build — malformed, an
incomplete identity, a newer schema version, or (on Redis and NATS) expiry metadata that is missing
or inconsistent — the store throws `RecoveryStateUnreadableException` instead of reporting "no
registration", and **no registration is dispatched, the readable ones included**. Dispatching the readable subset would consume them and let
the transport acknowledge the response, leaving the unreadable one armed with no payload left to
deliver. Refusing up front also means nothing runs twice: the redelivery that reaches a build able
to read every registration (the newer one a rolling upgrade is bringing up) settles them all at once.

- On the database channels and NATS, a registration carrying *another* correlation id (a legacy
  case-insensitive collation's match) is readable but belongs elsewhere, so it counts as absent. Redis
  keys are exact, so there such an entry is corrupt and counts as unreadable.
- On Redis and NATS a registration's expiry is part of its structure, checked before anything is
  filtered as expired. A Redis entry without its stamp, a NATS envelope without its shared stamp or
  its registration list, a NATS per-registration expiry list whose length does not match the
  registrations, and a NATS shared stamp earlier than one of the registrations' own are refused as
  unreadable. Taken for long expired they would mean "no registration", although the registrations in them
  are still in force. The watchdog scan counts such a record as unreadable (health goes
  `Degraded`), a save onto it throws, a delete leaves it, and nothing rewrites or deletes it as
  expired; the key's own TTL (Redis) or the bucket's `MaxAge` (NATS) still removes it in the end. The shapes of
  older builds (a Redis bare array, a NATS envelope without per-registration expiries) can be read, and a
  well-formed record whose stamps have lapsed is absent.
- A lookup the store cannot confirm — the MongoDB channel's majority barrier failed (see
  [recovery-state durability](#recovery-state-durability)) — throws
  `RecoveryStateUnconfirmedException` and is handled the same way: nothing dispatched, the
  ingress's ladder, then redelivery without `SetException` escalation.
- So is a response channel that stays out of reach for the whole ladder: a lost connection, a client
  timeout, a database that is failing over. The failure would travel through that same channel, and
  one that got through just as it came back would fail the waiter of a response that had never been
  delivered.
- A refused lookup still yields to a live waiter that subscribed in the snapshot race: the response
  is handed back for live delivery rather than failed.
- The broker ingress propagates the exception without `SetException` escalation (that dispatch would
  read the same rows and fail identically), so the transport redelivers or dead-letters the message.
  It still runs the ingress retry ladder first (4 attempts, about 1.75 s), which paces each
  redelivery. An uncapped broker (RabbitMQ's default `MaxDeliveryAttempts = 0`, except on a quorum queue
  of RabbitMQ 4.0-4.2, which has a limit of its own) keeps redelivering, `RedeliveryDelay` apart, until a
  build that can read the registrations consumes it or an operator removes them;
  a capped broker dead-letters it once its delivery count is spent.

### When this process cannot read the response

A response that cannot be read is not always broken. In two cases it may well be a success that another process
can read, so the publish throws `RecoveryStateUnreadableException` as above and runs no callback of that
registration:

- The payload type of a **durable flow's** step does not exist in this build. The next version awaits it, for
  example, or an earlier one did. The engine's failure callback would end the run for good. A callback of your own
  is called all the same, with the exception, and decides for itself.
- For any registration: the process **lacks something** that reading the payload needs. It is out of memory; an
  assembly is missing or has the wrong version, or a type or a member in it; or a static constructor has failed.
  A name that comes from the payload and stands for nothing is the payload's fault, and takes the failure route.

Before the message goes back, the ledger of a durable flow is asked. If the run has ended, or none of its steps waits for
that correlation id any more, nobody needs the response: a Warning says so, the message is acknowledged, and its
registration is removed. Otherwise the message goes back to the transport, and the registration stays. What helps is to
give every replica that takes responses the build or the assembly that it lacks: the next delivery then goes through, or a
replay from the [dead-letter queue](dead-letters.md), where the message keeps its payload.

- **Kafka and RabbitMQ** keep to the order of their queue, so there the response goes to the end of it, every five
  seconds at most, and the ones behind it wait no longer than that. After four minutes it is a dead letter. RabbitMQ has no
  limit and no dead-letter exchange by default: then it goes round until a replica can read it, nobody waits for it any
  more, or the registration expires.
- **The other transports** deliver it again like any message whose handler has failed, as often as their limit allows.
- An **HTTP endpoint** that publishes the response itself gets the exception, and should answer with a status that the
  remote system retries.

The complete multi-step recipe built on these rules — a persisted step ledger, re-attach via the
pending correlation id, subset runs, and compensation — is in [durable-flows.md](durable-flows.md).

## Why recovery routing and `Until` stay separate

| | `Until` (live) | `OnRecovery()` (recovery) |
|---|---|---|
| **When it runs** | A waiter is alive and receives the message | The message arrives with *no waiter alive* |
| **Question** | "Is the operation done?" | "What should this late result do to the flow?" |
| **Who answers** | The waiter's predicate, with the calling code's full context | The payload alone — the recovering process has only the persisted registration and the message |
| **Failed payload** | A valid response: persist details, retry, or throw a rich domain error | Routed to the failure callback, never resumed |
| **Progress message** | Observed and skipped | `KeepWaiting` — the recovery-side mirror of that skip |

They can't be merged: they answer different questions at different times with different information
available.

## The recovery watchdog + health check

The recovery watchdog is part of the engine: `AddAsyncResponse()` starts it by default for whichever
channel you registered (in-memory, Redis, NATS, PostgreSQL, SQL Server, or MongoDB). It
periodically scans persisted recovery state and warns about entries that are old and have no live
waiter — flows that are probably stuck. The log names the 20 oldest and says how many more there are. By
default it first scans 5 minutes after start, then every
6 hours, and flags entries older than 24 hours; tune it through `AsyncResponseOptions.Watchdog`
([configuration.md](configuration.md#engine-options-asyncresponseoptions)). A scan that fails is repeated
after a minute, then after 2, 4, 8 … minutes, up to the interval. When several hosts share
one store, set `Watchdog.Enabled = false` in all but one, or let identical replicas all run it: then each scans
and warns.

`AddAsyncResponseRecoveryCheck()` surfaces the cached findings on your health endpoint, with stats
and the offending correlation ids (the ten oldest; each id and payload type name is store-written
text, so it is reported bounded and with control characters escaped, as the watchdog logs it):

```csharp
builder.Services.AddHealthChecks()
    .AddAsyncResponseRecoveryCheck();              // map it with app.MapHealthChecks("/readyz")
```

The check reports at most **`Degraded`** — a stuck *business flow* must never pull a healthy
*process* out of rotation, so keep `Degraded → 200` on readiness endpoints (the ASP.NET Core
default). Alert on its warnings or the `Degraded` status; the watchdog also feeds the
`asyncresponse.recovery.*` gauges ([observability.md](observability.md#instruments)). When a scan
fails, they keep what the last successful one found, and `asyncresponse.recovery.scan_failed` is `1`.

Whether this host takes jobs and responses at all is the subject of a second check,
`AddAsyncResponseSubscriberCheck()` ([observability.md](observability.md#health-checks)).

> The description and the data of this check are for operators: they name correlation ids, payload types
> and the message of a failed scan's exception, which can name hosts and databases. On a route that
> others can reach, return the status alone, as ASP.NET Core does unless you set a `ResponseWriter`.

**Before the first scan completes**, the check reports one of three states:

- **idle** — this host deliberately does not scan (`Watchdog.Enabled = false`, or no
  `IRecoveryStateScanner` is available): `Healthy`, with `scanning: false` and a `reason`, since
  another host attests staleness. The scanner is whatever `IRecoveryStateStore` resolves, so a custom
  store or decorator that does not implement or forward `IRecoveryStateScanner` idles the watchdog.
- **armed** — the scan loop runs but is still inside its first-scan budget (`StartupDelay` + 2 ×
  `Interval`): `Healthy`, with `scanning: true` and `firstScanDueByUtc`.
- **overdue** — armed but past that budget with nothing published: `Degraded`, the same as a loop
  that stopped publishing (last scan older than 2 × `Interval` plus the interval jitter).

**Once scanning**, the check is `Degraded` when any of these hold:

- stale entries exist;
- the scan could not probe waiter liveness for some entries (a probe outage, or no
  `IActiveSubscriberProbe` registered) — their staleness is unknown and never flagged stale by
  itself, so the check refuses to attest a clean pass (`unprobeable`);
- the scan found registrations this build **cannot read** — malformed, an incomplete identity, or a
  newer schema version (expected briefly during a rolling upgrade). On Redis a key of another type under
  `{KeyPrefix}:recovery:` counts as one. A response for such a
  correlation id is refused and redelivered with its readable siblings undispatched (see
  [above](#when-the-stored-registrations-cannot-be-read)). The count is in the `unreadable` stat and
  gauge; the store logs one warning per scan, which quotes the first five, each with its key or
  correlation id wherever the record still yields one. Deploy a build that can read them, or remove
  them;
- the scan stopped at `Watchdog.MaxScanEntries` (100,000). It counts correlation ids, and each registration
  without one, and guards the memory of the scan, not a number of flows. The findings then cover only what
  was read: the report says `Truncated`, the gauge `asyncresponse.recovery.scan_truncated` is 1, and a
  warning is logged;
- the scan **failed**.

"Could not read part of the store" is a failure, not an empty result. That is a contract on
`IRecoveryStateScanner.ScanAsync`: a scanner that cannot inspect some of its storage must throw,
never complete with the reachable subset. Registrations it can find but not interpret are not
absence either: every built-in scanner (Redis, NATS, PostgreSQL, SQL Server, MongoDB) yields
everything it can read, then throws `RecoveryStateScanUnreadableException` with the count of
unexpired unreadable registrations; the watchdog keeps the readable results (one corrupt record
never hides the staleness of the rest) and reports the count. A custom scanner should follow the
same contract; any other caller of `ScanAsync` sees such a scan fail.

**Redis scan topology.** The scanner reads connected primaries only and fails the scan when **no
primary is connected**, or, in a **cluster**, when a slot owner is unreachable — expect
`Async-response watchdog scan failed: …` during a Redis outage. Outside a cluster one connected
primary is the whole keyspace, so a failed-over deployment that still lists its old primary as
disconnected scans normally, and a disconnected replica never matters. In a cluster every scan reads the
node table from a connected primary and uses that, not the client's possibly stale view of node roles.
The connection string needs nothing for that: StackExchange.Redis sends `CLUSTER NODES` only with
`allowAdmin=true`, so without it the channel runs the command in a one-line script (`EVAL`). If the
server refuses that as well, the channel uses the topology the client holds, as long as the nodes in it
own every slot. An ACL must allow `CLUSTER NODES`; the client needs it for its own routing. Then:

- an unreachable node the table lists as a **replica** or as **owning no slots** is ignored;
- every slot owner the table lists must be scanned — a promoted node still flagged "replica" by the
  client is scanned as the owner it is, and a slot owner with no connected server fails the scan;
- a failed-over cluster scans normally as soon as the old primary's slots have moved;
- an unreachable endpoint the table does not list (a DNS name the cluster does not announce) is
  excused only once every listed slot owner has been scanned;
- a table that cannot be read while a primary-flagged endpoint is unreachable fails the scan. With
  every primary reachable, the scan does without it.

**Scan throughput.** The Redis scan streams keys from `SCAN` and reads registration blobs in
pipelined batches of 128 (individual `GET`s, so a cluster routes each to its shard). The NATS scan
reads the bucket's key listing first (`Watchdog.MaxScanEntries` keys at most are in memory) and then the
entries in concurrent batches of 128; a read that fails fails the scan. `Watchdog.ProbeConcurrency` governs the liveness-probe phase that follows.

## Recovery-state durability

Recovery state lives in the durable channel's store and survives a redeploy:

- **Redis** — keys under `KeyPrefix`, one per correlation id holding its registrations. Each
  registration carries its own `RecoveryStateExpiry` (7 days default; the wait's timeout when that is longer) stamped at save time, and the
  key's TTL tracks the longest-remaining one, so a fresh registration can neither keep a dead sibling
  recoverable nor truncate a longer-lived one. The TTL is rounded **up** to whole milliseconds
  (Redis's expiry precision). The first registration of an id is one `SET … NX`, and the only one is
  removed by a short compare-and-delete script. An id that several waits share is updated
  optimistically (transaction-conditioned compare-and-set with retries), so concurrent registrations
  for one correlation id all survive, and each queued command's own result is checked: a save or delete
  Redis rejects fails rather than reporting success. A writer that loses the race pauses for a
  randomized, growing interval before it tries again (see
  [shared-correlation recovery](#shared-correlation-recovery)). Where the server runs no scripts, a
  transaction removes the only registration too. Each transaction holds the shared connection for a
  round trip.

  Set `maxmemory-policy noeviction` on this Redis. Every registration has a TTL, so when memory runs out
  the `volatile-*` policies delete registrations first, and `allkeys-*` may. A lost response then finds
  none and is dropped, as one nobody waits for. With `noeviction` the save fails instead, before the
  wait's trigger runs.

  **When a wait is handed over** (its host stops, it outlasts its message, or its flow has lost its lease) the subscription ends in
  two steps. The channel sends `UNSUBSCRIBE`, and goes on listening until Redis has answered. So a
  response published in that moment is either received by the wait, which it then still completes, or it
  reaches nobody, and its publisher turns to the registration.

  **Who counts as a waiter.** A response has lost its waiter when `PUBLISH` reaches nobody, or only
  clients that listen by pattern (`PSUBSCRIBE`), such as a GUI or a traffic bridge. The channel sends
  `PUBSUB NUMSUB` along with every publish to tell them apart, so tools may watch the channels that way.
  A client that subscribes to a response channel **by its name** does count as a waiter: keep other
  software from doing that, because the responses it hears are not recovered.

  While somebody listens by pattern, two cases are less certain. A publish made while the connection was
  down cannot be counted (StackExchange.Redis keeps the `PUBLISH` and sends it once it is back). It throws
  `RecoveryStateUnconfirmedException`, and the next delivery settles it; a live waiter can then get the
  response twice. And a response published in the very moment in which its waiter's host stops can pass for
  delivered. Its registration stays, and the watchdog reports it.

  **Waiter-liveness probing** asks every endpoint `PUBSUB NUMSUB` concurrently. A positive count
  anywhere is taken for a live waiter. That is wrong for a while when a host vanishes without closing
  its connections (power loss, a cut network): Redis counts its subscriptions until it gives the
  connections up, by default after 5 to 10 minutes (`tcp-keepalive 300`; a lower value shortens it). A
  response published in that time reaches nobody and is acknowledged all the same. Its registration
  stays, and the watchdog reports it once Redis has let go of the subscription. The database channels
  notice such a host within `SubscriberHeartbeatTimeout` (30 s). A process that ends or crashes closes
  its connections and is not affected.

  A positive count is wrong as well when a **pub/sub connection breaks with responses in it**. Redis
  counts a subscriber as soon as the message is in the output buffer of that client's connection. Past
  `client-output-buffer-limit pubsub` (32 MB, or 8 MB for a minute, by default) it closes the connection
  and drops the whole buffer. All waits of a process share this connection, so a few large responses at once
  are enough behind a slow link, and the small ones beside them, for other waits, are lost too. Those
  waits end with their timeout. The process that has lost the connection logs a warning with the number of its
  open waits, once a minute at most. Keep large results in a store of your own and send their key, or
  raise the limit.

  A zero is conclusive only once every endpoint that may hold the
  subscription, as far as this process knows, has answered: the primary-flagged ones, and each replica
  that this process has known as a primary (a node that is demoted in place keeps its subscriptions) or
  has seen a subscriber on. It does not wait for any other replica, although one can hold a waiter: a
  node demoted before this process started, or one the waiter moved to with no probe since.

  - Each of these endpoints must answer, except one this process saw disconnect **at least
    90 seconds** ago. The grace covers a failover whose waiters have not yet re-subscribed on the
    promoted node (StackExchange.Redis moves subscriptions once it learns the new topology — at the
    latest on its `ConfigCheckSeconds` check, 60 s by default); raise `ConfigCheckSeconds` and a
    waiter can take longer than the grace to follow. The clock starts when this process notices the
    outage: at the multiplexer's `ConnectionFailed` or, for a node that went silent without one, at
    the first lost-subscriber publish or watchdog scan that finds it disconnected. The grace keeps
    running when the new topology calls the node a replica or no longer lists it. An endpoint this
    process never saw connected gets no grace.
  - A primary that is back keeps a zero **unknown for 90 seconds** after the reconnect, even when the
    multiplexer replaced the connection without reporting a failure. The outage that dropped this
    process's connection (a restart, a patch, a failover behind one DNS name) dropped every client's,
    and each re-subscribes on its own reconnect schedule: StackExchange.Redis backs off up to 10 s
    between attempts by default, and a client whose connection died silently needs about 65 s to
    notice ([one setting](configuration.md#redis-pubsub-connection) shortens that). The process that reconnects
    first would otherwise publish into that gap, read `PUBLISH 0` and `NUMSUB 0`, and consume a live
    waiter's registration: the recovery callback ran and the waiter, back a moment later, timed out as
    well. A first connection that stands since its first attempt starts no grace. After more attempts Redis was
    out of reach when the process started, so the 90 seconds run as after any reconnect. They also begin with the
    channel itself when the multiplexer has been through an outage before that, because it does not say how
    long ago that was. A waiter-only blip (only the waiter's connection
    dropped) is invisible to the publisher and not covered.
  - A node that is back as a replica keeps the time of its outage instead. Until it has stayed up for
    90 seconds, or a probe has seen a subscriber on it again, it counts as a replica that holds no
    waiter, so one that keeps restarting does not hold the grace open.
  - Past the grace, outside a cluster one answering primary is the whole answer. In a cluster, with
    a primary-flagged endpoint disconnected, the node table is read (as for the
    [scan](#the-recovery-watchdog--health-check)) and disconnected
    endpoints are excused only when every slot owner it lists answered. Without the table, an
    endpoint still flagged as a replica is not treated as a possible owner.
  - While this process has a waiter for the id itself, a zero proves nothing at first. Pub/sub has a
    connection of its own, which Redis closes alone when its output buffer is full
    (`client-output-buffer-limit pubsub`); until the client has subscribed again, the count is zero and
    the waiter alive. If Redis still does not know it 90 seconds later, it counts as lost like any other: a
    client whose `SUBSCRIBE` is refused does not repeat it. It counts as lost at once when the application
    has ended the subscription itself, with `UnsubscribeAll` on the multiplexer it shares with the library.
  - Anything less is **unprobeable**, and a possibly live waiter's registration is not consumed on it.
    Where that passes by itself (one of the two graces above, or a waiter of this process that is on its way
    back) the publish waits, and asks again every second for up to **20 seconds**. A waiter that has
    subscribed meanwhile gets the response from the same publish. After that, and at once in every
    other case (a node that has been out of reach for longer, or does not answer), the publish throws
    `RecoveryStateUnconfirmedException` for its caller to retry. The caller's token and the stop of the
    host end the wait early.

  What the caller sees after an outage is a `SetResponse` or `SetException` without a waiter that takes up to
  20 seconds longer. A job that publishes its own response is not run again for that, unless the 20 seconds
  are not enough. Then five attempts of this length outlast the 90 seconds, so no transport's default has to
  be raised; with a lower `MaxDeliveryAttempts` (any limit counts as two on a classic RabbitMQ queue) the job can
  be dead-lettered. On Amazon SQS the visibility timeout of the worker queue has to cover the job and these 20
  seconds, unless renewal is on.

  The job keeps its place meanwhile, because its own code may be at work beside the publish. By default a worker
  subscriber has one place, so a few jobs whose caller has gone can hold up a replica's queue for most of the 90
  seconds. Raise `WorkerSubscriber.MaxConcurrency` where that matters and jobs may run beside each other.

  The ingress publishes a response up to four times per delivery, so each of these publishes waits for 5
  seconds at most. A delivery takes about 22 seconds then. The responses behind it do not wait for that: it gives
  its place among `ResponseSubscriber.MaxConcurrency` to the next one meanwhile (on Kafka it holds up its
  partition). If nobody can tell even then, the transport delivers the response again, and the
  ingress never answers it with a failure for the waiter. Kafka and RabbitMQ do not count these deliveries, for
  up to four minutes from the moment the channel is back
  ([Kafka](transport-semantics.md#kafka), [RabbitMQ](transport-semantics.md#rabbitmq)). All of this includes a
  response no waiter is registered for, such as a late duplicate.

  **A waiter on another node.** The waiter is not always on the node a publish goes to. With a primary
  and replicas, StackExchange.Redis moves its subscription to a connected replica when the primary's
  pub/sub connection is gone for longer than a reconnect takes. That keeps the waiter reachable
  through a failover, but when the old primary comes back instead, the subscription stays on the
  replica until the wait ends. In a cluster, it stays on a slot owner that is demoted in place (a
  planned `CLUSTER FAILOVER`). `PUBLISH` counts only the subscribers of the node it runs on, so an
  ordinary publish then reports nobody. The channel asks every node, finds the waiter, and publishes
  once more straight to the node that has it. Such a waiter receives every message twice, first
  through replication or the cluster bus and then directly: a terminal response completes it at the
  first copy, and an `Until` predicate sees each progress message twice. That includes a response the
  waiter's own process publishes: outside a cluster a replica hands a message to its own clients only, so
  it is published on the primary, where the other waiters of the id are.
- **NATS** — a JetStream key-value bucket (`RecoveryBucket`), with a per-entry expiry layered over the
  bucket's `MaxAge`. Updates are revision-conditioned (KV compare-and-set with retries, paced like Redis's),
  so concurrent registrations for one correlation id all survive. Registrations are keyed by correlation id
  only, not by `SubjectPrefix`, so deployments sharing one NATS system each need their own `RecoveryBucket`;
  a warning at the start names a `SubjectPrefix` of your own beside the default bucket. The bucket is
  created on first use only if it does not exist. An existing one is used as it is, and a warning says when
  its max age is shorter than `RecoveryStateExpiry` or its number of replicas is not
  `RecoveryBucketReplicas`. A bucket that disappears while the process runs (deleted, or lost with a
  server's storage) is created again by the next operation that needs it, with a warning, because the
  registrations it held are gone. Every read goes to the bucket stream's **leader** (JetStream's message-get
  API), not NATS.Net's Direct Get: the client creates KV buckets with Direct Get enabled, and on a
  replicated bucket any replica may answer one — including a follower that has not yet applied a
  registration the leader already acknowledged, whose "not found" would let the response be acknowledged
  with no callback run. A read that cannot reach the leader fails, and the delivery is retried. During a
  network partition the old leader may keep answering for about ten seconds after the other servers have
  elected a new one, so on a replicated bucket "no registration" counts only from a leader that still hears
  from a majority of the replicas; until one answers, the publish throws `RecoveryStateUnconfirmedException`
  and the response is redelivered. Each completed waiter leaves a KV delete marker, which the watchdog scan
  purges once it is 30 minutes old (bounded by the marker's own sequence, so it never removes a registration
  written after it). With the watchdog switched off the markers stay until the bucket's max age.

  **Nothing but the channel's waiters may listen on `{SubjectPrefix}.response.>`.** NATS answers "no
  responders" only when nobody at all is subscribed, so while anything else listens nobody can tell that a
  waiter is gone. Its response is then redelivered (`RecoveryStateUnconfirmedException`) instead of
  recovered. There are two kinds:

  - *A JetStream stream that captures these subjects*, such as an application's stream on `orders.>`
    next to `SubjectPrefix = "orders"`. A host asks for such streams when it starts, for at most
    5 seconds, and does not start while there is one: the `InvalidOperationException` names it. If the
    server cannot be asked, the host starts with a warning. A stream that appears later is noticed by
    its answers and reported once per process at Error. Waits go on working: its acknowledgement never
    counts as a waiter's.
  - *A wildcard subscription*, such as `nats sub ">"` or an audit service. It gives itself away on a subject
    that no waiter uses, where "no responders" does not come either. The channel asks there when the host
    starts, and warns, and again before it takes a silent waiter for a busy one, which takes up to 2
    seconds. It looks the same when this host's NATS user may not subscribe to its
    [inbox](configuration.md#nats-permissions), and the warning names both. Meanwhile the silence of a
    waiter that is only busy proves nothing either, so its response is redelivered as well: the waiter gets
    it up to four times with each delivery, 20 times with five deliveries. If it is still busy after the
    last one, the response also ends up as a dead letter, although the waiter has it. A job that publishes
    its own response is run again.

  A subscriber on one wait's own subject cannot be told from its waiter.

  **Waiter-liveness probing** over NATS Core reports presence, not counts: only a "no responders" answer is
  a definitive zero (the channel pins `ThrowIfNoResponders` on every request, so a connection configured
  with `RequestReplyMode = Direct` cannot turn it into an ordinary reply). A probe delivered but not
  answered within `PresenceProbeTimeout` (2 s default) is **unprobeable**, not dead: the consume loop
  answers probes serially, behind the previous message's `Until` predicate, so a slow predicate must not
  make a healthy waiter look gone. The mirror case on publish: a response a subscriber received but did not
  acknowledge within `DeliveryConfirmationTimeout` counts as delivered and never reaches recovery. That
  includes one sent to a waiter whose host died, or was cut off, without closing its connection, until the
  server drops that stale subscription at its ping timeout, after about four minutes by default: such a
  response is lost, and the flow notices when its own wait times out. A warning names each response that
  counts as delivered this way, once per correlation id. Before that, the channel takes up to 2 more seconds
  to ping the server and to ask who is there and has read the response. If nobody is, it goes to recovery
  after all. A waiter that has read it was only slow to acknowledge it. One that has not may have subscribed
  only after the response was sent, because another host has taken its step over, so the response is
  published once more. If this process's own connection was lost or replaced meanwhile or does not answer,
  the message may never have reached the server: the publish throws `RecoveryStateUnconfirmedException` and
  the response is redelivered. A waiter that has left one response unacknowledged is probably busy, so the
  next ones for it wait half a second instead of the whole timeout, until it acknowledges again. **While the
  connection is down** a publish waits up to 25 seconds longer for it, which outlasts the restart of a
  server, and a ping 5 seconds. Then the publish throws a `TimeoutException`. Looking up registrations gets
  30 seconds, and so does a wait that begins, which then fails before anything is triggered. The transport
  delivers the response again, so an outage that is longer than its attempts last makes it a dead letter. A
  job that publishes its own response fails with the `TimeoutException` and is run again.

  For **90 seconds after this process's connection reconnects**, "no responders" is unprobeable too: the
  outage that dropped this connection usually dropped the waiters' connections as well, and NATS.Net
  re-subscribes only once its own reconnect lands, so a publisher back first would otherwise consume a live
  waiter's registration. As on Redis, a lost-subscriber publish inside the window waits and asks again every
  second, for up to 20 seconds, or 5 in each of the ingress's four tries. A waiter that is back meanwhile
  gets the response from the same publish, and once the window has ended the response is recovered. If
  neither happens in time, or the host stops, the publish throws `RecoveryStateUnconfirmedException` and the
  response survives through the transport's redelivery (what that means for jobs and brokers is described
  for Redis above); the ingress never answers it with a failure for the waiter. That includes a response no
  waiter is registered for, such as a late duplicate. An idle waiter process whose server vanished without
  closing the connection can come back later than that ([keep-alive](configuration.md#nats-keep-alive)). One
  server of a cluster restarting while this process stays connected elsewhere gives no client-side signal,
  so that case is not covered. Nor is an outage that the channel has not seen, because NATS.Net does not
  tell of it: one from before the channel was created, or one during which the process started. In a host
  the channel exists from the start; without one, resolve `IAsyncResponsePublisher` when the process starts,
  not with its first response. A waiter timeout longer than `RecoveryStateExpiry` outlives its registration
  (the bucket's `MaxAge` removes it first), so the tail of such a wait has no recovery; the wait still runs,
  and the channel logs a warning the first time it sees one. Raise `RecoveryStateExpiry` (recreating the
  bucket) to cover long waits, including durable-flow steps whose `DefaultStepTimeout` is longer.
- **PostgreSQL and SQL Server** — one row per waiter registration in `RecoveryStateTable`
  ([how it is written and when it expires](postgresql-and-sqlserver.md#recovery-state)).
- **MongoDB** — `RecoveryStateCollection` (default `asyncresponse_recovery_state`), one document per
  waiter registration; documents expire natively via a TTL index. The lost-subscriber lookup — the
  read whose answer decides whether a response is acknowledged — is **authoritative**: it first
  makes a small majority write (an `$inc` on a `recovery_read_barrier_*` document in
  `{MessageCollection}_counters`, under the channel's bounded `wtimeout`), then reads the
  registrations at `majority` read concern in the same causally consistent session, bounded by
  `maxTimeMS` (10 s). A primary that a partition has deposed keeps serving plain reads until it
  notices, and may not have the registrations that the new primary has taken. It cannot acknowledge the
  barrier, so the lookup fails with `RecoveryStateUnconfirmedException` (the driver's error inside) and
  nothing is dispatched; so does a lookup whose majority
  read fails after an acknowledged barrier (a step-down in between). The broker ingress retries it
  on its ladder — usually enough, since the driver finds the new primary — and then propagates it
  without `SetException` escalation, whose own lookup could otherwise succeed on a set that had just
  recovered and run the failure callback for a response the worker produced successfully; the
  transport redelivers the original response. While the set has no majority each attempt waits out
  the write's `wtimeout` (10 s by default), so one delivery can take about 40 s before it is handed
  back. The cost in normal operation is that one write per lookup: about 2.3 ms instead of 0.4 ms
  on a local three-node set. `linearizable` read concern, which the durable-flow store uses, is not used here:
  MongoDB guarantees it only for a read whose filter selects one document. The watchdog scan, which
  settles nothing, reads plainly.

Propagated ambient context (trace id, principal, tenant) is persisted alongside the recovery state
as a `string`→`string` bag, so it survives the redeploy too. (A durable flow that a recovery resumes runs
under the context it was started with, which is in its ledger.)

**Don't set `RecoveryStateExpiry` below your longest flow duration**: once recovery state is gone, a late
response has nothing to route against. Ten years are the limit. While `DefaultTimeout` is not set, this is
also the timeout of every wait that names none, and then 49.7 days are the limit, the longest that a .NET
timer can run. So for a longer retention set `DefaultTimeout` as well. A wait with a longer timeout than
`RecoveryStateExpiry` keeps its registration to its end, except on NATS.

A callback runs under what its registration captured; what your propagators carry is never the
publisher's. Where the publisher has a value that the registration lacks (a wait armed without a tenant,
answered by a tenant's webhook), the callback leaves the publisher's flow and sees none. The flow
engine's own callbacks always leave it, and a transaction the publisher has open with it. The database
work of any other callback takes part in that transaction. So do not publish inside a `TransactionScope`:
a rollback takes the callback's work away, while the registration is consumed for good.

### Database channels: a subscriber count of zero after an outage

On PostgreSQL, SQL Server and MongoDB a waiter is alive while its subscriber row is, and heartbeats
renew that row. An outage that lasts longer than the row does (`SubscriberHeartbeatTimeout`, 30 s)
leaves a live waiter without one until its next heartbeat, so a publisher that reconnects first
counts nobody. For as long as a live waiter may need to renew its row after the database has answered
the publisher's process again, a zero therefore proves nothing for a wait with a recovery callback. That
is 20 s by default: two times `SubscriberHeartbeatInterval`, at least 20 s, and never more than
`SubscriberHeartbeatTimeout` less the interval. A longer timeout does not make it longer. The publish
waits that time out and counts again every second: the response goes to the waiter as soon as its row is
back, or to the callback at the end.

What the caller sees is a `SetResponse` or `SetException` that takes up to those 20 seconds longer. Its
token ends the wait. A job that publishes its own response is therefore not run again for this, and a
transport's response subscriber spends no delivery attempt. It keeps the response until then, and the
responses behind it do not wait for that: it gives its place among `ResponseSubscriber.MaxConcurrency` to
the next one meanwhile (on Kafka it holds up its partition). The 20 seconds are one period for the whole
process, so all responses that wait in it are through at its end. Transports renew their hold on a message
for as long as its handler runs. Only jobs on Amazon SQS are not renewed by default: there the visibility
timeout of the worker queue has to cover the job and these 20 seconds, unless
`WorkerSubscriber.VisibilityRenewalInterval` is set.

The publish throws `RecoveryStateUnconfirmedException` instead, and the transport delivers the response
again, when the host stops during that wait, and while the database takes no writes. So it does once a
zero has proven nothing for 25 s: with an interval above 12 s, or while the database refuses the heartbeats
of the publisher's own process (for want of a right, say). Later publishes do not wait those 25 s again,
they fail at once until a zero counts. The transport's budget has to outlast that, and the outage itself when
the transport runs elsewhere. The watchdog's liveness probe answers "unknown", not "nobody", for as long
as a zero proves nothing.

Every outage that can cost waiters their rows gives them that time again, however soon it follows the last
one. So that a database that keeps going away does not put callbacks off for ever, the time comes out of a
reserve of three such periods. The reserve fills up again by half of the time in which zeros count, so in the
long run they count for more than half of the time the database answers.

A database that answers but takes no writes (its disk is full, or it is read-only) counts as away from the
first write of the process that fails until one works again: no waiter can renew its row before that. One
that stands still fails no call, so calls that hang for 10 s (on defaults) without any of them being answered
count as an outage as well. A process judges by its own store calls: one that made none while the database was
away runs the callback at once, and one whose first call ever fails, a host restarted by the outage, takes that
failure for an outage. On PostgreSQL and MongoDB a process that has ever
had a waiter keeps watch through its wake listener (`LISTEN`, the change stream): when that fails,
the channel asks the database with an ordinary call, and the answer to that one counts. A listener
that never works, as behind a transaction-mode pooler, is therefore no outage. A waiter that is cut
off alone, while the publisher still reaches the database, cannot be told from one that is gone, so
its callback runs. For a wait without a callback the response is stored instead, and the waiter
takes it when it is back.

### Database channels: the delivery claim

On PostgreSQL, SQL Server and MongoDB the channel message table (collection) carries two claim
markers, updated atomically: `acked_at` (a live waiter claimed the response) and
`recovery_claimed` (the publisher won the lost-subscriber path after `DeliveryConfirmationTimeout`).
A slow live waiter and a recovery callback therefore never both process one response.

The recovery claim takes the response away from its waiter for good, so it is made only when a
registration of the id has a callback to give it to. A wait without one keeps its response: at the
deadline the row stays, unclaimed, until the waiter takes it or `MessageRetention` ends, however
long its `Until` predicate is busy with an earlier message. For a wait with a callback, a predicate
that takes longer than `DeliveryConfirmationTimeout` lets the callback have the response, so set
that timeout above the longest the predicate may take. A callback does not take every response: nothing
is registered for progress (`KeepWaiting`), nor for a failure when there is only a resume callback. Such
a response goes back into the table once the claim is made, and its waiter takes it when it is ready. If
its wait has ended meanwhile it is dropped, with a warning: a wait that has begun since under the same id
is not given it.
When the registrations cannot be read at that moment, the response is claimed as well, so that a
redelivery cannot give the waiter a second copy, and they are read once more: it then goes to a
callback, or back into the table for a wait that has none, or the publish fails and the transport
delivers it again.

The timeout counts while the database answers. When it goes away during the wait, the process of the
waiter may notice later than the publisher's that it is back. So the waiter gets the whole time again
from then on, once per publish, which can take up to three times `DeliveryConfirmationTimeout`. If the
database does not come back in time, the callback is not run: the publish fails, and the transport
delivers the response again.

A waiter's claim that does not answer, on a connection that died without a word, is made again beside
it; what a claim that was sent and never answered did is unknown until another one finds out, and a
wait that ends before that ends as indeterminate. One that fails is made again too, and the later
responses of the same wait stay behind it, so that a predicate sees them in the order in which they were
published.

Each claim also stamps `acked_seq` from a store-side monotonic sequence (PostgreSQL/SQL Server: a
`SEQUENCE` next to the message table; MongoDB: a counter document in `{messages}_counters`), and
every waiter registration draws its position from the same sequence. That order separates "acked
before this waiter registered" (history — a reused correlation id must not replay its
predecessor's response) from "acked to a fan-out group including this waiter" (delivered), even
within one server-clock tick. It is exact unless the claim's sequence draw stalled across ticks. A
stalled draw resolves as history: the waiter misses that delivery (a durable flow's step starts again after its
timeout, a plain waiter gets a `TimeoutException`), but no response that was taken is ever given out again. Rows
with no `acked_seq` (acked by an older build) are judged by the server's clock alone. The full reasoning is on
`IsWithinWatermark` in the source of the database channels.

## Wire/schema versioning

`RecoveryState`, `WorkerJobEnvelope`, and the response envelope each carry a mandatory
**`SchemaVersion`**. A reader accepts only the versions its build explicitly supports — today, the
current one; a missing, null, or unsupported value is rejected, never inferred. Add historical
versions only alongside a tested migration path.

The response envelope is validated just as strictly:

- `Success` is mandatory (`Success is required.`) — an envelope without it is not read as a
  message-less failure, so a foreign producer must always send it.
- On a `Success: true` envelope, an absent `Payload` is rejected exactly like `"Payload": null`
  (a permanent `JsonException`: the delivery faults instead of completing a waiter with `null`). A
  duplicated `Payload` key binds last-wins.

Keep all hosts that share recovery or worker storage on the same wire schema during deployment. An
incompatible writer fails safe: the reader refuses the payload instead of invoking a callback or
worker with a shape it does not understand.

**Unreadable is not missing.** On Redis and NATS a correlation id's registrations share one stored
value, and updating one rewrites the whole value. A registration this build cannot interpret (e.g.
written by a newer host) is carried through those rewrites untouched — pruning it would silently
delete a live sibling's recovery callback mid-rolling-upgrade. So is a member that a newer host has
added to a registration this build can read. A lookup that meets one
[fails](#when-the-stored-registrations-cannot-be-read) instead of reporting the readable rest. The
durable-flow ledger applies the same rule (`FlowStateUnreadableException`).

## Shared-correlation recovery

Multiple recoverable waiters may share one correlation id. Live delivery fans out to every active
waiter. If all waiters are lost, the store keeps one registration per waiter and a late
response/exception dispatches to every stored callback for that correlation id. A waiter that
completes normally removes only its own registration, so a still-active sibling stays recoverable.

If only **some** are lost, a response that a live waiter takes counts as delivered. The lost ones get
neither the response nor their callback; their registrations stay until they expire, and the watchdog
does not report them while another waiter is live on the id. So several waiters may watch one operation,
but give operations that must each be recovered correlation ids of their own.

Durable flows clear up after themselves: an execution that takes a step's wait up again stores its own
registration and then removes the ones that earlier executions of the same run left under the id, and
nobody else's.

Each registration keeps its own delivery guarantee: a successful callback consumes only its own
registration.

- **Redis and NATS** keep a correlation id's registrations in one stored value, so the registrations
  one fan-out consumed are removed **together, in one conditional rewrite**, after every
  registration has been dispatched and before the dispatch settles. It removes exactly the consumed
  registrations — one added concurrently, one this build cannot read, and one whose callback failed
  all stay, each with its own expiry.
- **Database and in-memory stores** delete each registration as its callback succeeds. A custom
  `IRecoveryStateStore` needs no batch support.

**Fan-out on Redis and NATS is bounded.** Because every new waiter reads and rewrites the id's whole
stored value, registering N waiters on one correlation id writes 1 + 2 + … + N registrations.
Measured with registrations of about 750 bytes (both callbacks, one argument, a trace context — see
`RecoveryRegistrationGrowthBenchmarks`):

| Waiters on one id | Written in total | Final value | Store CPU, all registrations | Allocated (gen-2 GCs) |
|---:|---:|---:|---:|---:|
| 16 | 0.1 MB | 12 KB | 0.3 ms | 0.5 MB (none) |
| 64 | 1.5 MB | 47 KB | 5 ms | 8 MB (one every few fan-outs) |
| 256 | 24 MB | 190 KB | 100 ms | 124 MB (11 per fan-out) |
| 1024 | 380 MB | 760 KB | — | — (near NATS's default 1 MB payload) |

`MaxRecoveryRegistrationsPerCorrelationId` (Redis and NATS channel options, default **64**) caps
how many live registrations an id may hold. A waiter that would exceed it fails at creation — before
its trigger runs, so no work is dispatched for it — with an `InvalidOperationException` naming the
option; expired registrations and a re-save of the same registration do not count. Raise it
knowingly, or use a database channel (PostgreSQL, SQL Server, MongoDB), which stores one row per
registration and has no such bound.

The waiters of a fan-out typically register, and complete, together, so the writes race on that one value. A
writer that loses pauses for a randomized interval that grows with each loss (full jitter, 2 ms doubling up
to 250 ms, at most 30 attempts, so at most about 6 s of pauses) before retrying; a save that still cannot
commit throws, and a delete leaves its registration for expiry. With these pauses bursts of 64 and 128
concurrent registrations all commit against local servers (without them only about four of a burst get
through, measured with Redis 7 and NATS 2.15). On slower ones, with 5 to 20 ms from read to commit as over
TLS or on a replicated NATS bucket, a simulated burst of 64 loses no writer either and takes up to about 2
s. A lone writer never waits long: the pause only grows with consecutive losses.

**A callback that fails** makes the publish throw, for one registration as for a fan-out in which none
succeeded, and is [repeated](#when-the-failure-callback-cannot-be-invoked). That also covers a flow whose
response has been saved but whose wake-up could not be published: the registration survives, and the next
attempt publishes the wake-up without repeating the remote step.

Every failed sibling is looked at: a transient failure preserves redelivery even when a
deterministic failure came first. Deterministic binding/authorization failures are not wrapped: a
resume target that cannot be wired up is routed to its own registration's failure callback (see
above), and a failure callback that cannot be wired up is logged with its registration retained for
the watchdog — either way the message is acknowledged as far as that registration is concerned. A
failure callback that exhausted its own retry ladder keeps its `RecoveryCallbackFailedException` and
attempt count. A registration whose response [this process cannot read](#when-this-process-cannot-read-the-response)
preserves redelivery too, with a `RecoveryStateUnreadableException` once the others have been dealt with.

The watchdog reports shared-correlation recovery state once per correlation id, not once per
registration.
