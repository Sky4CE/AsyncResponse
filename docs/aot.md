# Trimming and Native AOT

Every AsyncResponse package is marked `IsAotCompatible=true` and builds with zero trim/AOT
analyzer warnings (IL2026/IL3050 and friends), enforced by CI's warnings-as-errors. Three layers
of proof run in CI:

1. **The analyzer gate** — all 27 packages compile warning-free with the trim/AOT analyzers on.
2. **A Native AOT smoke app** ([samples/AsyncResponse.AotSmoke](../samples/AsyncResponse.AotSmoke))
   publishes fully trimmed on every run and exercises the envelope round-trip, a durable flow,
   worker dispatch, and the JSON registration seam described below.
3. **The sample app as a native binary, against real servers** — the sample app publishes as Native
   AOT, the Aspire harness swaps SUT resources from the JIT project to the native binary, and the
   *same* integration tests that drive the JIT app over HTTP drive the native one
   (`integration-tests-aot` in CI). SUTs go native wherever the whole driver stack is AOT-capable
   (see the vendor matrix below for exactly which, and why the rest stay JIT). The classes that
   drive one of these carry the trait `sut=native`, and CI's job runs only them.
   [How to run it locally](operations.md#the-native-sample).

A local equivalent runs in every full test run (and in CI's plain integration job):
`NativeAotPublishGateTests` (integration test project, no Docker needed) publishes
[samples/AsyncResponse.Sample](../samples/AsyncResponse.Sample) with `-warnaserror`, boots the
native binary on the in-memory providers, and drives a request/response round trip plus a durable
flow. It catches two defect classes a build + unit run cannot see — ILC-only trim errors (e.g.
anonymous-type LINQ projections lower to the trim-unsafe `Expression.New` overload that Roslyn's
analyzer never flags) and runtime-only AOT breaks — in the IDE instead of the pipeline. It skips
itself when the platform's native toolchain is missing; set `ASYNCRESPONSE_SKIP_AOT_GATE=1` to skip
it while iterating.

## What you do in a trimmed / Native AOT app

Two startup lines, and one registration per flow:

```csharp
// 1) Before the host starts, register JSON metadata for the types AsyncResponse serializes on
//    your behalf: response payloads, flow inputs, step results, values-bag entries, and literal
//    worker-call arguments. A type is looked up once: one that was used before its context was
//    registered stays unresolved until the process ends.
AsyncResponseJsonSerialization.RegisterResolver(MyAppJsonContext.Default);

// 2) Register each durable flow (this also adds it to DI, scoped) so the executor never
//    needs its persisted type name:
builder.Services.AddAsyncResponse()
    .WithRedisChannel(...)
    .WithRabbitMqTransport(...)
    .WithPostgreSqlDurableFlows(...)
    .WithDurableFlow<ProvisioningFlow, ProvisionRequest>();   // per flow
```

where `MyAppJsonContext` is an ordinary source-generated context listing your types:

```csharp
[JsonSerializable(typeof(ProvisionRequest))]
[JsonSerializable(typeof(ProvisioningResult))]
internal sealed partial class MyAppJsonContext : JsonSerializerContext;
```

Non-trimmed (JIT) apps need neither: unregistered types fall back to reflection-based
`System.Text.Json`, and an unregistered flow resolves by its persisted type name through DI.

With the PostgreSQL packages on a data source from `NpgsqlSlimDataSourceBuilder`, Npgsql's builder for
trimmed apps, also call `EnableArrays()` on the builder.

## How it works

- **Library wire types** (envelopes, `FlowState`, `RecoveryState`, `WorkerJobEnvelope`, callback
  descriptors) use source-generated metadata compiled into the packages; the JSON is
  byte-identical to the reflection-based output (pinned by wire-compatibility tests). Provider
  packages with their own context (the Redis and NATS recovery stores' registration envelope)
  chain it **in front of** the library chain rather than using it alone: a callback argument
  (`CallbackParam.Value`, typed `object`) serializes by runtime type, so an envelope-only context
  would reject an ordinary `bool`/`long` literal. Enums are the one scalar the library cannot
  pre-register: declare each enum used as a worker-call argument in one of your own registered
  contexts, or the enqueue fails with guidance naming the type.
- **Your payload types** resolve through a chain: the library's own metadata → resolvers you
  register via `AsyncResponseJsonSerialization.RegisterResolver(...)` (process-wide and additive,
  like `AsyncResponseTypeResolution`) → the runtime's reflection resolver when the app has it
  enabled (`JsonSerializer.IsReflectionEnabledByDefault`). In a trimmed app the reflection link is
  removed by the feature switch, and an unregistered type fails with an error naming the type and
  the registration call to make.
- **Registered flows** execute through a statically-typed route (no `MakeGenericType`, no
  `MethodInfo.Invoke`); unregistered flows fall back to the reflection path, which in a trimmed app
  fails closed with guidance to add `WithDurableFlow`. A registration covers one input type, so
  register a flow class that accepts several once for each. `WithScheduledFlow` registers its flow the
  same way.

## The annotated dynamic surface

Persisted callbacks are resolved by *name* when they fire — possibly in a different deployment —
so some APIs are inherently reflection-shaped. The expression-based registration APIs
(`EnqueueWorkerAsync<TService>(svc => ...)`, `OnLostSubscriberResume<TService>(svc => ...)`)
carry `DynamicallyAccessedMembers` annotations that root the target service's public methods in
any app that compiles the registration, so they work under trimming with no extra steps. The
raw-descriptor overloads (`EnqueueWorkerAsync(ReflectionCallDto)`,
`OnLostSubscriberResume(ReflectionCallDto)`) and `AsyncResponseTypeResolution.RegisterAssembly`
are annotated `RequiresUnreferencedCode`: the analyzer warns at your callsite because nothing
statically ties the string names to code, and it is on the app to keep those targets un-trimmed
(e.g. `[DynamicDependency]`) or to prefer the expression overloads.

Two operational caveats under Native AOT:

- A worker/recovery deployment that only *executes* callbacks enqueued by a different app must
  itself reference the callback target types statically (registering them in DI is the natural
  way); type names cannot resurrect trimmed code, and there is no assembly left to load: the second
  look a JIT-compiled process takes, at the assemblies the application references, does not exist here
  (see [security.md](security.md#type-resolution-for-plugins--assemblyloadcontext)).
- Callback methods returning `ValueTask<T>` with a *value-type* `T` need that exact instantiation
  compiled into the app; `Task`/`Task<T>`/`ValueTask` returns have no such constraint. Failures
  are loud, not silent.

One behavioral note: the durable channels' fail-fast check that a recovery-enabled payload
actually overrides `OnRecovery` relies on `Type.GetInterfaceMap`, which Native AOT
cannot compute for interfaces with default implementations. Implicit (public-method)
implementations are still detected; for the rare explicit-implementation shape the check fails
*open* under Native AOT — a payload that silently inherits the conservative default is caught at
development time on JIT rather than at runtime on AOT.

One serialization note: the recovery health check reports its `Data` payload through the named
types `AsyncResponseRecoveryStats` and `AsyncResponseStaleRecoveryEntry` (JSON property names are
pinned on the types). An AOT app that renders health reports as JSON registers those two types
(plus `List<AsyncResponseStaleRecoveryEntry>`) in its own context — the sample's
`SampleHttpJsonContext` shows the pattern. The data of the subscriber health check is plain text and needs
no registration.

## Vendor SDK compatibility

The packages themselves are trim/AOT-clean; what limits a *fully* native deployment is the broker
driver underneath. Current state (the first column says how it was exercised):

| Status | Provider (driver) | Detail |
| --- | --- | --- |
| Verified natively in CI | NATS (NATS.Net), PostgreSQL (Npgsql) | Channel + transport pairs run as Native AOT SUTs against the real servers. |
| Verified natively by hand, not in CI yet | Redis (StackExchange.Redis 3.6.0): channel and Redis Streams transport | A native two-host program ran 200 waits answered from the other host, 50 stream jobs and a durable flow against a real Redis 8.2, over RESP3 and RESP2 (macOS arm64). The `MissingFieldException` that 3.0.x clients threw in a native binary is gone: the client no longer reads the private `MulticastDelegate._invocationList` field. The Redis SUTs still run as JIT apps in the AOT integration pass. |
| JIT-only today (observed in this harness) | SQL Server (Microsoft.Data.SqlClient), MongoDB (MongoDB.Driver) | SqlClient fails the TDS pre-login handshake in a native binary. MongoDB.Driver serializes BSON through reflection. Both stay JIT apps in the harness. |
| Not yet tried natively | The durable-flow stores: PostgreSQL, SQL Server, MySQL, SQLite, Oracle, MongoDB, Cosmos DB, DynamoDB, EF Core | The native apps in CI keep their ledgers in the in-memory store. The SQL Server and MongoDB stores use the two drivers above that do not work natively; for the others nothing is known yet, so run your app against yours before you rely on it. |
| Not yet verified natively (harness pairing) | RabbitMQ, Kafka, SQS, Google Pub/Sub, Azure Service Bus | These transport SUTs pair with the Redis *channel*, and the harness still runs every Redis SUT as a JIT app. The broker SDKs carry no known AOT blockers (librdkafka is native code; AWS SDK v4, gRPC/protobuf, RabbitMQ.Client v7 and Azure.Messaging.ServiceBus are trim-friendly). |

The AOT smoke app additionally proves the in-memory channel, transport, and durable-flow store
natively on every CI run.

Vendor SDKs without trim annotations produce publish-time rollup warnings (IL2104/IL3053); the
sample app suppresses exactly those two codes, while its own code stays gated by the Roslyn
analyzers on every build.

## Verifying your own app

`dotnet publish /p:PublishAot=true` and run it — or, for a fast signal without ILC, run your app
with the trimmed-JSON semantics enabled: `dotnet run -p:JsonSerializerIsReflectionEnabledByDefault=false`.
Any payload type you forgot to register fails immediately with the register-a-context error, on
every channel — including where the type is only resolved while a response envelope is read. (With
reflection enabled, a type the serializer refuses in every mode, such as `System.Type`, is reported
as such, not as a missing registration.)
