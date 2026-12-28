# Summary - AsyncResponse (Release / net8.0+net10.0 / unit+integration)
<details open><summary>Summary</summary>

|||
|:---|:---|
| Generated on: | 12/28/2026 - 08:50:20 |
| Coverage date: | 12/28/2026 - 08:15:05 - 12/28/2026 - 08:49:32 |
| Parser: | MultiReport (16x Cobertura) |
| Assemblies: | 27 |
| Classes: | 727 |
| Files: | 335 |
| **Line coverage:** | 97.4% (59762 of 61348) |
| Covered lines: | 59762 |
| Uncovered lines: | 1586 |
| Coverable lines: | 61348 |
| Total lines: | 124358 |
| **Branch coverage:** | 90.5% (27570 of 30460) |
| Covered branches: | 27570 |
| Total branches: | 30460 |
| **Method coverage:** | [Feature is only available for sponsors](https://reportgenerator.io/pro) |

</details>

## Coverage
<details><summary>AsyncResponse.Abstractions - 100%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Abstractions**|**100%**|**100%**|
|AsyncResponse.AsyncResponseContext|100%|100%|
|AsyncResponse.AsyncResponseDomainFailureException|100%||
|AsyncResponse.AsyncResponseIndeterminateDeliveryException|100%||
|AsyncResponse.AsyncResponsePayloadReflection|100%|100%|
|AsyncResponse.AsyncResponseReplyTarget|100%|100%|
|AsyncResponse.AsyncResponseRequestContext|100%||
|AsyncResponse.CallbackParam|100%||
|AsyncResponse.DurableFlowFailedException|100%||
|AsyncResponse.DurableFlowIdConflictException|100%||
|AsyncResponse.DurableFlowInterruptedException|100%||
|AsyncResponse.DurableFlowLeaseContendedException|100%||
|AsyncResponse.DurableFlowLeaseLostException|100%||
|AsyncResponse.DurableFlowNotDispatchedException|100%||
|AsyncResponse.DurableFlowRunEvent|100%||
|AsyncResponse.DurableFlowStepEvent|100%||
|AsyncResponse.FlowLeaseObservation|100%||
|AsyncResponse.FlowState|100%||
|AsyncResponse.FlowStateSchema|100%||
|AsyncResponse.FlowStateTooLargeException|100%||
|AsyncResponse.FlowStateUnreadableException|100%||
|AsyncResponse.FlowStepState|100%||
|AsyncResponse.IAsyncResponseIngress|100%||
|AsyncResponse.IAsyncResponsePayload|100%||
|AsyncResponse.IDurableFlowExecutionObserver|100%||
|AsyncResponse.IDurableFlows|100%||
|AsyncResponse.IFlowStateStore|100%||
|AsyncResponse.Placeholder|100%||
|AsyncResponse.RecoveryState|100%||
|AsyncResponse.RecoveryStateScanUnreadableException|100%||
|AsyncResponse.RecoveryStateSchema|100%||
|AsyncResponse.RecoveryStateUnconfirmedException|100%||
|AsyncResponse.RecoveryStateUnreadableException|100%||
|AsyncResponse.ReflectionCallDto|100%||
|AsyncResponse.ReflectionInvocationDto|100%||
|AsyncResponse.WorkerJobEnvelope|100%||
|AsyncResponse.WorkerJobEnvelopeSchema|100%||
|AsyncResponse.WorkerJobTooLargeException|100%||

</details>
<details><summary>AsyncResponse.Channels.MongoDB - 97.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.MongoDB**|**97.2%**|**90.5%**|
|AsyncResponse.Channels.DbAsyncResponseChannelBase|95.6%|89.3%|
|AsyncResponse.Channels.DbRecoveryStateStoreBase|98.9%|95.2%|
|AsyncResponse.Channels.MongoDB.MongoChannelMessageDocument|100%||
|AsyncResponse.Channels.MongoDB.MongoChannelSubscriberDocument|100%||
|AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseChannel|100%|90.9%|
|AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseChannelOptions|100%|95.8%|
|AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.MongoDB.MongoDbChannelMessage|100%||
|AsyncResponse.Channels.MongoDB.MongoDbChannelStore|99.7%|90.7%|
|AsyncResponse.Channels.MongoDB.MongoDbRecoveryStateStore|100%||
|AsyncResponse.Channels.MongoDB.MongoRecoveryStateDocument|100%||
|AsyncResponse.Channels.StoreOutageWatch|100%|95.8%|
|AsyncResponse.Internal.MongoIndexes|100%|87.5%|
|AsyncResponse.Internal.MongoNamespaceRegistry|100%|100%|
|AsyncResponse.Internal.MongoOwnershipLedger|97.6%|100%|
|AsyncResponse.Internal.MongoTransientFaults|100%|100%|
|AsyncResponse.Internal.MongoWriteConcerns|100%|88%|
|AsyncResponse.Internal.NullableStandardBsonGuidSerializer|66.6%||
|AsyncResponse.Internal.NullableUtcBsonDateSerializer|100%||
|AsyncResponse.Internal.StandardBsonGuidSerializer|100%||
|AsyncResponse.Internal.UtcBsonDateSerializer|100%||
|Microsoft.Extensions.DependencyInjection.MongoDbAsyncResponseChannelService<br/>CollectionExtensions|100%|92.8%|

</details>
<details><summary>AsyncResponse.Channels.NATS - 97.5%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.NATS**|**97.5%**|**95.2%**|
|AsyncResponse.Channels.NATS.INatsChannelSubscription|100%||
|AsyncResponse.Channels.NATS.INatsKvStore|100%||
|AsyncResponse.Channels.NATS.INatsRawRequester|64.2%||
|AsyncResponse.Channels.NATS.INatsResponseChannelClient|66.6%||
|AsyncResponse.Channels.NATS.NatsAsyncResponseChannel|98.3%|95.3%|
|AsyncResponse.Channels.NATS.NatsAsyncResponseChannelOptions|100%|100%|
|AsyncResponse.Channels.NATS.NatsAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.NATS.NatsChannelHeaders|100%|100%|
|AsyncResponse.Channels.NATS.NatsChannelText|100%|83.3%|
|AsyncResponse.Channels.NATS.NatsConnectionNews|100%|93.7%|
|AsyncResponse.Channels.NATS.NatsConsumeLoopException|100%||
|AsyncResponse.Channels.NATS.NatsForeignAnswerException|81.8%|91.6%|
|AsyncResponse.Channels.NATS.NatsGivenUpConnection|100%|83.3%|
|AsyncResponse.Channels.NATS.NatsInboundResponse|100%||
|AsyncResponse.Channels.NATS.NatsKvEntry|100%||
|AsyncResponse.Channels.NATS.NatsKvStoreAdapter|98.7%|97.4%|
|AsyncResponse.Channels.NATS.NatsOwnCancellation|100%||
|AsyncResponse.Channels.NATS.NatsPublishForbiddenException|100%||
|AsyncResponse.Channels.NATS.NatsPublishPermissions|69.6%|100%|
|AsyncResponse.Channels.NATS.NatsRawRequester|96.9%|88.5%|
|AsyncResponse.Channels.NATS.NatsRecoveryStateStore|99.1%|97%|
|AsyncResponse.Channels.NATS.NatsResponseChannelClient|95.9%|95.7%|
|AsyncResponse.Channels.NATS.NatsSubjectCapture|100%||
|AsyncResponse.Channels.NATS.NatsSubjectSchema|100%|94.4%|
|AsyncResponse.Channels.NATS.NatsSubscriptionForbiddenException|100%||
|AsyncResponse.Channels.NATS.NatsSubscriptionLimitException|100%||
|AsyncResponse.Channels.NATS.NatsSubscriptionRefusals|100%|100%|
|Microsoft.Extensions.DependencyInjection.NatsAsyncResponseChannelServiceCol<br/>lectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Channels.PostgreSQL - 98%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.PostgreSQL**|**98%**|**92.1%**|
|AsyncResponse.Channels.DbAsyncResponseChannelBase|97%|91.2%|
|AsyncResponse.Channels.DbRecoveryStateStoreBase|98.9%|95.2%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseChannel|100%|93.7%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseChannelOptions|100%|100%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.PostgreSQL.PostgreSqlChannelMessage|100%||
|AsyncResponse.Channels.PostgreSQL.PostgreSqlChannelSql|99.1%|89.5%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlRecoveryStateStore|100%||
|AsyncResponse.Channels.StoreOutageWatch|100%|97.2%|
|AsyncResponse.Internal.OpportunisticPrune|100%|88.4%|
|AsyncResponse.Internal.PostgreSqlDdlGuard|98.3%|93.1%|
|AsyncResponse.Internal.PostgreSqlFormerPrimary|100%|100%|
|AsyncResponse.Internal.PostgreSqlListenConnection|94.8%|96.1%|
|AsyncResponse.Internal.PostgreSqlRelationVerifier|100%|97.9%|
|AsyncResponse.Internal.PostgreSqlTransientFaults|100%|100%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|Microsoft.Extensions.DependencyInjection.PostgreSqlAsyncResponseChannelServ<br/>iceCollectionExtensions|100%|83.3%|

</details>
<details><summary>AsyncResponse.Channels.Redis - 98.8%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.Redis**|**98.8%**|**97.3%**|
|AsyncResponse.Channels.Redis.IRedisChannelSubscriber|100%||
|AsyncResponse.Channels.Redis.IRedisChannelSubscription|100%||
|AsyncResponse.Channels.Redis.RedisAsyncResponseChannel|98.3%|97.3%|
|AsyncResponse.Channels.Redis.RedisAsyncResponseOptions|100%|100%|
|AsyncResponse.Channels.Redis.RedisAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.Redis.RedisChannelMessageQueueSubscriber|93.7%|100%|
|AsyncResponse.Channels.Redis.RedisClusterNodeTable|100%|97.8%|
|AsyncResponse.Channels.Redis.RedisEndPointOutages|100%|100%|
|AsyncResponse.Channels.Redis.RedisKeySchema|100%|100%|
|AsyncResponse.Channels.Redis.RedisRecoveryStateStore|99.5%|96%|
|AsyncResponse.Internal.RedisRefusal|100%|100%|
|AsyncResponse.Internal.RedisReplies|100%|97.2%|
|Microsoft.Extensions.DependencyInjection.RedisAsyncResponseServiceCollectio<br/>nExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Channels.SqlServer - 97.5%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.SqlServer**|**97.5%**|**92.1%**|
|AsyncResponse.Channels.DbAsyncResponseChannelBase|95.9%|90.7%|
|AsyncResponse.Channels.DbRecoveryStateStoreBase|98.9%|95.2%|
|AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseChannel|100%|100%|
|AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseChannelOptions|100%|100%|
|AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.SqlServer.SqlServerChannelMessage|100%||
|AsyncResponse.Channels.SqlServer.SqlServerChannelSql|99.5%|90%|
|AsyncResponse.Channels.SqlServer.SqlServerLoginPause|100%|100%|
|AsyncResponse.Channels.SqlServer.SqlServerRecoveryStateStore|100%||
|AsyncResponse.Channels.StoreOutageWatch|100%|93%|
|AsyncResponse.Internal.OpportunisticPrune|100%|88.4%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|AsyncResponse.Internal.SqlServerFormerPrimary|100%|100%|
|AsyncResponse.Internal.SqlServerLargeText|72.4%|100%|
|AsyncResponse.Internal.SqlServerPrune|100%||
|AsyncResponse.Internal.SqlServerRelationVerifier|99.4%|97.9%|
|AsyncResponse.Internal.SqlServerTransientFaults|100%|100%|
|Microsoft.Extensions.DependencyInjection.SqlServerAsyncResponseChannelServi<br/>ceCollectionExtensions|100%|66.6%|

</details>
<details><summary>AsyncResponse.Core - 98.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Core**|**98.2%**|**93.9%**|
|AsyncResponse.AsyncResponseBuilder|100%||
|AsyncResponse.AsyncResponseBuilder`1|99%|91.6%|
|AsyncResponse.AsyncResponseBuilderBase|100%|100%|
|AsyncResponse.AsyncResponseChannelMarker|100%||
|AsyncResponse.AsyncResponseChannelOptions|100%|100%|
|AsyncResponse.AsyncResponseContextPropagation|98.4%|90.1%|
|AsyncResponse.AsyncResponseDiagnostics|99.6%|93.4%|
|AsyncResponse.AsyncResponseDurableFlowStoreMarker|100%|71.4%|
|AsyncResponse.AsyncResponseEnvelope`1|100%||
|AsyncResponse.AsyncResponseEnvelopeConverter`1|99%|98.1%|
|AsyncResponse.AsyncResponseEnvelopeJson|94.7%|100%|
|AsyncResponse.AsyncResponseEnvelopeOptions`1|100%|100%|
|AsyncResponse.AsyncResponseEnvelopeSchema|100%||
|AsyncResponse.AsyncResponseIngress|100%|94.4%|
|AsyncResponse.AsyncResponseJson|95.1%|82.1%|
|AsyncResponse.AsyncResponseJsonSerialization|100%||
|AsyncResponse.AsyncResponseOptions|100%||
|AsyncResponse.AsyncResponsePackageVersionGate|100%||
|AsyncResponse.AsyncResponsePackageVersions|100%|92.1%|
|AsyncResponse.AsyncResponseRecoveryHealthCheck|100%|95.6%|
|AsyncResponse.AsyncResponseRecoveryStats|100%||
|AsyncResponse.AsyncResponseRetry|100%|100%|
|AsyncResponse.AsyncResponseStaleRecoveryEntry|100%||
|AsyncResponse.AsyncResponseStartupValidator|100%|96.7%|
|AsyncResponse.AsyncResponseSubscriberHealthCheck|100%|100%|
|AsyncResponse.AsyncResponseTransportMarker|100%|100%|
|AsyncResponse.AsyncResponseTypeResolution|98.3%|90.2%|
|AsyncResponse.AsyncResponseWatchdog|100%|96.2%|
|AsyncResponse.AsyncResponseWatchdogOptions|100%|100%|
|AsyncResponse.AsyncResponseWatchdogReport|100%|100%|
|AsyncResponse.AsyncResponseWatchdogSnapshot|100%||
|AsyncResponse.AsyncResponseWatchdogState|100%|75%|
|AsyncResponse.BoundedCall|100%|100%|
|AsyncResponse.CallbackExpressionConverter|100%|90%|
|AsyncResponse.CallbackTargetUnresolvableException|100%||
|AsyncResponse.CallersTransaction|100%|100%|
|AsyncResponse.ChannelOutage|100%|100%|
|AsyncResponse.ChannelSerialExecutor|98.6%|94.4%|
|AsyncResponse.ChildFlowIds|100%|80%|
|AsyncResponse.CorrelationIdGuard|100%|100%|
|AsyncResponse.CronSchedule|98.7%|97.9%|
|AsyncResponse.CurrentReadFlowStateStore|100%||
|AsyncResponse.DeliveriesWithoutStore|100%|100%|
|AsyncResponse.DeliverySlot|100%|100%|
|AsyncResponse.DeliverySlots|99.5%|96.4%|
|AsyncResponse.DiagnosticText|100%|100%|
|AsyncResponse.DurableAsyncResponseChannelOptions|100%||
|AsyncResponse.DurableFlowContext|96.8%|93.2%|
|AsyncResponse.DurableFlowExecutor|97.7%|93%|
|AsyncResponse.DurableFlowGivenUpException|100%||
|AsyncResponse.DurableFlowObserverLifetimeAudit|100%|93.7%|
|AsyncResponse.DurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlowRegistration|100%|83.3%|
|AsyncResponse.DurableFlowService|98.3%|98.3%|
|AsyncResponse.DurableFlowSuspendedException|100%||
|AsyncResponse.EngineGuardTimers|100%|100%|
|AsyncResponse.FirstUseGate|94.7%|80%|
|AsyncResponse.FlowExecutionLease|97.8%|91.1%|
|AsyncResponse.FlowJobContext|100%|100%|
|AsyncResponse.FlowLeaseContention|100%|100%|
|AsyncResponse.FlowLedgerText|100%|100%|
|AsyncResponse.FlowServiceScope|100%||
|AsyncResponse.FlowSignals|100%|100%|
|AsyncResponse.FlowStateConcurrency|100%|97.8%|
|AsyncResponse.FlowStateJson|100%|96.4%|
|AsyncResponse.FlowStateRetention|100%|100%|
|AsyncResponse.FlowStateSize|100%|100%|
|AsyncResponse.FlowStoreOutages|91.6%|97.5%|
|AsyncResponse.GenericServiceRegistrations|96.1%|95.4%|
|AsyncResponse.IFlowStoreFaults|100%||
|AsyncResponse.IInProcessTimerParkObserver|0%||
|AsyncResponse.InMemoryAsyncResponseChannel|98.5%|94.7%|
|AsyncResponse.InMemoryAsyncResponseOptions|100%|100%|
|AsyncResponse.InMemoryAsyncResponseWaiter`1|100%||
|AsyncResponse.InMemoryFlowStateStore|100%|93.3%|
|AsyncResponse.InMemoryRecoveryStateStore|97.8%|93.2%|
|AsyncResponse.InMemoryWorkerHost|98.2%|94%|
|AsyncResponse.InMemoryWorkerTransport|98.3%|93.7%|
|AsyncResponse.InMemoryWorkerTransportOptions|100%|96.6%|
|AsyncResponse.JobCopies|100%|94.4%|
|AsyncResponse.JsonSafety|94.8%|80.1%|
|AsyncResponse.LeaseTermStart|100%|100%|
|AsyncResponse.LoggedFailures|100%||
|AsyncResponse.LostSubscriberCallbackDispatcher|96%|93.7%|
|AsyncResponse.LostSubscriberDispatchResult|100%||
|AsyncResponse.OccurrenceIds|100%|100%|
|AsyncResponse.OncePerKey|100%|100%|
|AsyncResponse.OversizedResponse|100%|75%|
|AsyncResponse.OwedDelete|100%||
|AsyncResponse.OwedDeletes|98.4%|94.4%|
|AsyncResponse.PatientFlowStateStore|91.6%|92.8%|
|AsyncResponse.PayloadRecoveryClassifier|98.3%|93.4%|
|AsyncResponse.PayloadWireType|88%|95.8%|
|AsyncResponse.PlaceDuringDoubt|100%|100%|
|AsyncResponse.PortableText|100%|100%|
|AsyncResponse.RawJsonResponse|100%|100%|
|AsyncResponse.ReadOnlyServerException|100%||
|AsyncResponse.RecoverableAsyncResponseBuilder|100%||
|AsyncResponse.RecoverableAsyncResponseBuilder`1|100%|100%|
|AsyncResponse.RecoveryCallbackFailedException|100%||
|AsyncResponse.RecoveryCallbackScope|96.2%|92.8%|
|AsyncResponse.RecoveryClassification|100%||
|AsyncResponse.RecoveryRegistrationLimit|100%|100%|
|AsyncResponse.RecoveryScanLog|95.2%|100%|
|AsyncResponse.RecoveryStateContention|100%|100%|
|AsyncResponse.RecoveryStateObservation|100%||
|AsyncResponse.ReferencedAssemblies|90.9%|83.3%|
|AsyncResponse.ReflectedFlowContract|95.5%|88.1%|
|AsyncResponse.ReflectionCallDtoGuard|100%|100%|
|AsyncResponse.ReflectionExtensions|99.6%|95.7%|
|AsyncResponse.RemoteStackTrace|100%|100%|
|AsyncResponse.SafeLog|100%||
|AsyncResponse.ScheduledFlowOptions|100%||
|AsyncResponse.ScheduledFlowRegistration|100%||
|AsyncResponse.ScheduledFlowService|100%|97.6%|
|AsyncResponse.SerialExecutorRegistry|99.3%|97.3%|
|AsyncResponse.ShutdownBudgetValidator|100%|100%|
|AsyncResponse.StopTimeReports|92.3%|100%|
|AsyncResponse.SubscriberState|100%|100%|
|AsyncResponse.SubscriberStates|100%|100%|
|AsyncResponse.Throttle|100%|83.3%|
|AsyncResponse.TypeNameIdentity|100%|95.6%|
|AsyncResponse.UndeliveredResponse|94.1%|100%|
|AsyncResponse.UnknownRegistrationMembers|100%|90%|
|AsyncResponse.UnreadableResponse|100%|100%|
|AsyncResponse.UnresolvableTypeNames|100%|87.5%|
|AsyncResponse.ValueTupleGuard|98%|83.7%|
|AsyncResponse.WorkerJobExecutor|100%|95.8%|
|AsyncResponse.WorkerJobScope|100%|100%|
|AsyncResponse.WorkerJobSkewScope|100%|100%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseCallbackAllowList|100%|87.5%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseCallbackAuthorization<br/>Extensions|100%||
|Microsoft.Extensions.DependencyInjection.AsyncResponseCoreServiceCollection<br/>Extensions|100%|90.9%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseHealthCheckExtensions|100%|100%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseRegistrationBuilder|100%||
|Microsoft.Extensions.Logging.AsyncResponseLoggerExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.Cosmos - 95.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.Cosmos**|**95.2%**|**90.6%**|
|AsyncResponse.DurableFlows.Cosmos.CosmosDurableFlowOptions|100%|93.7%|
|AsyncResponse.DurableFlows.Cosmos.CosmosFlowStateDocument|100%||
|AsyncResponse.DurableFlows.Cosmos.CosmosFlowStateStore|99.4%|93.1%|
|AsyncResponse.DurableFlows.Cosmos.CosmosLeaseProjection|100%||
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|81.9%|82.7%|
|Microsoft.Extensions.DependencyInjection.CosmosDurableFlowServiceCollection<br/>Extensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.DynamoDB - 93.1%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.DynamoDB**|**93.1%**|**86.3%**|
|AsyncResponse.DurableFlows.DynamoDB.DynamoDbDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.DynamoDB.DynamoDbFlowStateStore|99.7%|88.1%|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|79.8%|81.9%|
|Microsoft.Extensions.DependencyInjection.DynamoDbDurableFlowServiceCollecti<br/>onExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.EFCore - 94.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.EFCore**|**94.2%**|**69.2%**|
|AsyncResponse.DurableFlows.EFCore.DatabaseMemory|100%|100%|
|AsyncResponse.DurableFlows.EFCore.DurableFlowStateRecord|100%||
|AsyncResponse.DurableFlows.EFCore.EFCoreDurableFlowModelBuilderExtensions|100%|100%|
|AsyncResponse.DurableFlows.EFCore.EFCoreDurableFlowOptions|100%||
|AsyncResponse.DurableFlows.EFCore.EFCoreFlowStateStore`1|98.4%|89.6%|
|AsyncResponse.DurableFlows.EFCore.FlowIdCollationRules|100%|88.8%|
|AsyncResponse.DurableFlows.EFCore.LedgerColumnRules|100%|83.3%|
|AsyncResponse.DurableFlows.EFCore.ServerRules|91.3%|70.5%|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|85.5%|89.3%|
|AsyncResponse.DurableFlows.Internal.MySqlPacket|89.4%|80.7%|
|AsyncResponse.DurableFlows.Internal.ServerOutages|56.7%|20.9%|
|AsyncResponse.Internal.SqlServerPrune|100%||
|Microsoft.Extensions.DependencyInjection.EFCoreDurableFlowServiceCollection<br/>Extensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.MongoDB - 95.3%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.MongoDB**|**95.3%**|**88.8%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|81.4%|82.7%|
|AsyncResponse.DurableFlows.MongoDB.MongoDbDurableFlowOptions|100%|91.6%|
|AsyncResponse.DurableFlows.MongoDB.MongoDbFlowStateStore|99.7%|96.4%|
|AsyncResponse.DurableFlows.MongoDB.MongoFlowStateDocument|100%||
|AsyncResponse.DurableFlows.MongoDB.RevisionBsonSerializer|100%||
|AsyncResponse.Internal.MongoNamespaceRegistry|100%|100%|
|AsyncResponse.Internal.MongoOwnershipLedger|97.6%|100%|
|AsyncResponse.Internal.MongoTransientFaults|95.8%|60.8%|
|AsyncResponse.Internal.MongoWriteConcerns|100%|88%|
|AsyncResponse.Internal.NullableUtcBsonDateSerializer|100%||
|AsyncResponse.Internal.UtcBsonDateSerializer|100%||
|Microsoft.Extensions.DependencyInjection.MongoDurableFlowServiceCollectionE<br/>xtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.MySql - 93.6%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.MySql**|**93.6%**|**62.8%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|91.2%|85.2%|
|AsyncResponse.DurableFlows.Internal.MySqlPacket|94.7%|92.3%|
|AsyncResponse.DurableFlows.Internal.ServerOutages|29.7%|11.2%|
|AsyncResponse.DurableFlows.MySql.MySqlDurableFlowOptions|100%|83.3%|
|AsyncResponse.DurableFlows.MySql.MySqlFlowStateStore|98.2%|88.7%|
|AsyncResponse.DurableFlows.MySql.MySqlFormerPrimary|100%|100%|
|Microsoft.Extensions.DependencyInjection.MySqlDurableFlowServiceCollectionE<br/>xtensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.Oracle - 92.4%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.Oracle**|**92.4%**|**60.7%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|90.2%|82.7%|
|AsyncResponse.DurableFlows.Internal.ExpiryIndexUpkeep|100%|75%|
|AsyncResponse.DurableFlows.Internal.ServerOutages|40.5%|13.9%|
|AsyncResponse.DurableFlows.Oracle.OracleDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.Oracle.OracleFlowStateStore|96.9%|86.6%|
|AsyncResponse.DurableFlows.Oracle.OracleFormerPrimary|35.2%|75%|
|Microsoft.Extensions.DependencyInjection.OracleDurableFlowServiceCollection<br/>Extensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.PostgreSQL - 97.4%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.PostgreSQL**|**97.4%**|**91.3%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|91.7%|85.2%|
|AsyncResponse.DurableFlows.Internal.ExpiryIndexUpkeep|100%|91.6%|
|AsyncResponse.DurableFlows.PostgreSQL.PostgreSqlDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.PostgreSQL.PostgreSqlFlowStateStore|98.9%|94.8%|
|AsyncResponse.Internal.PostgreSqlDdlGuard|99.1%|97.7%|
|AsyncResponse.Internal.PostgreSqlFormerPrimary|100%|100%|
|AsyncResponse.Internal.PostgreSqlRelationVerifier|100%|98.6%|
|AsyncResponse.Internal.PostgreSqlTransientFaults|66.6%|53.1%|
|Microsoft.Extensions.DependencyInjection.PostgreSqlDurableFlowServiceCollec<br/>tionExtensions|100%|87.5%|

</details>
<details><summary>AsyncResponse.DurableFlows.Sqlite - 87.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.Sqlite**|**87.9%**|**53%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|85%|81.9%|
|AsyncResponse.DurableFlows.Internal.ServerOutages|2.7%|6.4%|
|AsyncResponse.DurableFlows.Sqlite.SqliteDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.Sqlite.SqliteFlowStateStore|97.9%|78.7%|
|Microsoft.Extensions.DependencyInjection.SqliteDurableFlowServiceCollection<br/>Extensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.SqlServer - 95.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.SqlServer**|**95.2%**|**91.9%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|93.8%|88.5%|
|AsyncResponse.DurableFlows.Internal.ExpiryIndexUpkeep|100%|83.3%|
|AsyncResponse.DurableFlows.SqlServer.SqlServerDurableFlowOptions|100%||
|AsyncResponse.DurableFlows.SqlServer.SqlServerFlowStateStore|96.8%|90.5%|
|AsyncResponse.Internal.SqlServerConnections|100%|100%|
|AsyncResponse.Internal.SqlServerFormerPrimary|100%|100%|
|AsyncResponse.Internal.SqlServerLargeText|89.6%|100%|
|AsyncResponse.Internal.SqlServerPrune|100%||
|AsyncResponse.Internal.SqlServerRelationVerifier|92.8%|94.3%|
|AsyncResponse.Internal.SqlServerTransientFaults|95.4%|84.6%|
|Microsoft.Extensions.DependencyInjection.SqlServerDurableFlowServiceCollect<br/>ionExtensions|100%||

</details>
<details><summary>AsyncResponse.Testing - 97.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Testing**|**97.9%**|**93.1%**|
|AsyncResponse.Testing.AsyncResponseTestHarness|97.2%|91.3%|
|AsyncResponse.Testing.AsyncResponseTestHarnessOptions|100%||
|AsyncResponse.Testing.FlowProbe|99.1%|94.7%|
|AsyncResponse.Testing.FlowProbeEvent|100%||
|AsyncResponse.Testing.FlowRunHandle|95.6%|90%|
|AsyncResponse.Testing.FlowTestHarness|96%|91.6%|
|AsyncResponse.Testing.SimulatedCrashException|100%|100%|
|AsyncResponse.Testing.VirtualTimeProvider|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.AzureServiceBus - 98.7%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.AzureServiceBus**|**98.7%**|**93.9%**|
|AsyncResponse.Transports.AzureServiceBus.AwaitingAzureServiceBusMessageDisp<br/>atcher|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusAsyncResponseOption<br/>s|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusBackgroundFailureCo<br/>ntext|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusClientAdapter|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusClientResolver|100%|66.6%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusCorrelationIdExtrac<br/>tor|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusMessageDispatcher|100%|95.4%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusOptionsValidator|100%|95.8%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusOutboundMessage|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusReceiverAdapter|96.6%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusReplyTargetOptions|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusResponseIngressSubs<br/>criber|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusRetryHold|100%|96.8%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusSenderAdapter|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusSubscriberOptions|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusSubscriberService|97.9%|95%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusTransportDelivery|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusWorkerSubscriber|100%|83.3%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusWorkerTransport|100%|93.1%|
|AsyncResponse.Transports.AzureServiceBus.IAzureServiceBusReceiver|100%||
|AsyncResponse.Transports.AzureServiceBus.QueuedAzureServiceBusMessageDispat<br/>cher|98.9%|94.4%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DeliveryIntake|100%|95.4%|
|AsyncResponse.Transports.HoldRenewalPace|100%|88.8%|
|AsyncResponse.Transports.RenewalFailures|100%|100%|
|AsyncResponse.Transports.SettlementRetry|100%|83.3%|
|AsyncResponse.Transports.StopBudget|95.2%|90%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|81.8%|
|AsyncResponse.Transports.UndrainedReports|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.AzureServiceBusAsyncResponseServic<br/>eCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.GooglePubSub - 99%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.GooglePubSub**|**99%**|**93.4%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.GooglePubSub.AwaitingGooglePubSubMessageDispatcher|100%|100%|
|AsyncResponse.Transports.GooglePubSub.DeliveriesInHand|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubAsyncResponseOptions|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubBackgroundFailureContext|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubCorrelationIdExtractor|91.6%|91.6%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubMessageDispatcher|100%|96.7%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubOptionsValidator|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubPublisherClientAdapter|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubReplyTargetOptions|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubResponseIngressSubscriber|100%|91.6%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubSubscriberClientAdapter|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubSubscriberOptions|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubSubscriberService|99.1%|88.7%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubWorkerSubscriber|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubWorkerTransport|99.2%|97%|
|AsyncResponse.Transports.GooglePubSub.PullWatch|100%|98%|
|AsyncResponse.Transports.GooglePubSub.QueuedGooglePubSubMessageDispatcher|98.7%|92.1%|
|AsyncResponse.Transports.GooglePubSub.ResponseOrder|98.1%|98.4%|
|AsyncResponse.Transports.GooglePubSub.SettlementWatch|100%|100%|
|AsyncResponse.Transports.GooglePubSub.SubscriberCallInterceptor|98.7%|85%|
|AsyncResponse.Transports.RenewalFailures|100%|100%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|72.7%|
|AsyncResponse.Transports.UndrainedReports|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.GooglePubSubAsyncResponseServiceCo<br/>llectionExtensions|100%|75%|

</details>
<details><summary>AsyncResponse.Transports.Kafka - 98.1%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.Kafka**|**98.1%**|**93.1%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.Kafka.AwaitingKafkaMessageDispatcher|96.9%|95.2%|
|AsyncResponse.Transports.Kafka.ChannelRefusals|100%|100%|
|AsyncResponse.Transports.Kafka.IKafkaAdminClient|50%||
|AsyncResponse.Transports.Kafka.IKafkaConsumerClient|50%||
|AsyncResponse.Transports.Kafka.IKafkaProducerClient|100%||
|AsyncResponse.Transports.Kafka.KafkaAssignmentGenerations|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.Kafka.KafkaBackgroundFailureContext|100%||
|AsyncResponse.Transports.Kafka.KafkaClientLog|100%|95.6%|
|AsyncResponse.Transports.Kafka.KafkaConsumerClientAdapter|98%|92.2%|
|AsyncResponse.Transports.Kafka.KafkaConsumerClientFactory|97.5%|78.1%|
|AsyncResponse.Transports.Kafka.KafkaCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaDeadLetterPublishFailedException|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaDeadLetterTooLargeException|100%||
|AsyncResponse.Transports.Kafka.KafkaDeadLetterUnconfirmedException|100%||
|AsyncResponse.Transports.Kafka.KafkaDelivery|100%||
|AsyncResponse.Transports.Kafka.KafkaIncomingMessage|100%||
|AsyncResponse.Transports.Kafka.KafkaMessageDispatcher|98.3%|94.4%|
|AsyncResponse.Transports.Kafka.KafkaMessageLimit|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaPartitionNotAssignedException|100%||
|AsyncResponse.Transports.Kafka.KafkaProducerClientAdapter|95.8%|91%|
|AsyncResponse.Transports.Kafka.KafkaPublishResult|100%||
|AsyncResponse.Transports.Kafka.KafkaPutBackHeader|100%|91.6%|
|AsyncResponse.Transports.Kafka.KafkaRecordTooLargeException|100%||
|AsyncResponse.Transports.Kafka.KafkaReplyTargetOptions|100%||
|AsyncResponse.Transports.Kafka.KafkaReplyTargetProvider|100%|93.7%|
|AsyncResponse.Transports.Kafka.KafkaResponseIngressSubscriber|100%||
|AsyncResponse.Transports.Kafka.KafkaSubscriberOptions|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaSubscriberService|99.2%|95.6%|
|AsyncResponse.Transports.Kafka.KafkaTopicRetention|100%||
|AsyncResponse.Transports.Kafka.KafkaTransportClientDefaults|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaTransportHeader|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaTransportOptionsValidator|100%|98.2%|
|AsyncResponse.Transports.Kafka.KafkaTransportRetry|100%|80.4%|
|AsyncResponse.Transports.Kafka.KafkaTransportTopicSchema|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaWorkerSubscriber|98%|78.1%|
|AsyncResponse.Transports.Kafka.KafkaWorkerTransport|100%|97.2%|
|AsyncResponse.Transports.Kafka.QueuedKafkaMessageDispatcher|98.5%|92.3%|
|AsyncResponse.Transports.Kafka.ReleasedKafkaHandlers|100%|100%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|77.2%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.KafkaAsyncResponseTransportService<br/>CollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.MongoDB - 94.5%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.MongoDB**|**94.5%**|**85.5%**|
|AsyncResponse.Internal.MongoIndexes|100%|79.1%|
|AsyncResponse.Internal.MongoNamespaceRegistry|100%|100%|
|AsyncResponse.Internal.MongoOwnershipLedger|97.6%|100%|
|AsyncResponse.Internal.MongoTransientFaults|100%|91.3%|
|AsyncResponse.Internal.MongoWriteConcerns|100%|88%|
|AsyncResponse.Internal.NullableStandardBsonGuidSerializer|100%||
|AsyncResponse.Internal.NullableUtcBsonDateSerializer|100%||
|AsyncResponse.Internal.OpportunisticPrune|100%|84.6%|
|AsyncResponse.Internal.StandardBsonGuidSerializer|100%||
|AsyncResponse.Internal.UtcBsonDateSerializer|100%||
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DbAmbientTransaction|41.4%|25%|
|AsyncResponse.Transports.DbAttemptCount|100%|100%|
|AsyncResponse.Transports.DbClaimCutShortException|0%||
|AsyncResponse.Transports.DbClaimLimit|0%|0%|
|AsyncResponse.Transports.DbClaimLook|0%||
|AsyncResponse.Transports.DbClaimPosition|0%|0%|
|AsyncResponse.Transports.DbClaimTerms|0%|0%|
|AsyncResponse.Transports.DbCorrelationId|100%||
|AsyncResponse.Transports.DbCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.DbDeadLetterCopy|100%|25%|
|AsyncResponse.Transports.DbDeadLetterPrune|100%|100%|
|AsyncResponse.Transports.DbDeadLetterReason|100%|100%|
|AsyncResponse.Transports.DbDriverToken|0%||
|AsyncResponse.Transports.DbLateClaim|100%|100%|
|AsyncResponse.Transports.DbMessageDispatcherBase|97.7%|93.1%|
|AsyncResponse.Transports.DbOutageLog|100%|100%|
|AsyncResponse.Transports.DbOversizedMessage|0%|0%|
|AsyncResponse.Transports.DbSettlementLimits|85.7%|100%|
|AsyncResponse.Transports.DbSubscriberLog|100%|100%|
|AsyncResponse.Transports.DbTransportHeaders|100%|100%|
|AsyncResponse.Transports.MongoDB.LenientTransportHeaderSerializer|100%|96.6%|
|AsyncResponse.Transports.MongoDB.MongoDbAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.MongoDB.MongoDbBackgroundFailureContext|100%||
|AsyncResponse.Transports.MongoDB.MongoDbCorrelationIdExtractor|100%||
|AsyncResponse.Transports.MongoDB.MongoDbMessageDispatcher|100%||
|AsyncResponse.Transports.MongoDB.MongoDbReplyTargetOptions|100%||
|AsyncResponse.Transports.MongoDB.MongoDbReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.MongoDB.MongoDbResponseIngressSubscriber|100%|75%|
|AsyncResponse.Transports.MongoDB.MongoDbSubscriberOptions|100%|100%|
|AsyncResponse.Transports.MongoDB.MongoDbSubscriberService|100%|98%|
|AsyncResponse.Transports.MongoDB.MongoDbTransportDelivery|100%||
|AsyncResponse.Transports.MongoDB.MongoDbTransportOptionsValidator|100%|96%|
|AsyncResponse.Transports.MongoDB.MongoDbTransportRetry|100%||
|AsyncResponse.Transports.MongoDB.MongoDbTransportStore|98.7%|82.3%|
|AsyncResponse.Transports.MongoDB.MongoDbWorkerSubscriber|100%||
|AsyncResponse.Transports.MongoDB.MongoDbWorkerTransport|100%|85.7%|
|AsyncResponse.Transports.MongoDB.MongoTransportMessageDocument|100%||
|AsyncResponse.Transports.SettlementRetry|100%|88.8%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|77.2%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.MongoDbAsyncResponseTransportServi<br/>ceCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.NATS - 97.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.NATS**|**97.9%**|**93%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.NATS.INatsJetStreamTransport|85.7%||
|AsyncResponse.Transports.NATS.NatsAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.NATS.NatsBackgroundFailureContext|100%||
|AsyncResponse.Transports.NATS.NatsConnectionNews|100%|78.1%|
|AsyncResponse.Transports.NATS.NatsCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.NATS.NatsGivenUpConnection|100%|83.3%|
|AsyncResponse.Transports.NATS.NatsJetStreamTransportAdapter|96.3%|89.5%|
|AsyncResponse.Transports.NATS.NatsJobDelivery|100%||
|AsyncResponse.Transports.NATS.NatsMessageDispatcher|96.8%|93.9%|
|AsyncResponse.Transports.NATS.NatsOwnCancellation|100%||
|AsyncResponse.Transports.NATS.NatsPublishForbiddenException|100%||
|AsyncResponse.Transports.NATS.NatsPublishPermissions|93.9%|100%|
|AsyncResponse.Transports.NATS.NatsReplyTargetOptions|100%||
|AsyncResponse.Transports.NATS.NatsReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.NATS.NatsResponseIngressSubscriber|100%|100%|
|AsyncResponse.Transports.NATS.NatsSubscriberOptions|100%|100%|
|AsyncResponse.Transports.NATS.NatsSubscriberService|99.1%|95.2%|
|AsyncResponse.Transports.NATS.NatsTransportOptionsValidator|100%|95.9%|
|AsyncResponse.Transports.NATS.NatsTransportRetry|95.4%|94.2%|
|AsyncResponse.Transports.NATS.NatsTransportSubjectSchema|100%|100%|
|AsyncResponse.Transports.NATS.NatsTransportText|100%|93.7%|
|AsyncResponse.Transports.NATS.NatsWorkerSubscriber|100%||
|AsyncResponse.Transports.NATS.NatsWorkerTransport|100%|90.9%|
|AsyncResponse.Transports.SettlementRetry|100%|88.8%|
|AsyncResponse.Transports.StopBudget|95.2%|90%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.NatsAsyncResponseTransportServiceC<br/>ollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.PostgreSQL - 98.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.PostgreSQL**|**98.9%**|**94.5%**|
|AsyncResponse.Internal.OpportunisticPrune|100%|84.6%|
|AsyncResponse.Internal.PostgreSqlDdlGuard|99.1%|95.4%|
|AsyncResponse.Internal.PostgreSqlFormerPrimary|100%|100%|
|AsyncResponse.Internal.PostgreSqlListenConnection|94.8%|96.1%|
|AsyncResponse.Internal.PostgreSqlRelationVerifier|100%|97.9%|
|AsyncResponse.Internal.PostgreSqlTransientFaults|94.4%|87.5%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DbAmbientTransaction|95.1%|93.7%|
|AsyncResponse.Transports.DbAttemptCount|100%|100%|
|AsyncResponse.Transports.DbClaimCutShortException|100%||
|AsyncResponse.Transports.DbClaimLimit|100%|100%|
|AsyncResponse.Transports.DbClaimLook|100%||
|AsyncResponse.Transports.DbClaimPosition|100%|97.3%|
|AsyncResponse.Transports.DbClaimTerms|100%|100%|
|AsyncResponse.Transports.DbCorrelationId|100%||
|AsyncResponse.Transports.DbCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.DbDeadLetterCopy|100%|50%|
|AsyncResponse.Transports.DbDeadLetterPrune|100%|100%|
|AsyncResponse.Transports.DbDeadLetterReason|100%|100%|
|AsyncResponse.Transports.DbDriverToken|100%||
|AsyncResponse.Transports.DbLateClaim|100%|100%|
|AsyncResponse.Transports.DbMessageDispatcherBase|99.2%|95.6%|
|AsyncResponse.Transports.DbOutageLog|100%|100%|
|AsyncResponse.Transports.DbOversizedMessage|86.6%|50%|
|AsyncResponse.Transports.DbSettlementLimits|100%|100%|
|AsyncResponse.Transports.DbSubscriberLog|100%|100%|
|AsyncResponse.Transports.DbTransportHeaders|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlBackgroundFailureContext|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlCorrelationIdExtractor|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlMessageDispatcher|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlReplyTargetOptions|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlResponseIngressSubscriber|100%|87.5%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlSubscriberOptions|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlSubscriberService|98.4%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportDelivery|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportOptionsValidator|100%|96.4%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportRetry|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportStore|99%|94%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlWorkerSubscriber|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlWorkerTransport|100%|87.5%|
|AsyncResponse.Transports.SettlementRetry|100%|88.8%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|77.2%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.PostgreSqlAsyncResponseTransportSe<br/>rviceCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.RabbitMQ - 96.8%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.RabbitMQ**|**96.8%**|**92.9%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.RabbitMQ.AwaitingRabbitMqMessageDispatcher|93.9%|90.4%|
|AsyncResponse.Transports.RabbitMQ.IRabbitMqChannel|0%||
|AsyncResponse.Transports.RabbitMQ.IRabbitMqConnection|100%||
|AsyncResponse.Transports.RabbitMQ.IRabbitMqCopyPublisher|100%||
|AsyncResponse.Transports.RabbitMQ.QueuedRabbitMqMessageDispatcher|94.7%|97.3%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqAsyncResponseOptions|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqBackgroundFailureContext|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqBlock|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqBlockedException|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqBoundedClose|90.2%|50%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqChannelAdapter|97.5%|97.5%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqChannelRefusals|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqConnectionAdapter|100%|92.8%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqConnectionFactoryAdapter|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqConsumer|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqDelivery|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqDeliveryHistory|100%|97.9%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqDeliveryPump|98.3%|95.8%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqMessageDispatcher|99.5%|95%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqOptionsValidator|100%|90%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqPublisher|98%|93.7%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqPutBackHeader|100%|71.4%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqReplyTargetOptions|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqReplyTargetProvider|100%|88.2%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqResponseIngressSubscriber|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqSubscriberOptions|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqSubscriberService|99.5%|97.5%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqTopology|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqWindow|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqWorkerSubscriber|100%|90%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqWorkerTransport|100%|100%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|90.9%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.RabbitMqAsyncResponseServiceCollec<br/>tionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.Redis - 98%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.Redis**|**98%**|**92.9%**|
|AsyncResponse.Internal.RedisRefusal|100%|100%|
|AsyncResponse.Internal.RedisReplies|100%|100%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|95.1%|
|AsyncResponse.Transports.HoldRenewalPace|90.9%|66.6%|
|AsyncResponse.Transports.Redis.AwaitingRedisMessageDispatcher|100%|100%|
|AsyncResponse.Transports.Redis.IRedisStreamDatabase|75%||
|AsyncResponse.Transports.Redis.QueuedRedisMessageDispatcher|94.6%|88.6%|
|AsyncResponse.Transports.Redis.RedisAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.Redis.RedisBackgroundFailureContext|100%||
|AsyncResponse.Transports.Redis.RedisCorrelationIdExtractor|100%|92.8%|
|AsyncResponse.Transports.Redis.RedisEntryInHand|100%|100%|
|AsyncResponse.Transports.Redis.RedisMessageDispatcher|100%|96.5%|
|AsyncResponse.Transports.Redis.RedisReplyTargetOptions|100%||
|AsyncResponse.Transports.Redis.RedisReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.Redis.RedisResponseIngressSubscriber|100%||
|AsyncResponse.Transports.Redis.RedisStreamDatabaseAdapter|98.6%|91.6%|
|AsyncResponse.Transports.Redis.RedisStreamDelivery|100%||
|AsyncResponse.Transports.Redis.RedisSubscriberOptions|100%|100%|
|AsyncResponse.Transports.Redis.RedisSubscriberService|99.1%|94.1%|
|AsyncResponse.Transports.Redis.RedisTransportKeySchema|100%|100%|
|AsyncResponse.Transports.Redis.RedisTransportOptionsValidator|100%|100%|
|AsyncResponse.Transports.Redis.RedisTransportRetry|100%|100%|
|AsyncResponse.Transports.Redis.RedisWorkerSubscriber|100%||
|AsyncResponse.Transports.Redis.RedisWorkerTransport|100%|94.4%|
|AsyncResponse.Transports.SettlementRetry|100%|88.8%|
|AsyncResponse.Transports.StopBudget|42.8%|40%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|77.2%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.RedisAsyncResponseTransportService<br/>CollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.SqlServer - 97.6%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.SqlServer**|**97.6%**|**94.5%**|
|AsyncResponse.Internal.OpportunisticPrune|100%|84.6%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|AsyncResponse.Internal.SqlServerConnections|100%|100%|
|AsyncResponse.Internal.SqlServerFormerPrimary|100%|100%|
|AsyncResponse.Internal.SqlServerLargeText|72.4%|75%|
|AsyncResponse.Internal.SqlServerRelationVerifier|92.6%|94.3%|
|AsyncResponse.Internal.SqlServerTransientFaults|98.4%|100%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DbAmbientTransaction|92.6%|87.5%|
|AsyncResponse.Transports.DbAttemptCount|100%|100%|
|AsyncResponse.Transports.DbClaimCutShortException|100%||
|AsyncResponse.Transports.DbClaimLimit|100%|100%|
|AsyncResponse.Transports.DbClaimLook|100%||
|AsyncResponse.Transports.DbClaimPosition|100%|97.3%|
|AsyncResponse.Transports.DbClaimTerms|100%|100%|
|AsyncResponse.Transports.DbCorrelationId|100%||
|AsyncResponse.Transports.DbCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.DbDeadLetterCopy|100%|50%|
|AsyncResponse.Transports.DbDeadLetterPrune|100%|100%|
|AsyncResponse.Transports.DbDeadLetterReason|100%|50%|
|AsyncResponse.Transports.DbDriverToken|100%||
|AsyncResponse.Transports.DbLateClaim|100%|100%|
|AsyncResponse.Transports.DbMessageDispatcherBase|99.3%|95.3%|
|AsyncResponse.Transports.DbOutageLog|100%|100%|
|AsyncResponse.Transports.DbOversizedMessage|86.6%|50%|
|AsyncResponse.Transports.DbSettlementLimits|100%|100%|
|AsyncResponse.Transports.DbSubscriberLog|100%|100%|
|AsyncResponse.Transports.DbTransportHeaders|100%|100%|
|AsyncResponse.Transports.SettlementRetry|100%|88.8%|
|AsyncResponse.Transports.SqlServer.SqlServerAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.SqlServer.SqlServerBackgroundFailureContext|100%||
|AsyncResponse.Transports.SqlServer.SqlServerCorrelationIdExtractor|100%||
|AsyncResponse.Transports.SqlServer.SqlServerMessageDispatcher|100%||
|AsyncResponse.Transports.SqlServer.SqlServerReplyTargetOptions|100%||
|AsyncResponse.Transports.SqlServer.SqlServerReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.SqlServer.SqlServerResponseIngressSubscriber|100%|87.5%|
|AsyncResponse.Transports.SqlServer.SqlServerSubscriberOptions|100%|100%|
|AsyncResponse.Transports.SqlServer.SqlServerSubscriberService|100%|97.8%|
|AsyncResponse.Transports.SqlServer.SqlServerTransportDelivery|100%||
|AsyncResponse.Transports.SqlServer.SqlServerTransportOptionsValidator|100%|96.7%|
|AsyncResponse.Transports.SqlServer.SqlServerTransportRetry|100%||
|AsyncResponse.Transports.SqlServer.SqlServerTransportStore|97.8%|97.6%|
|AsyncResponse.Transports.SqlServer.SqlServerWorkerSubscriber|100%|100%|
|AsyncResponse.Transports.SqlServer.SqlServerWorkerTransport|100%|87.5%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|77.2%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.SqlServerAsyncResponseTransportSer<br/>viceCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.SQS - 99.1%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.SQS**|**99.1%**|**92.8%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DeliveryIntake|100%|90.9%|
|AsyncResponse.Transports.HoldRenewalPace|100%|88.8%|
|AsyncResponse.Transports.RenewalFailures|100%|100%|
|AsyncResponse.Transports.SettlementRetry|100%|88.8%|
|AsyncResponse.Transports.SQS.AwaitingSqsMessageDispatcher|100%|100%|
|AsyncResponse.Transports.SQS.QueuedSqsMessageDispatcher|98.9%|95%|
|AsyncResponse.Transports.SQS.SqsAsyncResponseOptions|100%||
|AsyncResponse.Transports.SQS.SqsBackgroundFailureContext|100%||
|AsyncResponse.Transports.SQS.SqsClientAdapter|100%|97.7%|
|AsyncResponse.Transports.SQS.SqsClientFactory|100%|64.2%|
|AsyncResponse.Transports.SQS.SqsClientResolver|100%|100%|
|AsyncResponse.Transports.SQS.SqsCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.SQS.SqsMessageDispatcher|100%|94%|
|AsyncResponse.Transports.SQS.SqsOptionsValidator|100%|95.6%|
|AsyncResponse.Transports.SQS.SqsOutboundMessage|100%||
|AsyncResponse.Transports.SQS.SqsQueueAddress|100%|87.5%|
|AsyncResponse.Transports.SQS.SqsQueueProvisioningService|98.6%|87.5%|
|AsyncResponse.Transports.SQS.SqsReceiveRequest|100%||
|AsyncResponse.Transports.SQS.SqsReplyTargetOptions|100%||
|AsyncResponse.Transports.SQS.SqsReplyTargetProvider|100%|91.6%|
|AsyncResponse.Transports.SQS.SqsResponseIngressSubscriber|100%|100%|
|AsyncResponse.Transports.SQS.SqsSubscriberOptions|100%|100%|
|AsyncResponse.Transports.SQS.SqsSubscriberService|98.7%|95.9%|
|AsyncResponse.Transports.SQS.SqsTransportDelivery|100%||
|AsyncResponse.Transports.SQS.SqsWorkerSubscriber|100%|91.6%|
|AsyncResponse.Transports.SQS.SqsWorkerTransport|100%|91.4%|
|AsyncResponse.Transports.StopBudget|100%|100%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|81.8%|
|AsyncResponse.Transports.UndrainedReports|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|78.2%|80%|
|Microsoft.Extensions.DependencyInjection.SqsAsyncResponseServiceCollectionE<br/>xtensions|100%|83.3%|

</details>
