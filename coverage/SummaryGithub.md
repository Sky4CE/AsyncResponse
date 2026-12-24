# Summary - AsyncResponse (Release / net8.0+net10.0 / unit+integration)
<details open><summary>Summary</summary>

|||
|:---|:---|
| Generated on: | 12/24/2026 - 18:09:22 |
| Coverage date: | 12/24/2026 - 17:45:08 - 12/24/2026 - 18:08:43 |
| Parser: | MultiReport (16x Cobertura) |
| Assemblies: | 27 |
| Classes: | 645 |
| Files: | 304 |
| **Line coverage:** | 97.8% (51477 of 52625) |
| Covered lines: | 51477 |
| Uncovered lines: | 1148 |
| Coverable lines: | 52625 |
| Total lines: | 107510 |
| **Branch coverage:** | 92.9% (22025 of 23695) |
| Covered branches: | 22025 |
| Total branches: | 23695 |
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
|**AsyncResponse.Channels.MongoDB**|**97.2%**|**90.8%**|
|AsyncResponse.Channels.DbAsyncResponseChannelBase|95.5%|89.7%|
|AsyncResponse.Channels.DbRecoveryStateStoreBase|98.9%|92.8%|
|AsyncResponse.Channels.MongoDB.MongoChannelMessageDocument|100%||
|AsyncResponse.Channels.MongoDB.MongoChannelSubscriberDocument|100%||
|AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseChannel|100%|90.9%|
|AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseChannelOptions|100%|95.8%|
|AsyncResponse.Channels.MongoDB.MongoDbAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.MongoDB.MongoDbChannelMessage|100%||
|AsyncResponse.Channels.MongoDB.MongoDbChannelStore|99.7%|91.2%|
|AsyncResponse.Channels.MongoDB.MongoDbRecoveryStateStore|100%||
|AsyncResponse.Channels.MongoDB.MongoRecoveryStateDocument|100%||
|AsyncResponse.Channels.StoreOutageWatch|100%|96.2%|
|AsyncResponse.Internal.MongoIndexes|100%|87.5%|
|AsyncResponse.Internal.MongoNamespaceRegistry|100%|100%|
|AsyncResponse.Internal.MongoOwnershipLedger|97.6%|100%|
|AsyncResponse.Internal.MongoTransientFaults|100%|100%|
|AsyncResponse.Internal.MongoWriteConcerns|100%|88%|
|AsyncResponse.Internal.NullableStandardBsonGuidSerializer|66.6%||
|AsyncResponse.Internal.NullableUtcBsonDateSerializer|100%||
|AsyncResponse.Internal.StandardBsonGuidSerializer|100%||
|AsyncResponse.Internal.UtcBsonDateSerializer|100%||
|Microsoft.Extensions.DependencyInjection.MongoDbAsyncResponseChannelService<br/>CollectionExtensions|100%|91.6%|

</details>
<details><summary>AsyncResponse.Channels.NATS - 97.6%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.NATS**|**97.6%**|**95.1%**|
|AsyncResponse.Channels.NATS.INatsChannelSubscription|100%||
|AsyncResponse.Channels.NATS.INatsKvStore|100%||
|AsyncResponse.Channels.NATS.INatsRawRequester|22.2%||
|AsyncResponse.Channels.NATS.INatsResponseChannelClient|75%||
|AsyncResponse.Channels.NATS.NatsAsyncResponseChannel|97.9%|94.7%|
|AsyncResponse.Channels.NATS.NatsAsyncResponseChannelOptions|100%|100%|
|AsyncResponse.Channels.NATS.NatsAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.NATS.NatsChannelHeaders|100%||
|AsyncResponse.Channels.NATS.NatsChannelText|100%|83.3%|
|AsyncResponse.Channels.NATS.NatsConsumeLoopException|100%||
|AsyncResponse.Channels.NATS.NatsForeignAnswerException|81.8%|91.6%|
|AsyncResponse.Channels.NATS.NatsGivenUpConnection|100%|83.3%|
|AsyncResponse.Channels.NATS.NatsInboundResponse|100%||
|AsyncResponse.Channels.NATS.NatsKvEntry|100%||
|AsyncResponse.Channels.NATS.NatsKvStoreAdapter|99.5%|98.1%|
|AsyncResponse.Channels.NATS.NatsPublishForbiddenException|100%||
|AsyncResponse.Channels.NATS.NatsPublishPermissions|93.9%|100%|
|AsyncResponse.Channels.NATS.NatsRawRequester|96.4%|89.3%|
|AsyncResponse.Channels.NATS.NatsRecoveryStateStore|99%|96.8%|
|AsyncResponse.Channels.NATS.NatsResponseChannelClient|96.2%|95.2%|
|AsyncResponse.Channels.NATS.NatsSubjectCapture|100%||
|AsyncResponse.Channels.NATS.NatsSubjectSchema|100%|94.4%|
|AsyncResponse.Channels.NATS.NatsSubscriptionForbiddenException|100%||
|AsyncResponse.Channels.NATS.NatsSubscriptionLimitException|100%||
|AsyncResponse.Channels.NATS.NatsSubscriptionRefusals|100%|100%|
|Microsoft.Extensions.DependencyInjection.NatsAsyncResponseChannelServiceCol<br/>lectionExtensions|100%|75%|

</details>
<details><summary>AsyncResponse.Channels.PostgreSQL - 97.8%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.PostgreSQL**|**97.8%**|**90.8%**|
|AsyncResponse.Channels.DbAsyncResponseChannelBase|96.6%|89.7%|
|AsyncResponse.Channels.DbRecoveryStateStoreBase|98.9%|92.8%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseChannel|100%|93.7%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseChannelOptions|100%|100%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.PostgreSQL.PostgreSqlChannelMessage|100%||
|AsyncResponse.Channels.PostgreSQL.PostgreSqlChannelSql|99.1%|88.5%|
|AsyncResponse.Channels.PostgreSQL.PostgreSqlRecoveryStateStore|100%||
|AsyncResponse.Channels.StoreOutageWatch|100%|96.2%|
|AsyncResponse.Internal.OpportunisticPrune|100%|85%|
|AsyncResponse.Internal.PostgreSqlDdlGuard|98.2%|92.8%|
|AsyncResponse.Internal.PostgreSqlFormerPrimary|100%|100%|
|AsyncResponse.Internal.PostgreSqlListenConnection|94.8%|96.1%|
|AsyncResponse.Internal.PostgreSqlRelationVerifier|100%|96.1%|
|AsyncResponse.Internal.PostgreSqlTransientFaults|100%|100%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|Microsoft.Extensions.DependencyInjection.PostgreSqlAsyncResponseChannelServ<br/>iceCollectionExtensions|100%|75%|

</details>
<details><summary>AsyncResponse.Channels.Redis - 98.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.Redis**|**98.9%**|**97.4%**|
|AsyncResponse.Channels.Redis.IRedisChannelSubscriber|100%||
|AsyncResponse.Channels.Redis.IRedisChannelSubscription|100%||
|AsyncResponse.Channels.Redis.RedisAsyncResponseChannel|98.4%|97.8%|
|AsyncResponse.Channels.Redis.RedisAsyncResponseOptions|100%|100%|
|AsyncResponse.Channels.Redis.RedisAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.Redis.RedisChannelMessageQueueSubscriber|93.7%|100%|
|AsyncResponse.Channels.Redis.RedisClusterNodeTable|100%|97.8%|
|AsyncResponse.Channels.Redis.RedisEndPointOutages|100%|98.6%|
|AsyncResponse.Channels.Redis.RedisKeySchema|100%|100%|
|AsyncResponse.Channels.Redis.RedisRecoveryStateStore|99.7%|96.5%|
|AsyncResponse.Internal.RedisRefusal|100%|100%|
|AsyncResponse.Internal.RedisReplies|100%|95.4%|
|Microsoft.Extensions.DependencyInjection.RedisAsyncResponseServiceCollectio<br/>nExtensions|100%|75%|

</details>
<details><summary>AsyncResponse.Channels.SqlServer - 97.5%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Channels.SqlServer**|**97.5%**|**91.7%**|
|AsyncResponse.Channels.DbAsyncResponseChannelBase|95.6%|89.7%|
|AsyncResponse.Channels.DbRecoveryStateStoreBase|98.9%|95.2%|
|AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseChannel|100%|100%|
|AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseChannelOptions|100%|100%|
|AsyncResponse.Channels.SqlServer.SqlServerAsyncResponseWaiter`1|100%||
|AsyncResponse.Channels.SqlServer.SqlServerChannelMessage|100%||
|AsyncResponse.Channels.SqlServer.SqlServerChannelSql|99.5%|90.5%|
|AsyncResponse.Channels.SqlServer.SqlServerLoginPause|100%|100%|
|AsyncResponse.Channels.SqlServer.SqlServerRecoveryStateStore|100%||
|AsyncResponse.Channels.StoreOutageWatch|100%|94.4%|
|AsyncResponse.Internal.OpportunisticPrune|100%|85%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|AsyncResponse.Internal.SqlServerFormerPrimary|100%|100%|
|AsyncResponse.Internal.SqlServerRelationVerifier|99.4%|97.4%|
|AsyncResponse.Internal.SqlServerTransientFaults|100%|100%|
|Microsoft.Extensions.DependencyInjection.SqlServerAsyncResponseChannelServi<br/>ceCollectionExtensions|100%|50%|

</details>
<details><summary>AsyncResponse.Core - 98.3%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Core**|**98.3%**|**94.3%**|
|AsyncResponse.AsyncResponseBuilder|100%||
|AsyncResponse.AsyncResponseBuilder`1|100%|100%|
|AsyncResponse.AsyncResponseBuilderBase|100%|100%|
|AsyncResponse.AsyncResponseChannelMarker|100%||
|AsyncResponse.AsyncResponseChannelOptions|100%|100%|
|AsyncResponse.AsyncResponseContextPropagation|100%|94.6%|
|AsyncResponse.AsyncResponseDiagnostics|99.5%|93.3%|
|AsyncResponse.AsyncResponseDurableFlowStoreMarker|100%|71.4%|
|AsyncResponse.AsyncResponseEnvelope`1|100%||
|AsyncResponse.AsyncResponseEnvelopeConverter`1|100%|98.9%|
|AsyncResponse.AsyncResponseEnvelopeJson|94.7%|100%|
|AsyncResponse.AsyncResponseEnvelopeOptions`1|100%|100%|
|AsyncResponse.AsyncResponseEnvelopeSchema|100%||
|AsyncResponse.AsyncResponseIngress|100%|97%|
|AsyncResponse.AsyncResponseJson|95.1%|82.1%|
|AsyncResponse.AsyncResponseJsonSerialization|100%||
|AsyncResponse.AsyncResponseOptions|100%||
|AsyncResponse.AsyncResponsePackageVersionGate|100%||
|AsyncResponse.AsyncResponsePackageVersions|100%|92.1%|
|AsyncResponse.AsyncResponseRecoveryHealthCheck|100%|95.6%|
|AsyncResponse.AsyncResponseRecoveryStats|100%||
|AsyncResponse.AsyncResponseRetry|100%|100%|
|AsyncResponse.AsyncResponseStaleRecoveryEntry|100%||
|AsyncResponse.AsyncResponseStartupValidator|100%|95.7%|
|AsyncResponse.AsyncResponseTransportMarker|100%||
|AsyncResponse.AsyncResponseTypeResolution|98.3%|90.2%|
|AsyncResponse.AsyncResponseWatchdog|100%|95.9%|
|AsyncResponse.AsyncResponseWatchdogOptions|100%|100%|
|AsyncResponse.AsyncResponseWatchdogReport|100%|100%|
|AsyncResponse.AsyncResponseWatchdogSnapshot|100%||
|AsyncResponse.AsyncResponseWatchdogState|100%|75%|
|AsyncResponse.BoundedCall|95.8%|100%|
|AsyncResponse.CallbackExpressionConverter|100%|90%|
|AsyncResponse.CallbackTargetUnresolvableException|100%||
|AsyncResponse.CallersTransaction|100%|100%|
|AsyncResponse.ChannelOutage|77.7%||
|AsyncResponse.ChannelSerialExecutor|98.6%|94.4%|
|AsyncResponse.CorrelationIdGuard|100%|100%|
|AsyncResponse.CronSchedule|98.7%|97.9%|
|AsyncResponse.CurrentReadFlowStateStore|100%||
|AsyncResponse.DeliverySlot|100%|100%|
|AsyncResponse.DeliverySlots|100%|99.1%|
|AsyncResponse.DiagnosticText|100%|98%|
|AsyncResponse.DurableAsyncResponseChannelOptions|100%||
|AsyncResponse.DurableFlowContext|97.7%|93.7%|
|AsyncResponse.DurableFlowExecutor|98.2%|93.7%|
|AsyncResponse.DurableFlowObserverLifetimeAudit|100%|93.7%|
|AsyncResponse.DurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlowRegistration|100%|83.3%|
|AsyncResponse.DurableFlowService|97.9%|100%|
|AsyncResponse.DurableFlowSuspendedException|100%||
|AsyncResponse.EngineGuardTimers|100%|100%|
|AsyncResponse.FirstUseGate|94.7%|80%|
|AsyncResponse.FlowExecutionLease|98.4%|93.3%|
|AsyncResponse.FlowJobContext|100%|100%|
|AsyncResponse.FlowLeaseContention|100%|100%|
|AsyncResponse.FlowLeaseReleases|100%|100%|
|AsyncResponse.FlowLedgerText|100%|100%|
|AsyncResponse.FlowServiceScope|100%||
|AsyncResponse.FlowStateConcurrency|100%|97.9%|
|AsyncResponse.FlowStateJson|100%|96.4%|
|AsyncResponse.FlowStateRetention|100%|100%|
|AsyncResponse.FlowStateSize|100%|100%|
|AsyncResponse.GenericServiceRegistrations|96.1%|95.4%|
|AsyncResponse.IInProcessTimerParkObserver|0%||
|AsyncResponse.InMemoryAsyncResponseChannel|95.3%|92.7%|
|AsyncResponse.InMemoryAsyncResponseOptions|100%|100%|
|AsyncResponse.InMemoryAsyncResponseWaiter`1|100%||
|AsyncResponse.InMemoryFlowStateStore|99.2%|92.3%|
|AsyncResponse.InMemoryRecoveryStateStore|97.8%|93.2%|
|AsyncResponse.InMemoryWorkerHost|100%|92.8%|
|AsyncResponse.InMemoryWorkerTransport|99.2%|94%|
|AsyncResponse.InMemoryWorkerTransportOptions|100%|100%|
|AsyncResponse.JsonSafety|94.1%|86.5%|
|AsyncResponse.LeaseTermStart|100%|100%|
|AsyncResponse.LostSubscriberCallbackDispatcher|95.1%|93.3%|
|AsyncResponse.LostSubscriberDispatchResult|100%||
|AsyncResponse.OncePerKey|100%|100%|
|AsyncResponse.PayloadRecoveryClassifier|98.1%|93.4%|
|AsyncResponse.PayloadWireType|88%|95.8%|
|AsyncResponse.PortableText|100%|100%|
|AsyncResponse.RawJsonResponse|100%|100%|
|AsyncResponse.ReadOnlyServerException|100%||
|AsyncResponse.RecoverableAsyncResponseBuilder|100%||
|AsyncResponse.RecoverableAsyncResponseBuilder`1|100%|100%|
|AsyncResponse.RecoveryCallbackFailedException|100%||
|AsyncResponse.RecoveryClassification|100%||
|AsyncResponse.RecoveryRegistrationLimit|100%|100%|
|AsyncResponse.RecoveryStateContention|100%|100%|
|AsyncResponse.RecoveryStateObservation|100%||
|AsyncResponse.ReferencedAssemblies|90.9%|83.3%|
|AsyncResponse.ReflectedFlowContract|95.5%|88.1%|
|AsyncResponse.ReflectionCallDtoGuard|100%|100%|
|AsyncResponse.ReflectionExtensions|100%|96%|
|AsyncResponse.RemoteStackTrace|100%|100%|
|AsyncResponse.SafeLog|100%||
|AsyncResponse.ScheduledFlowOptions|100%||
|AsyncResponse.ScheduledFlowRegistration|100%||
|AsyncResponse.ScheduledFlowService|100%|96.3%|
|AsyncResponse.SerialExecutorRegistry|99.3%|97.3%|
|AsyncResponse.ShutdownBudgetValidator|100%|100%|
|AsyncResponse.StopTimeReports|92.3%|100%|
|AsyncResponse.Throttle|100%|83.3%|
|AsyncResponse.TypeNameIdentity|100%|95.6%|
|AsyncResponse.UnknownRegistrationMembers|100%|90%|
|AsyncResponse.UnresolvableTypeNames|95%|75%|
|AsyncResponse.ValueTupleGuard|98%|83.7%|
|AsyncResponse.WorkerJobExecutor|100%|96.6%|
|AsyncResponse.WorkerJobScope|100%|100%|
|AsyncResponse.WorkerJobSkewScope|100%|100%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseCallbackAllowList|100%|87.5%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseCallbackAuthorization<br/>Extensions|100%||
|Microsoft.Extensions.DependencyInjection.AsyncResponseCoreServiceCollection<br/>Extensions|100%|90.9%|
|Microsoft.Extensions.DependencyInjection.AsyncResponseHealthCheckExtensions|100%||
|Microsoft.Extensions.DependencyInjection.AsyncResponseRegistrationBuilder|100%||
|Microsoft.Extensions.Logging.AsyncResponseLoggerExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.Cosmos - 95.1%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.Cosmos**|**95.1%**|**91.8%**|
|AsyncResponse.DurableFlows.Cosmos.CosmosDurableFlowOptions|100%|93.7%|
|AsyncResponse.DurableFlows.Cosmos.CosmosFlowStateDocument|100%||
|AsyncResponse.DurableFlows.Cosmos.CosmosFlowStateStore|99.7%|95.2%|
|AsyncResponse.DurableFlows.Cosmos.CosmosLeaseProjection|100%||
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|81.1%|83.3%|
|Microsoft.Extensions.DependencyInjection.CosmosDurableFlowServiceCollection<br/>Extensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.DynamoDB - 93.7%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.DynamoDB**|**93.7%**|**89.8%**|
|AsyncResponse.DurableFlows.DynamoDB.DynamoDbDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.DynamoDB.DynamoDbFlowStateStore|100%|93.9%|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|81.1%|83.3%|
|Microsoft.Extensions.DependencyInjection.DynamoDbDurableFlowServiceCollecti<br/>onExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.EFCore - 92.4%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.EFCore**|**92.4%**|**84%**|
|AsyncResponse.DurableFlows.EFCore.DurableFlowStateRecord|100%||
|AsyncResponse.DurableFlows.EFCore.EFCoreDurableFlowModelBuilderExtensions|100%|100%|
|AsyncResponse.DurableFlows.EFCore.EFCoreDurableFlowOptions|100%||
|AsyncResponse.DurableFlows.EFCore.EFCoreFlowStateStore`1|92.5%|89%|
|AsyncResponse.DurableFlows.EFCore.FlowIdCollationRules|100%|91.6%|
|AsyncResponse.DurableFlows.EFCore.LedgerColumnRules|100%|83.3%|
|AsyncResponse.DurableFlows.EFCore.ServerRules|91%|56.8%|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|89.2%|91.2%|
|Microsoft.Extensions.DependencyInjection.EFCoreDurableFlowServiceCollection<br/>Extensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.MongoDB - 95.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.MongoDB**|**95.2%**|**91.4%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|81.1%|83.3%|
|AsyncResponse.DurableFlows.MongoDB.MongoDbDurableFlowOptions|100%|91.6%|
|AsyncResponse.DurableFlows.MongoDB.MongoDbFlowStateStore|99.7%|95.5%|
|AsyncResponse.DurableFlows.MongoDB.MongoFlowStateDocument|100%||
|AsyncResponse.DurableFlows.MongoDB.RevisionBsonSerializer|100%||
|AsyncResponse.Internal.MongoNamespaceRegistry|100%|100%|
|AsyncResponse.Internal.MongoOwnershipLedger|97.6%|100%|
|AsyncResponse.Internal.MongoWriteConcerns|100%|88%|
|AsyncResponse.Internal.NullableUtcBsonDateSerializer|100%||
|AsyncResponse.Internal.UtcBsonDateSerializer|100%||
|Microsoft.Extensions.DependencyInjection.MongoDurableFlowServiceCollectionE<br/>xtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.MySql - 98.6%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.MySql**|**98.6%**|**87.9%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|98.3%|88.5%|
|AsyncResponse.DurableFlows.MySql.MySqlDurableFlowOptions|100%|83.3%|
|AsyncResponse.DurableFlows.MySql.MySqlFlowStateStore|98.5%|89.2%|
|AsyncResponse.DurableFlows.MySql.MySqlFormerPrimary|100%|68.7%|
|Microsoft.Extensions.DependencyInjection.MySqlDurableFlowServiceCollectionE<br/>xtensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.Oracle - 95.3%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.Oracle**|**95.3%**|**86.5%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|93.5%|86.8%|
|AsyncResponse.DurableFlows.Internal.ExpiryIndexUpkeep|100%|66.6%|
|AsyncResponse.DurableFlows.Oracle.OracleDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.Oracle.OracleFlowStateStore|96.9%|87.8%|
|AsyncResponse.DurableFlows.Oracle.OracleFormerPrimary|35.2%|75%|
|Microsoft.Extensions.DependencyInjection.OracleDurableFlowServiceCollection<br/>Extensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.PostgreSQL - 98.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.PostgreSQL**|**98.2%**|**92.9%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|94%|85.9%|
|AsyncResponse.DurableFlows.Internal.ExpiryIndexUpkeep|100%|91.6%|
|AsyncResponse.DurableFlows.PostgreSQL.PostgreSqlDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.PostgreSQL.PostgreSqlFlowStateStore|98.8%|93%|
|AsyncResponse.Internal.PostgreSqlDdlGuard|99.1%|97.6%|
|AsyncResponse.Internal.PostgreSqlFormerPrimary|100%|100%|
|AsyncResponse.Internal.PostgreSqlRelationVerifier|100%|96.9%|
|Microsoft.Extensions.DependencyInjection.PostgreSqlDurableFlowServiceCollec<br/>tionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.DurableFlows.Sqlite - 95.5%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.Sqlite**|**95.5%**|**89%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|88.7%|84.2%|
|AsyncResponse.DurableFlows.Sqlite.SqliteDurableFlowOptions|100%|100%|
|AsyncResponse.DurableFlows.Sqlite.SqliteFlowStateStore|99.3%|91.8%|
|Microsoft.Extensions.DependencyInjection.SqliteDurableFlowServiceCollection<br/>Extensions|100%||

</details>
<details><summary>AsyncResponse.DurableFlows.SqlServer - 92.4%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.DurableFlows.SqlServer**|**92.4%**|**90.6%**|
|AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared|98.3%|89.4%|
|AsyncResponse.DurableFlows.Internal.ExpiryIndexUpkeep|100%|83.3%|
|AsyncResponse.DurableFlows.SqlServer.SqlServerDurableFlowOptions|100%||
|AsyncResponse.DurableFlows.SqlServer.SqlServerFlowStateStore|95.8%|91.4%|
|AsyncResponse.Internal.SqlServerFormerPrimary|100%|100%|
|AsyncResponse.Internal.SqlServerRelationVerifier|83.7%|90.9%|
|Microsoft.Extensions.DependencyInjection.SqlServerDurableFlowServiceCollect<br/>ionExtensions|100%||

</details>
<details><summary>AsyncResponse.Testing - 98%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Testing**|**98%**|**92.7%**|
|AsyncResponse.Testing.AsyncResponseTestHarness|97.3%|91.4%|
|AsyncResponse.Testing.AsyncResponseTestHarnessOptions|100%||
|AsyncResponse.Testing.FlowProbe|99.1%|93.5%|
|AsyncResponse.Testing.FlowProbeEvent|100%||
|AsyncResponse.Testing.FlowRunHandle|95.6%|85%|
|AsyncResponse.Testing.FlowTestHarness|95.9%|91.6%|
|AsyncResponse.Testing.SimulatedCrashException|100%|100%|
|AsyncResponse.Testing.VirtualTimeProvider|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.AzureServiceBus - 98.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.AzureServiceBus**|**98.9%**|**94.7%**|
|AsyncResponse.Transports.AzureServiceBus.AwaitingAzureServiceBusMessageDisp<br/>atcher|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusAsyncResponseOption<br/>s|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusBackgroundFailureCo<br/>ntext|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusClientAdapter|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusClientResolver|100%|66.6%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusCorrelationIdExtrac<br/>tor|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusMessageDispatcher|100%|97%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusOptionsValidator|100%|95.8%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusOutboundMessage|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusReceiverAdapter|95.6%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusReplyTargetOptions|100%||
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusResponseIngressSubs<br/>criber|100%|75%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusRetryHold|100%|96.8%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusSenderAdapter|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusSubscriberOptions|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusSubscriberService|97.4%|96.8%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusTransportDelivery|100%|100%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusWorkerSubscriber|100%|83.3%|
|AsyncResponse.Transports.AzureServiceBus.AzureServiceBusWorkerTransport|100%|84%|
|AsyncResponse.Transports.AzureServiceBus.QueuedAzureServiceBusMessageDispat<br/>cher|98.9%|94.4%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DeliveryIntake|100%|100%|
|AsyncResponse.Transports.HoldRenewalPace|100%|88.8%|
|AsyncResponse.Transports.RenewalFailures|100%|100%|
|AsyncResponse.Transports.StopBudget|100%|90%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|100%|
|AsyncResponse.Transports.UndrainedReports|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.AzureServiceBusAsyncResponseServic<br/>eCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.GooglePubSub - 99.4%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.GooglePubSub**|**99.4%**|**93.8%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.GooglePubSub.AwaitingGooglePubSubMessageDispatcher|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubAsyncResponseOptions|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubBackgroundFailureContext|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubMessageDispatcher|100%|96.4%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubOptionsValidator|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubPublisherClientAdapter|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubReplyTargetOptions|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubResponseIngressSubscriber|100%|50%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubSubscriberClientAdapter|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubSubscriberOptions|100%|100%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubSubscriberService|99%|86.2%|
|AsyncResponse.Transports.GooglePubSub.GooglePubSubWorkerSubscriber|100%||
|AsyncResponse.Transports.GooglePubSub.GooglePubSubWorkerTransport|99.2%|97%|
|AsyncResponse.Transports.GooglePubSub.PullWatch|100%|96.1%|
|AsyncResponse.Transports.GooglePubSub.QueuedGooglePubSubMessageDispatcher|98.6%|93.3%|
|AsyncResponse.Transports.GooglePubSub.RefusedPullInterceptor|100%|87.5%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|87.5%|
|AsyncResponse.Transports.UndrainedReports|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.GooglePubSubAsyncResponseServiceCo<br/>llectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.Kafka - 98.3%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.Kafka**|**98.3%**|**95.6%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.Kafka.AwaitingKafkaMessageDispatcher|96.9%|95.1%|
|AsyncResponse.Transports.Kafka.ChannelRefusals|100%|100%|
|AsyncResponse.Transports.Kafka.IKafkaConsumerClient|75%||
|AsyncResponse.Transports.Kafka.KafkaAssignmentGenerations|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.Kafka.KafkaBackgroundFailureContext|100%||
|AsyncResponse.Transports.Kafka.KafkaConsumerClientAdapter|100%|96.6%|
|AsyncResponse.Transports.Kafka.KafkaConsumerClientFactory|95.5%|75%|
|AsyncResponse.Transports.Kafka.KafkaCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaDeadLetterPublishFailedException|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaDeadLetterTooLargeException|100%||
|AsyncResponse.Transports.Kafka.KafkaDeadLetterUnconfirmedException|100%||
|AsyncResponse.Transports.Kafka.KafkaDelivery|100%||
|AsyncResponse.Transports.Kafka.KafkaIncomingMessage|100%||
|AsyncResponse.Transports.Kafka.KafkaMessageDispatcher|98.4%|96%|
|AsyncResponse.Transports.Kafka.KafkaPartitionNotAssignedException|100%||
|AsyncResponse.Transports.Kafka.KafkaProducerClientAdapter|95.1%|95.4%|
|AsyncResponse.Transports.Kafka.KafkaPublishResult|100%||
|AsyncResponse.Transports.Kafka.KafkaPutBackHeader|100%|91.6%|
|AsyncResponse.Transports.Kafka.KafkaRecordTooLargeException|100%||
|AsyncResponse.Transports.Kafka.KafkaReplyTargetOptions|100%||
|AsyncResponse.Transports.Kafka.KafkaReplyTargetProvider|100%|93.7%|
|AsyncResponse.Transports.Kafka.KafkaResponseIngressSubscriber|100%||
|AsyncResponse.Transports.Kafka.KafkaSubscriberOptions|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaSubscriberService|99.1%|94.7%|
|AsyncResponse.Transports.Kafka.KafkaTransportClientDefaults|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaTransportHeader|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaTransportOptionsValidator|100%|99%|
|AsyncResponse.Transports.Kafka.KafkaTransportRetry|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaTransportTopicSchema|100%|100%|
|AsyncResponse.Transports.Kafka.KafkaWorkerSubscriber|100%||
|AsyncResponse.Transports.Kafka.KafkaWorkerTransport|100%|97.2%|
|AsyncResponse.Transports.Kafka.QueuedKafkaMessageDispatcher|98.5%|93.3%|
|AsyncResponse.Transports.Kafka.ReleasedKafkaHandlers|100%|100%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.KafkaAsyncResponseTransportService<br/>CollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.MongoDB - 98.3%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.MongoDB**|**98.3%**|**89.9%**|
|AsyncResponse.Internal.MongoIndexes|100%|79.1%|
|AsyncResponse.Internal.MongoNamespaceRegistry|100%|100%|
|AsyncResponse.Internal.MongoOwnershipLedger|97.6%|100%|
|AsyncResponse.Internal.MongoTransientFaults|100%|91.3%|
|AsyncResponse.Internal.MongoWriteConcerns|100%|88%|
|AsyncResponse.Internal.NullableStandardBsonGuidSerializer|100%||
|AsyncResponse.Internal.NullableUtcBsonDateSerializer|100%||
|AsyncResponse.Internal.OpportunisticPrune|100%|80%|
|AsyncResponse.Internal.StandardBsonGuidSerializer|100%||
|AsyncResponse.Internal.UtcBsonDateSerializer|100%||
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DbAmbientTransaction|41.4%|25%|
|AsyncResponse.Transports.DbAttemptCount|100%|100%|
|AsyncResponse.Transports.DbCorrelationId|100%||
|AsyncResponse.Transports.DbCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.DbDeadLetterCopy|100%|25%|
|AsyncResponse.Transports.DbDeadLetterPrune|100%|100%|
|AsyncResponse.Transports.DbDeadLetterReason|100%|100%|
|AsyncResponse.Transports.DbDriverToken|0%||
|AsyncResponse.Transports.DbLateClaim|100%|100%|
|AsyncResponse.Transports.DbMessageDispatcherBase|99.2%|95.5%|
|AsyncResponse.Transports.DbSettlementLimits|85.7%|100%|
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
|AsyncResponse.Transports.MongoDB.MongoDbSubscriberService|100%|97.2%|
|AsyncResponse.Transports.MongoDB.MongoDbTransportDelivery|100%||
|AsyncResponse.Transports.MongoDB.MongoDbTransportOptionsValidator|100%|96%|
|AsyncResponse.Transports.MongoDB.MongoDbTransportRetry|100%||
|AsyncResponse.Transports.MongoDB.MongoDbTransportStore|99.8%|82.9%|
|AsyncResponse.Transports.MongoDB.MongoDbWorkerSubscriber|100%||
|AsyncResponse.Transports.MongoDB.MongoDbWorkerTransport|100%|64.2%|
|AsyncResponse.Transports.MongoDB.MongoTransportMessageDocument|100%||
|AsyncResponse.Transports.SettlementRetry|100%|93.7%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|87.5%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.MongoDbAsyncResponseTransportServi<br/>ceCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.NATS - 98.1%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.NATS**|**98.1%**|**93.4%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.NATS.INatsJetStreamTransport|71.4%||
|AsyncResponse.Transports.NATS.NatsAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.NATS.NatsBackgroundFailureContext|100%||
|AsyncResponse.Transports.NATS.NatsCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.NATS.NatsGivenUpConnection|100%|66.6%|
|AsyncResponse.Transports.NATS.NatsJetStreamTransportAdapter|96.1%|88.3%|
|AsyncResponse.Transports.NATS.NatsJobDelivery|100%||
|AsyncResponse.Transports.NATS.NatsMessageDispatcher|98.8%|97.7%|
|AsyncResponse.Transports.NATS.NatsPublishForbiddenException|100%||
|AsyncResponse.Transports.NATS.NatsPublishPermissions|69.6%|100%|
|AsyncResponse.Transports.NATS.NatsReplyTargetOptions|100%||
|AsyncResponse.Transports.NATS.NatsReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.NATS.NatsResponseIngressSubscriber|100%|50%|
|AsyncResponse.Transports.NATS.NatsSubscriberOptions|100%|100%|
|AsyncResponse.Transports.NATS.NatsSubscriberService|98.8%|94.6%|
|AsyncResponse.Transports.NATS.NatsTransportOptionsValidator|100%|95.9%|
|AsyncResponse.Transports.NATS.NatsTransportRetry|100%|96.8%|
|AsyncResponse.Transports.NATS.NatsTransportSubjectSchema|100%|100%|
|AsyncResponse.Transports.NATS.NatsTransportText|100%|93.7%|
|AsyncResponse.Transports.NATS.NatsWorkerSubscriber|100%||
|AsyncResponse.Transports.NATS.NatsWorkerTransport|100%|72.7%|
|AsyncResponse.Transports.SettlementRetry|100%|87.5%|
|AsyncResponse.Transports.StopBudget|95.2%|90%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.NatsAsyncResponseTransportServiceC<br/>ollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.PostgreSQL - 99%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.PostgreSQL**|**99%**|**95%**|
|AsyncResponse.Internal.OpportunisticPrune|100%|80%|
|AsyncResponse.Internal.PostgreSqlDdlGuard|99.1%|97.6%|
|AsyncResponse.Internal.PostgreSqlFormerPrimary|100%|100%|
|AsyncResponse.Internal.PostgreSqlListenConnection|94.8%|96.1%|
|AsyncResponse.Internal.PostgreSqlRelationVerifier|100%|96.1%|
|AsyncResponse.Internal.PostgreSqlTransientFaults|94.4%|87.5%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DbAmbientTransaction|95.1%|93.7%|
|AsyncResponse.Transports.DbAttemptCount|100%|100%|
|AsyncResponse.Transports.DbCorrelationId|100%||
|AsyncResponse.Transports.DbCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.DbDeadLetterCopy|100%|50%|
|AsyncResponse.Transports.DbDeadLetterPrune|100%|100%|
|AsyncResponse.Transports.DbDeadLetterReason|100%|100%|
|AsyncResponse.Transports.DbDriverToken|100%||
|AsyncResponse.Transports.DbLateClaim|100%|100%|
|AsyncResponse.Transports.DbMessageDispatcherBase|99.2%|95.8%|
|AsyncResponse.Transports.DbSettlementLimits|100%|100%|
|AsyncResponse.Transports.DbTransportHeaders|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlBackgroundFailureContext|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlCorrelationIdExtractor|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlMessageDispatcher|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlReplyTargetOptions|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlResponseIngressSubscriber|100%|75%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlSubscriberOptions|100%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlSubscriberService|98.2%|100%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportDelivery|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportOptionsValidator|100%|96.4%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportRetry|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlTransportStore|98.4%|97%|
|AsyncResponse.Transports.PostgreSQL.PostgreSqlWorkerSubscriber|100%||
|AsyncResponse.Transports.PostgreSQL.PostgreSqlWorkerTransport|100%|68.7%|
|AsyncResponse.Transports.SettlementRetry|100%|93.7%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|87.5%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.PostgreSqlAsyncResponseTransportSe<br/>rviceCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.RabbitMQ - 97.8%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.RabbitMQ**|**97.8%**|**93.7%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.RabbitMQ.AwaitingRabbitMqMessageDispatcher|95%|91.1%|
|AsyncResponse.Transports.RabbitMQ.IRabbitMqConnection|100%||
|AsyncResponse.Transports.RabbitMQ.IRabbitMqCopyPublisher|100%||
|AsyncResponse.Transports.RabbitMQ.QueuedRabbitMqMessageDispatcher|98.3%|98.9%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqAsyncResponseOptions|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqBackgroundFailureContext|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqBlock|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqBlockedException|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqBoundedClose|90.2%|50%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqChannelAdapter|96.7%|90%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqChannelRefusals|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqConnectionAdapter|100%|92.8%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqConnectionFactoryAdapter|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqConsumer|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqDelivery|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqDeliveryHistory|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqDeliveryPump|98.8%|92.3%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqMessageDispatcher|99.4%|94.8%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqOptionsValidator|100%|90%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqPublisher|98%|93.7%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqReplyTargetOptions|100%||
|AsyncResponse.Transports.RabbitMQ.RabbitMqReplyTargetProvider|100%|88.2%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqResponseIngressSubscriber|100%|75%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqSubscriberOptions|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqSubscriberService|98%|96.4%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqTopology|100%|100%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqWorkerSubscriber|100%|80%|
|AsyncResponse.Transports.RabbitMQ.RabbitMqWorkerTransport|100%|100%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.RabbitMqAsyncResponseServiceCollec<br/>tionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.Redis - 98%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.Redis**|**98%**|**93.6%**|
|AsyncResponse.Internal.RedisRefusal|100%|100%|
|AsyncResponse.Internal.RedisReplies|100%|100%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|95.1%|
|AsyncResponse.Transports.HoldRenewalPace|90.9%|66.6%|
|AsyncResponse.Transports.Redis.AwaitingRedisMessageDispatcher|100%|100%|
|AsyncResponse.Transports.Redis.IRedisStreamDatabase|71.4%||
|AsyncResponse.Transports.Redis.QueuedRedisMessageDispatcher|94.6%|88.6%|
|AsyncResponse.Transports.Redis.RedisAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.Redis.RedisBackgroundFailureContext|100%||
|AsyncResponse.Transports.Redis.RedisCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.Redis.RedisEntryInHand|98.4%|97%|
|AsyncResponse.Transports.Redis.RedisMessageDispatcher|100%|96.8%|
|AsyncResponse.Transports.Redis.RedisReplyTargetOptions|100%||
|AsyncResponse.Transports.Redis.RedisReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.Redis.RedisResponseIngressSubscriber|100%||
|AsyncResponse.Transports.Redis.RedisStreamDatabaseAdapter|98.5%|93.7%|
|AsyncResponse.Transports.Redis.RedisStreamDelivery|100%||
|AsyncResponse.Transports.Redis.RedisSubscriberOptions|100%|100%|
|AsyncResponse.Transports.Redis.RedisSubscriberService|98.9%|94.3%|
|AsyncResponse.Transports.Redis.RedisTransportKeySchema|100%|100%|
|AsyncResponse.Transports.Redis.RedisTransportOptionsValidator|100%|100%|
|AsyncResponse.Transports.Redis.RedisTransportRetry|100%|100%|
|AsyncResponse.Transports.Redis.RedisWorkerSubscriber|100%||
|AsyncResponse.Transports.Redis.RedisWorkerTransport|100%|94.4%|
|AsyncResponse.Transports.SettlementRetry|100%|93.7%|
|AsyncResponse.Transports.StopBudget|42.8%|40%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|87.5%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.RedisAsyncResponseTransportService<br/>CollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.SqlServer - 97.9%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.SqlServer**|**97.9%**|**94.2%**|
|AsyncResponse.Internal.OpportunisticPrune|100%|80%|
|AsyncResponse.Internal.RelationalNamePlan|100%|100%|
|AsyncResponse.Internal.SqlServerFormerPrimary|100%|100%|
|AsyncResponse.Internal.SqlServerRelationVerifier|91.7%|93.1%|
|AsyncResponse.Internal.SqlServerTransientFaults|98.4%|100%|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DbAmbientTransaction|95.1%|93.7%|
|AsyncResponse.Transports.DbAttemptCount|100%|100%|
|AsyncResponse.Transports.DbCorrelationId|100%||
|AsyncResponse.Transports.DbCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.DbDeadLetterCopy|100%|50%|
|AsyncResponse.Transports.DbDeadLetterPrune|100%|100%|
|AsyncResponse.Transports.DbDeadLetterReason|100%|50%|
|AsyncResponse.Transports.DbDriverToken|100%||
|AsyncResponse.Transports.DbLateClaim|100%|100%|
|AsyncResponse.Transports.DbMessageDispatcherBase|99.1%|94.7%|
|AsyncResponse.Transports.DbSettlementLimits|100%|100%|
|AsyncResponse.Transports.DbTransportHeaders|100%|100%|
|AsyncResponse.Transports.SettlementRetry|100%|93.7%|
|AsyncResponse.Transports.SqlServer.SqlServerAsyncResponseTransportOptions|100%||
|AsyncResponse.Transports.SqlServer.SqlServerBackgroundFailureContext|100%||
|AsyncResponse.Transports.SqlServer.SqlServerCorrelationIdExtractor|100%||
|AsyncResponse.Transports.SqlServer.SqlServerMessageDispatcher|100%||
|AsyncResponse.Transports.SqlServer.SqlServerReplyTargetOptions|100%||
|AsyncResponse.Transports.SqlServer.SqlServerReplyTargetProvider|100%|100%|
|AsyncResponse.Transports.SqlServer.SqlServerResponseIngressSubscriber|100%|75%|
|AsyncResponse.Transports.SqlServer.SqlServerSubscriberOptions|100%|100%|
|AsyncResponse.Transports.SqlServer.SqlServerSubscriberService|100%|96.4%|
|AsyncResponse.Transports.SqlServer.SqlServerTransportDelivery|100%||
|AsyncResponse.Transports.SqlServer.SqlServerTransportOptionsValidator|100%|96.7%|
|AsyncResponse.Transports.SqlServer.SqlServerTransportRetry|100%||
|AsyncResponse.Transports.SqlServer.SqlServerTransportStore|97.5%|97.6%|
|AsyncResponse.Transports.SqlServer.SqlServerWorkerSubscriber|100%||
|AsyncResponse.Transports.SqlServer.SqlServerWorkerTransport|100%|68.7%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|87.5%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.SqlServerAsyncResponseTransportSer<br/>viceCollectionExtensions|100%|100%|

</details>
<details><summary>AsyncResponse.Transports.SQS - 99.3%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**AsyncResponse.Transports.SQS**|**99.3%**|**92.9%**|
|AsyncResponse.Transports.CorrelationIdJsonPaths|99.1%|93.5%|
|AsyncResponse.Transports.DeliveryIntake|100%|100%|
|AsyncResponse.Transports.HoldRenewalPace|100%|88.8%|
|AsyncResponse.Transports.RenewalFailures|100%|100%|
|AsyncResponse.Transports.SQS.AwaitingSqsMessageDispatcher|100%|100%|
|AsyncResponse.Transports.SQS.QueuedSqsMessageDispatcher|98.9%|95%|
|AsyncResponse.Transports.SQS.SqsAsyncResponseOptions|100%||
|AsyncResponse.Transports.SQS.SqsBackgroundFailureContext|100%||
|AsyncResponse.Transports.SQS.SqsClientAdapter|100%|97.5%|
|AsyncResponse.Transports.SQS.SqsClientFactory|100%|64.2%|
|AsyncResponse.Transports.SQS.SqsClientResolver|100%|100%|
|AsyncResponse.Transports.SQS.SqsCorrelationIdExtractor|100%|100%|
|AsyncResponse.Transports.SQS.SqsMessageDispatcher|100%|95%|
|AsyncResponse.Transports.SQS.SqsOptionsValidator|100%|95.6%|
|AsyncResponse.Transports.SQS.SqsOutboundMessage|100%||
|AsyncResponse.Transports.SQS.SqsQueueAddress|100%|87.5%|
|AsyncResponse.Transports.SQS.SqsQueueProvisioningService|98.5%|87.5%|
|AsyncResponse.Transports.SQS.SqsReceiveRequest|100%||
|AsyncResponse.Transports.SQS.SqsReplyTargetOptions|100%||
|AsyncResponse.Transports.SQS.SqsReplyTargetProvider|100%|91.6%|
|AsyncResponse.Transports.SQS.SqsResponseIngressSubscriber|100%|75%|
|AsyncResponse.Transports.SQS.SqsSubscriberOptions|100%|100%|
|AsyncResponse.Transports.SQS.SqsSubscriberService|98%|96.8%|
|AsyncResponse.Transports.SQS.SqsTransportDelivery|100%||
|AsyncResponse.Transports.SQS.SqsWorkerSubscriber|100%|91.6%|
|AsyncResponse.Transports.SQS.SqsWorkerTransport|100%|88.6%|
|AsyncResponse.Transports.StopBudget|100%|90%|
|AsyncResponse.Transports.SubscriberSupervisor|100%|100%|
|AsyncResponse.Transports.UndrainedReports|100%|100%|
|AsyncResponse.Transports.WorkerIntakeGate|100%|100%|
|Microsoft.Extensions.DependencyInjection.SqsAsyncResponseServiceCollectionE<br/>xtensions|100%|100%|

</details>
