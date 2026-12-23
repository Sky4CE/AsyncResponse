using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the DynamoDB durable-flow store: a checkpoint the AWS SDK sends twice, a table the store
/// cannot use at host start, and a table it has created a moment ago.
/// </summary>
public sealed class Round69DynamoDbStoreTests
{
    private const string FlowId = "flow";
    private const string LeaseId = "mine";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ------------------------------------------------------- a checkpoint the SDK sends twice

    /// <summary>
    /// The service applies the write, its answer is lost, and the SDK sends the same conditional write
    /// again. The copy fails its own condition. Read as a lost race, that ended the execution after the
    /// step was marked as waiting and before its request was sent: the next one waited for an answer
    /// nobody had been asked for, seven days by default.
    /// </summary>
    [Theory]
    [InlineData(LeaseId)]
    [InlineData(null)]
    public async Task ACheckpointWhoseAnswerWasLost_IsReportedAsWritten(string? leaseId)
    {
        using var table = new OneItemTable { Revision = 5, LeaseId = LeaseId };
        using var client = table.CreateClient();
        using var store = Store(client);

        var written = await store.TryUpdateAsync(FlowId, Ledger(revision: 6), expectedRevision: 5, TimeSpan.FromHours(1), leaseId);

        Assert.Equal(6, table.Revision);
        Assert.Equal(["UpdateItem", "UpdateItem"], table.ItemRequests); // sent twice, and recognised without a read
        Assert.True(written, "the store reported its own stored checkpoint as a lost race");
    }

    public enum LedgerMeanwhile
    {
        LeaseTakenOver,
        AdvancedByRecovery,
        Deleted
    }

    /// <summary>
    /// The write was applied here too, but this execution must not go on from it: another worker holds
    /// the run, or the ledger has moved past what this one knows, or it is gone.
    /// </summary>
    [Theory]
    [InlineData(LedgerMeanwhile.LeaseTakenOver)]
    [InlineData(LedgerMeanwhile.AdvancedByRecovery)]
    [InlineData(LedgerMeanwhile.Deleted)]
    public async Task ACheckpointWhoseAnswerWasLost_IsALostRace_WhenTheLedgerMovedOnBeforeTheCopy(LedgerMeanwhile meanwhile)
    {
        using var table = new OneItemTable { Revision = 5, LeaseId = LeaseId };
        table.BeforeTheCopy = () =>
        {
            switch (meanwhile)
            {
                case LedgerMeanwhile.LeaseTakenOver:
                    table.LeaseId = "another-worker";
                    break;
                case LedgerMeanwhile.AdvancedByRecovery:
                    table.Revision = 7;
                    table.StateJson = "{\"by\":\"recovery\"}";
                    break;
                default:
                    table.Exists = false;
                    break;
            }
        };
        using var client = table.CreateClient();
        using var store = Store(client);

        Assert.False(await store.TryUpdateAsync(FlowId, Ledger(revision: 6), expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.Equal(2, table.ItemRequests.Count);
    }

    /// <summary>
    /// The SDK does not say that it repeated a request, so a caller that offers the stored ledger again is
    /// answered like the SDK's copy. It asks for what is there; nothing is written over anything.
    /// </summary>
    [Fact]
    public async Task TheLedgerTheItemAlreadyHolds_CountsAsWritten()
    {
        using var table = new OneItemTable { Revision = 5, LeaseId = LeaseId };
        using var client = table.CreateClient();
        using var store = Store(client);
        var ledger = Ledger(revision: 6);

        Assert.True(await store.TryUpdateAsync(FlowId, ledger, expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.True(await store.TryUpdateAsync(FlowId, ledger, expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));

        ledger.LastMessage = "another write";
        Assert.False(await store.TryUpdateAsync(FlowId, ledger, expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.DoesNotContain("another write", table.StateJson, StringComparison.Ordinal);
    }

    /// <summary>The lost race the condition is there for: the revision this write wants is taken, by somebody else's ledger.</summary>
    [Fact]
    public async Task ACheckpointRefusedForAnotherWritersLedger_IsALostRace()
    {
        using var table = new OneItemTable { Revision = 6, LeaseId = LeaseId, StateJson = "{\"by\":\"recovery\"}" };
        using var client = table.CreateClient();
        using var store = Store(client);

        Assert.False(await store.TryUpdateAsync(FlowId, Ledger(revision: 6), expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.Equal("{\"by\":\"recovery\"}", table.StateJson);
        Assert.Single(table.ItemRequests);
    }

    // ------------------------------------------------------------------ a wrong table at host start

    public enum WrongTable
    {
        Missing,
        OtherKey,
        SortKey,
        NoTimeToLive,
        TimeToLiveOnAnotherAttribute
    }

    /// <summary>
    /// The starter publishes first and tolerates store faults, so on a table the store refuses every
    /// start was accepted and its job went to the dead-letter queue. The deploy has to see it.
    /// </summary>
    [Theory]
    [InlineData(WrongTable.Missing, false, "does not exist")]
    [InlineData(WrongTable.OtherKey, false, "partition key named 'flow_id'")]
    [InlineData(WrongTable.OtherKey, true, "partition key named 'flow_id'")]
    [InlineData(WrongTable.SortKey, true, "no sort key")]
    [InlineData(WrongTable.NoTimeToLive, false, "does not have TTL enabled")]
    [InlineData(WrongTable.TimeToLiveOnAnotherAttribute, false, "'other_expiry'")]
    [InlineData(WrongTable.TimeToLiveOnAnotherAttribute, true, "'other_expiry'")]
    public async Task ATableTheStoreRefuses_FailsTheHostStart(WrongTable wrong, bool autoCreateTable, string reason)
    {
        var client = Table(wrong switch
        {
            WrongTable.OtherKey => Described(new KeySchemaElement("id", KeyType.HASH)),
            WrongTable.SortKey => Described(new KeySchemaElement("flow_id", KeyType.HASH), new KeySchemaElement("tenant", KeyType.RANGE)),
            WrongTable.Missing => null,
            _ => Described()
        }, wrong switch
        {
            WrongTable.NoTimeToLive => TimeToLive(TimeToLiveStatus.DISABLED),
            WrongTable.TimeToLiveOnAnotherAttribute => TimeToLive(TimeToLiveStatus.ENABLED, "other_expiry"),
            _ => TimeToLive(TimeToLiveStatus.ENABLED)
        });

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(
            () => StartHostAsync(client.Object, options => options.AutoCreateTable = autoCreateTable));

        Assert.Contains(reason, refused.Message, StringComparison.Ordinal);
        VerifyNothingProvisioned(client);
    }

    /// <summary>
    /// Nothing here is a refusal: what is missing is created at first use, and a table that is still being
    /// built, on which nobody can have enabled TTL yet, is waited for there.
    /// </summary>
    [Theory]
    [InlineData(null, true)]
    [InlineData("ACTIVE", true)]
    [InlineData("CREATING", true)]
    [InlineData("CREATING", false)]
    public async Task ATableTheStoreWouldFinishAtFirstUse_DoesNotFailTheHostStart_AndIsNotTouchedThere(string? status, bool autoCreateTable)
    {
        var table = status is null ? null : Described();
        if (table is not null)
            table.TableStatus = status;
        var client = Table(table, TimeToLive(TimeToLiveStatus.DISABLED));

        await StartHostAsync(client.Object, options => options.AutoCreateTable = autoCreateTable).WaitAsync(HangGuard);

        VerifyNothingProvisioned(client);
    }

    /// <summary>An outage, or credentials that may not describe the table, must not keep a host down.</summary>
    [Fact]
    public async Task ATableThatCannotBeRead_IsLogged_AndDoesNotFailTheHostStart()
    {
        var logs = new CollectingLogger();
        var client = new Mock<IAmazonDynamoDB>();
        client
            .Setup(database => database.DescribeTableAsync("flows", It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonDynamoDBException("unreachable"));

        await StartHostAsync(client.Object, options => options.AutoCreateTable = false, logs).WaitAsync(HangGuard);

        var entry = Assert.Single(logs.Entries);
        Assert.Contains("could not read its table 'flows' while the host started", entry.Message, StringComparison.Ordinal);
        Assert.Equal("unreachable", entry.Exception?.Message);
    }

    /// <summary>The SDK retries an unreachable endpoint for up to 26 seconds, and waits longer for one that never answers.</summary>
    [Fact]
    public async Task AnEndpointThatNeverAnswers_HoldsTheHostStartForTheProbesBudgetOnly()
    {
        var clock = new VirtualTimeProvider();
        var logs = new CollectingLogger();
        var silent = new TaskCompletionSource<DescribeTableResponse>(TaskCreationOptions.RunContinuationsAsynchronously);
        var client = new Mock<IAmazonDynamoDB>();
        client.Setup(database => database.DescribeTableAsync("flows", It.IsAny<CancellationToken>())).Returns(silent.Task);
        using var store = new DynamoDbFlowStateStore(client.Object, Options.Create(new DynamoDbDurableFlowOptions { TableName = "flows" }))
        {
            Clock = clock,
            Logger = logs.For<DynamoDbFlowStateStore>()
        };

        var probe = ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None);
        Assert.False(probe.IsCompleted);
        clock.Advance(DynamoDbFlowStateStore.StartupProbeBudget);

        await probe.WaitAsync(HangGuard);
        Assert.IsType<TimeoutException>(Assert.Single(logs.Entries).Exception);

        // A start the host gives up is a cancellation, not an outage to log.
        using var start = new CancellationTokenSource();
        var cancelled = ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(start.Token);
        await start.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled.WaitAsync(HangGuard));
        Assert.Single(logs.Entries);
        silent.SetResult(new DescribeTableResponse());
    }

    // ----------------------------------------------------------- a table created a moment ago

    /// <summary>
    /// DescribeTable is eventually consistent: AWS documents that it may answer "not found" for the first
    /// seconds of a table's life. Each operation of that time failed, start jobs among them.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ANewTableThatDescribeCannotSeeYet_IsWaitedFor(bool createdByAnotherHost)
    {
        var client = new Mock<IAmazonDynamoDB>();
        var building = Described();
        building.TableStatus = TableStatus.CREATING;
        client
            .SetupSequence(database => database.DescribeTableAsync("flows", It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ResourceNotFoundException("missing"))
            .ThrowsAsync(new ResourceNotFoundException("created, not visible yet"))
            .ThrowsAsync(new ResourceNotFoundException("created, not visible yet"))
            .ReturnsAsync(new DescribeTableResponse { Table = building })
            .ReturnsAsync(new DescribeTableResponse { Table = Described() });
        var create = client.Setup(database => database.CreateTableAsync(It.IsAny<CreateTableRequest>(), It.IsAny<CancellationToken>()));
        if (createdByAnotherHost)
            create.ThrowsAsync(new ResourceInUseException("race"));
        else
            create.ReturnsAsync(new CreateTableResponse());
        client
            .Setup(database => database.GetItemAsync(It.IsAny<GetItemRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new GetItemResponse { Item = [] });
        using var store = Store(client.Object, options => options.EnableTimeToLive = false);

        Assert.Null(await store.LoadAsync(FlowId).WaitAsync(HangGuard));

        client.Verify(database => database.CreateTableAsync(It.IsAny<CreateTableRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    /// <summary>The wait keeps the limit it always had, also for a table that never shows up.</summary>
    [Fact]
    public async Task ATableThatNeverBecomesVisible_EndsTheWaitAtItsLimit()
    {
        var clock = new ImpatientClock();
        var client = Table(table: null, TimeToLive(TimeToLiveStatus.DISABLED));
        using var store = new DynamoDbFlowStateStore(client.Object, Options.Create(new DynamoDbDurableFlowOptions { TableName = "flows" })) { Clock = clock };

        var lapsed = await Assert.ThrowsAsync<TimeoutException>(() => store.LoadAsync(FlowId).WaitAsync(HangGuard));

        Assert.Contains("did not become ACTIVE within 30 seconds", lapsed.Message, StringComparison.Ordinal);
        Assert.Equal(DynamoDbFlowStateStore.TableActiveBudget, clock.Waited);
    }

    /// <summary>A clock on which every wait is over at once and has taken as long as it asked for.</summary>
    private sealed class ImpatientClock : TimeProvider
    {
        private long _ticks;

        public TimeSpan Waited => TimeSpan.FromTicks(Interlocked.Read(ref _ticks));

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Interlocked.Add(ref _ticks, dueTime.Ticks);
            return System.CreateTimer(callback, state, TimeSpan.Zero, period);
        }
    }

    // ------------------------------------------------------------------------------- helpers

    private static DynamoDbFlowStateStore Store(IAmazonDynamoDB client, Action<DynamoDbDurableFlowOptions>? configure = null)
    {
        var options = new DynamoDbDurableFlowOptions { TableName = "flows" };
        configure?.Invoke(options);
        return new DynamoDbFlowStateStore(client, Options.Create(options));
    }

    private static FlowState Ledger(long revision) => new()
    {
        FlowId = FlowId,
        FlowTypeName = "Round69.Flow",
        InputTypeName = "Round69.Input",
        InputJson = "{}",
        Status = FlowRunStatus.Running,
        Revision = revision,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow
    };

    private static TableDescription Described(params KeySchemaElement[] keys) => new()
    {
        TableStatus = TableStatus.ACTIVE,
        KeySchema = keys.Length == 0 ? [new KeySchemaElement("flow_id", KeyType.HASH)] : [.. keys],
        AttributeDefinitions = [new AttributeDefinition("flow_id", ScalarAttributeType.S)]
    };

    private static TimeToLiveDescription TimeToLive(TimeToLiveStatus status, string attribute = "expires_at")
        => new() { TimeToLiveStatus = status, AttributeName = attribute };

    /// <summary>A deployed table as the control plane describes it; <c>null</c>: there is none.</summary>
    private static Mock<IAmazonDynamoDB> Table(TableDescription? table, TimeToLiveDescription timeToLive)
    {
        var client = new Mock<IAmazonDynamoDB>();
        var describe = client.Setup(database => database.DescribeTableAsync("flows", It.IsAny<CancellationToken>()));
        if (table is null)
            describe.ThrowsAsync(new ResourceNotFoundException("missing"));
        else
            describe.ReturnsAsync(new DescribeTableResponse { Table = table });
        client
            .Setup(database => database.DescribeTimeToLiveAsync(It.IsAny<DescribeTimeToLiveRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DescribeTimeToLiveResponse { TimeToLiveDescription = timeToLive });
        return client;
    }

    private static void VerifyNothingProvisioned(Mock<IAmazonDynamoDB> client)
    {
        client.Verify(database => database.CreateTableAsync(It.IsAny<CreateTableRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        client.Verify(database => database.UpdateTimeToLiveAsync(It.IsAny<UpdateTimeToLiveRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    /// <summary>What a host start runs of the library's checks, the store built by its own registration.</summary>
    private static async Task StartHostAsync(IAmazonDynamoDB client, Action<DynamoDbDurableFlowOptions> configure, CollectingLogger? logs = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        if (logs is not null)
            services.AddSingleton(logs.For<DynamoDbFlowStateStore>());
        services.AddSingleton(client);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithDynamoDbDurableFlows(options =>
            {
                options.TableName = "flows";
                configure(options);
            });
        await using var provider = services.BuildServiceProvider();
        await provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);
    }

    /// <summary>
    /// DynamoDB on the wire for one leased item, behind the real client and its retries: the first
    /// UpdateItem is applied and its answer lost.
    /// </summary>
    private sealed class OneItemTable : HttpMessageHandler
    {
        private bool _answerLost;

        public bool Exists { get; set; } = true;

        public long Revision { get; set; }

        public string? LeaseId { get; set; }

        public string StateJson { get; set; } = "{}";

        /// <summary>What happens to the ledger between the applied write and the SDK's copy of it.</summary>
        public Action? BeforeTheCopy { get; set; }

        /// <summary>The requests that touched an item, in order.</summary>
        public List<string> ItemRequests { get; } = [];

        public AmazonDynamoDBClient CreateClient() => new(
            new BasicAWSCredentials("test", "test"),
            new AmazonDynamoDBConfig
            {
                ServiceURL = "http://dynamodb.round69.invalid:8000",
                AuthenticationRegion = "us-east-1",
                MaxErrorRetry = 10, // as the package's own client has at least
                HttpClientFactory = new HandlerFactory(this)
            });

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var action = request.Headers.GetValues("X-Amz-Target").Single().Split('.')[^1];
            var body = JsonNode.Parse(await request.Content!.ReadAsStringAsync(cancellationToken))!;
            switch (action)
            {
                case "DescribeTable":
                    return Json(HttpStatusCode.OK,
                        """{"Table":{"TableName":"flows","TableStatus":"ACTIVE","KeySchema":[{"AttributeName":"flow_id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"flow_id","AttributeType":"S"}]}}""");
                case "DescribeTimeToLive":
                    return Json(HttpStatusCode.OK,
                        """{"TimeToLiveDescription":{"AttributeName":"expires_at","TimeToLiveStatus":"ENABLED"}}""");
                default:
                    ItemRequests.Add(action);
                    return action == "UpdateItem" ? Update(body) : throw new InvalidOperationException($"unexpected request {action}");
            }
        }

        private HttpResponseMessage Update(JsonNode request)
        {
            if (_answerLost)
            {
                BeforeTheCopy?.Invoke();
                BeforeTheCopy = null;
            }

            var values = request["ExpressionAttributeValues"]!.AsObject();
            var leased = values.ContainsKey(":lease_id");
            if (!Exists
                || Number(values[":expected_revision"]) != Revision
                || (leased && values[":lease_id"]!["S"]!.GetValue<string>() != LeaseId))
            {
                return Refused(returnItem: Exists && request["ReturnValuesOnConditionCheckFailure"]?.GetValue<string>() == "ALL_OLD");
            }

            Revision = Number(values[":new_revision"]);
            StateJson = values[":state"]!["S"]!.GetValue<string>();
            if (_answerLost)
                return Json(HttpStatusCode.OK, "{}");

            _answerLost = true;
            throw new HttpRequestException("The response ended prematurely.", new IOException("Connection reset by peer"));
        }

        private HttpResponseMessage Refused(bool returnItem)
        {
            var refused = new JsonObject
            {
                ["__type"] = "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                ["message"] = "The conditional request failed"
            };
            if (returnItem)
            {
                refused["Item"] = new JsonObject
                {
                    ["flow_id"] = new JsonObject { ["S"] = FlowId },
                    ["state_json"] = new JsonObject { ["S"] = StateJson },
                    ["revision"] = new JsonObject { ["N"] = Revision.ToString(CultureInfo.InvariantCulture) },
                    ["lease_id"] = new JsonObject { ["S"] = LeaseId }
                };
            }

            return Json(HttpStatusCode.BadRequest, refused.ToJsonString());
        }

        private static long Number(JsonNode? attribute) => long.Parse(attribute!["N"]!.GetValue<string>(), CultureInfo.InvariantCulture);

        private static HttpResponseMessage Json(HttpStatusCode status, string json) => new(status)
        {
            Content = new StringContent(json, Encoding.UTF8, "application/x-amz-json-1.0")
        };
    }

    private sealed class HandlerFactory(HttpMessageHandler handler) : HttpClientFactory
    {
        public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new(handler, disposeHandler: false);

        public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;

        public override bool DisposeHttpClientsAfterUse(IClientConfig clientConfig) => false;
    }
}
